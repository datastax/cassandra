/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.util.function.Predicate;

import org.agrona.DirectBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;

/// Serializes a deletion-aware trie using the [OnDiskTrieWriter] on-disk trie format.
///
/// ## Where the deletion branch pointer lives
///
/// [OnDiskWriteNodeType] has no room for a deletion branch: the node type is given by
/// `nodeCode >> 3`, all 32 values of which are assigned (LEAF 0-7, CHAIN 8-15, SPARSE 16-27,
/// BITMAP 28, DENSE 29, PREFIX 30, RELAY 31), and PREFIX's three flag bits are all in
/// use (`HAS_CHILD`, `HAS_ASCENT_CONTENT`, `HAS_DESCENT_CONTENT`).
///
/// A node does, however, have a spare payload slot. A generic-content node carries content on both the
/// descent and the ascent (return) path, and the live trie of a deletion-aware trie only ever presents
/// content on descent (see the `presentContentOnDescentPath` argument
/// [InMemoryDeletionAwareTrie] passes to its base) — so nothing ever fills its ascent-side slot. The
/// deletion branch's root goes there, as a delta subtracted from the position where the slot starts, stored
/// as a minimal-width reversed integer whose length the node's own length prefix carries (see
/// [OnDiskWriteNodeType#writePayload]). That is how every
/// other pointer in the format is encoded, and for the same reasons: a branch written just before its node is
/// a byte or two away where an absolute position in a large trie takes four or five, and a subtree with only
/// backward deltas inside is self-contained, so it can be relocated, or copied unmodified in compaction, which
/// a single absolute pointer would prevent. A node without children can have its branch immediately before it; the
/// delta is then 0 and takes no bytes, leaving the slot empty. This is the same reuse the in-memory trie makes of
/// a prefix node's secondary pointer, which holds return-path content in a range trie and the alternate branch in
/// a deletion-aware one (see `PREFIX_ALTERNATE_OFFSET` and the prefix node section of `InMemoryTrie.md`).
///
/// A payload with no deletion branch is therefore byte-for-byte what a plain trie would write for the
/// same content, and the ascent-content bit of the node code is all the reader needs to flag the position
/// with [Cursor#MAY_HAVE_DELETION_BRANCH_BIT]: the pointer itself is only decoded when the branch is asked
/// for (see [OnDiskCursor#alternateBranch]).
///
/// ## Live content is descent-side only
///
/// It follows that the live data can only be presented on the descent path, before the node's children in both
/// directions, as every [InMemoryDeletionAwareTrie] presents it. A trie that presents live content on the return
/// path -- for example an ordered plain trie passed through [DeletionAwareTrie#wrap], whose content comes after its
/// branch when walked in reverse, as this writer walks -- has no slot to put that content in, and [#write] rejects it
/// with an [IllegalArgumentException] rather than write it where the reader expects a branch pointer.
///
/// ## Writers
///
/// The live trie and the deletion branches are separate tries with different types of content. This is the writer
/// of the live trie, and holds an [OnDiskTrieWriter] that it reuses for each deletion branch: branches do not nest,
/// so only one is in progress at a time.
///
/// The two are connected through their node writers. The node writer of the branches is
/// [nested][OnDiskNodeWriter#nested] in the one of the live trie, and a branch whose walk has
/// completed is attached to the node of the live trie it belongs to ([OnDiskBaseTrieWriter#alternateBranch]).
/// It is then up to the node writer where the branch is placed, and thus when its root becomes known
/// and can be recorded in the node: [OnDiskNodeWriterImmediate] writes the branch while it is walked,
/// [OnDiskNodeWriterPageAware] holds it back to pack it in a page together with the node.
///
/// ## Ordering
///
/// [OnDiskBaseTrieWriter] completes nodes bottom-up as the walk ascends, so every pointer that is written points
/// backwards. For the pointer to a deletion branch to be one too, the branch must be written before its node; a node
/// writer that writes at once also needs it to come before the node's children, to keep the last of them adjacent to
/// the node. How this comes about depends on the cursor that the trie is written from, which is what the two
/// subclasses differ in:
/// - [FromCursor] walks a [DeletionAwareCursor] and, when the walk reaches a node with a deletion branch, the whole
///   of the branch before any of the node's children. This satisfies both requirements as it is, and is how a
///   [DeletionAwareTrie] is written.
/// - [FromBasicCursor] walks a [BasicDeletionAwareCursor], which presents the deletions together with the live
///   content, for sources that can only be walked in order, which is always forward. The nodes of a branch are then
///   completed interleaved with the descendants of its node, and the branch is attached when the walk leaves the node.
///   [OnDiskNodeWriterPageAware] places nodes regardless of the order they are completed in, but
///   [OnDiskNodeWriterImmediate] has to hold the descendants of the node in memory until the branch is complete.
public abstract class OnDiskDeletionAwareTrieWriter<T, D extends RangeState<D>> extends OnDiskBaseTrieWriter<T>
{
    final OnDiskTrieWriter.DataSerializer<D> deletionSerializer;

    /// If not null, tells which deletions are still to be written when their node turns out to have no children in
    /// its deletion branch. The live content has a predicate of its own, which is the one of the base class.
    private final Predicate<? super D> shouldPreserveDeletionWithoutChildren;

    /// The writer for each deletion branch in turn. Null until the first deletion branch, so that a trie without
    /// any does not allocate it.
    OnDiskTrieWriter<D> branchWriter;

    /// Create a writer that gives the nodes of the live trie to the given node writer, and the ones of the deletion
    /// branches to a node writer nested in it.
    ///
    /// @param shouldPreserveLiveWithoutChildren tells which live content is to be kept when its node has no children
    ///                                          in the live trie, where a deletion branch does not count as one;
    ///                                          null to keep all of it
    /// @param shouldPreserveDeletionWithoutChildren tells which deletions are to be kept when their node has no
    ///                                              children in its deletion branch; null to keep all of them
    OnDiskDeletionAwareTrieWriter(OnDiskNodeWriter<T> nodeWriter,
                                  OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                  Predicate<? super T> shouldPreserveLiveWithoutChildren,
                                  Predicate<? super D> shouldPreserveDeletionWithoutChildren)
    {
        // As OnDiskDeletionAwareTrie reads it: live content in the descent-side slot, never swapped, and the branch
        // pointer in the ascent-side one.
        super(nodeWriter, OnDiskCursor.ContentStyle.ALTERNATE_BRANCH, shouldPreserveLiveWithoutChildren);
        this.deletionSerializer = deletionSerializer;
        this.shouldPreserveDeletionWithoutChildren = shouldPreserveDeletionWithoutChildren;
    }

    /// Serialize a deletion-aware trie, writing each node as soon as it is complete.
    ///
    /// @return the position of the root, which is the position of `out` when this returns, or 0 if the trie is empty,
    ///         as [OnDiskTrieWriter#write] returns it.
    public static <T, D extends RangeState<D>> long write(DeletionAwareTrie<T, D> trie,
                                                          OnDiskTrieWriter.DataSerializer<T> contentSerializer,
                                                          OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                                          DataOutputPlus out) throws IOException
    {
        return write(trie, contentSerializer, deletionSerializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    /// Serialize a deletion-aware trie with the layout the given type of node writer produces.
    ///
    /// @return the position of the root, which is the position of `out` when this returns, or 0 if the trie is empty,
    ///         as [OnDiskTrieWriter#write] returns it.
    public static <T, D extends RangeState<D>> long write(DeletionAwareTrie<T, D> trie,
                                                          OnDiskTrieWriter.DataSerializer<T> contentSerializer,
                                                          OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                                          DataOutputPlus out,
                                                          OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, contentSerializer, deletionSerializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a deletion-aware trie from a walk in the given direction, with the layout the given type of node
    /// writer produces. The readers of the result must be given the order of children that
    /// [OnDiskNodeWriter.Type#childOrder] gives for the direction.
    ///
    /// @return the position of the root, which is the position of `out` when this returns, or 0 if the trie is empty,
    ///         as [OnDiskTrieWriter#write] returns it.
    public static <T, D extends RangeState<D>> long write(DeletionAwareTrie<T, D> trie,
                                                          OnDiskTrieWriter.DataSerializer<T> contentSerializer,
                                                          OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                                          DataOutputPlus out,
                                                          OnDiskNodeWriter.Type nodeWriterType,
                                                          Direction walkDirection) throws IOException
    {
        return new FromCursor<>(nodeWriterType.create(out, contentSerializer), deletionSerializer).writeFrom(trie, walkDirection);
    }

    /// Serialize a deletion-aware trie from its basic cursor with the layout the given type of node writer produces.
    /// This is for sources that can only be walked in order; a [DeletionAwareTrie] is written this way only if it is
    /// given as a [BasicDeletionAwareTrie]. See the class documentation for what it costs with
    /// [OnDiskNodeWriter.Type#IMMEDIATE].
    ///
    /// A basic trie is walked forward, and the readers of the result must be given the order of children that
    /// [OnDiskNodeWriter.Type#childOrder] gives for that direction.
    ///
    /// @return the position of the root, which is the position of `out` when this returns, or 0 if the trie is empty,
    ///         as [OnDiskTrieWriter#write] returns it.
    public static <T, D extends RangeState<D>> long write(BasicDeletionAwareTrie<T, D> trie,
                                                          OnDiskTrieWriter.DataSerializer<T> contentSerializer,
                                                          OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                                          DataOutputPlus out,
                                                          OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return new FromBasicCursor<>(nodeWriterType.create(out, contentSerializer), deletionSerializer).writeFrom(trie);
    }

    /// Serialize a deletion-aware trie from its basic cursor as above, leaving out the content that makes no sense
    /// without children when it turns out to have none, as the in-memory tries do when they are mutated (see
    /// [InMemoryDeletionAwareTrie#shortLived]): `shouldPreserveLiveWithoutChildren` is asked about the live content
    /// of the nodes that have no children in the live trie and `shouldPreserveDeletionWithoutChildren` about the
    /// deletions of the ones that have none in their deletion branch, and what they reject is not written. A node
    /// that is left with nothing is not written either, nor is the path that leads only to it, and a deletion branch
    /// that is left with nothing is not attached. In the live trie, a deletion branch at a node does not count as a
    /// child of it. Either predicate can be null to write all of its kind of content.
    ///
    /// This is for sources that present markers which only have a meaning if something follows below them without
    /// knowing whether anything will, e.g. the view of rows as a trie
    /// ([org.apache.cassandra.db.partitions.PartitionUpdateTrieView]), whose row and complex column markers remain
    /// when the cells below them are left out.
    ///
    /// @return the position of the root, which is the position of `out` when this returns, or 0 if nothing is
    ///         written of the trie.
    public static <T, D extends RangeState<D>> long write(BasicDeletionAwareTrie<T, D> trie,
                                                          OnDiskTrieWriter.DataSerializer<T> contentSerializer,
                                                          OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                                          DataOutputPlus out,
                                                          OnDiskNodeWriter.Type nodeWriterType,
                                                          Predicate<? super T> shouldPreserveLiveWithoutChildren,
                                                          Predicate<? super D> shouldPreserveDeletionWithoutChildren) throws IOException
    {
        return new FromBasicCursor<>(nodeWriterType.create(out, contentSerializer),
                                     deletionSerializer,
                                     shouldPreserveLiveWithoutChildren,
                                     shouldPreserveDeletionWithoutChildren).writeFrom(trie);
    }

    /// As above, with one predicate that is asked about both the live content and the deletions, like the one that
    /// the in-memory tries take.
    public static <T, D extends RangeState<D>> long write(BasicDeletionAwareTrie<T, D> trie,
                                                          OnDiskTrieWriter.DataSerializer<T> contentSerializer,
                                                          OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                                                          DataOutputPlus out,
                                                          OnDiskNodeWriter.Type nodeWriterType,
                                                          Predicate<Object> shouldPreserveWithoutChildren) throws IOException
    {
        return write(trie, contentSerializer, deletionSerializer, out, nodeWriterType,
                     shouldPreserveWithoutChildren, shouldPreserveWithoutChildren);
    }

    /// Returns the writer of the deletion branches, creating it if this is the first.
    OnDiskTrieWriter<D> branchWriter()
    {
        // Always written as a range trie, independently of the live trie: a deletion branch is one, and it is read
        // back through OnDiskRangeCursor, which reads the RANGE content style.
        if (branchWriter == null)
            branchWriter = new OnDiskTrieWriter<>(nodeWriter.nested(deletionSerializer),
                                                  OnDiskCursor.ContentStyle.RANGE,
                                                  shouldPreserveDeletionWithoutChildren);
        return branchWriter;
    }

    /// Attach the live content that the cursor has at the given position, if any, to the node the walk is at.
    void liveContent(BasicCursor<T> c, long position)
    {
        T content = BasicCursor.content(c, position);
        if (content == null)
            return;

        // The ascent-side slot is the branch pointer's (see the class documentation); live content on the return path
        // would be written into it and read back as a pointer.
        if (Cursor.isOnReturnPath(position))
            throw new IllegalArgumentException("Deletion-aware tries can only be serialized with live content on the descent " +
                                               "path; content " + content + " is presented on the return path at " +
                                               Cursor.toString(position));

        descentContent(content);
    }

    /// Writes a trie from its [DeletionAwareCursor], walking each deletion branch on its own when the walk reaches
    /// the node it belongs to.
    static final class FromCursor<T, D extends RangeState<D>> extends OnDiskDeletionAwareTrieWriter<T, D>
    {
        FromCursor(OnDiskNodeWriter<T> nodeWriter, OnDiskTrieWriter.DataSerializer<D> deletionSerializer)
        {
            super(nodeWriter, deletionSerializer, null, null);
        }

        /// Serialize the given trie. A writer can write several tries this way, one after the other.
        ///
        /// [DeletionAwareCursor#process] cannot drive this: it never reports ascents, and [OnDiskBaseTrieWriter]
        /// only completes nodes on ascent — which is why the writers are driven by [OnDiskBaseTrieWriter#step]. The
        /// same applies to a deletion branch, which is walked by the branch writer's [OnDiskTrieWriter#writeFrom].
        ///
        /// The root ends up last, and the trie is read from the end of the stream.
        ///
        /// @return the position of the root, which is where the output is left, or 0 if the trie is empty.
        long writeFrom(DeletionAwareTrie<T, D> trie, Direction walkDirection) throws IOException
        {
            start(walkDirection);
            try (DeletionAwareCursor<T, D> c = trie.cursor(walkDirection))
            {
                long position = c.getPositionAndAssertFresh();
                do
                {
                    // Both the content and the branch must be given while the walk is still at this position: they
                    // are attached to the node the walk is on, so they cannot be deferred past the next ascent.
                    liveContent(c, position);
                    try (RangeCursor<D> branch = DeletionAwareCursor.deletionBranchCursor(c, position))
                    {
                        if (branch != null)
                            writeDeletionBranch(branch);
                    }
                    position = step(c, position);
                }
                while (!Cursor.isExhausted(position));
            }
            // An empty trie leaves the stream untouched and has no root.
            return rootPosition;
        }

        /// Walk the deletion branch the given fresh cursor presents into the branch writer, and attach it to the
        /// node the walk of the live trie is on.
        private void writeDeletionBranch(RangeCursor<D> branch) throws IOException
        {
            // A nested trie in the same stream. Its nodes are written before the node that will reference them, so
            // the pointer to its root is a backward one like every other.
            branchWriter().writeFrom(branch);
            // A branch can be entered and produce nothing: `intersect` gives one when the set matches only a
            // prefix of the branch's data (see testDeletionBranchEmptiedByIntersection). It writes nothing and has
            // no root, and the node must not be given a branch then: a recorded root would make the reader
            // set MAY_HAVE_DELETION_BRANCH_BIT and decode the byte before it as a node code.
            if (branchWriter.hasRoot)
                alternateBranch(branchWriter);
        }
    }

    /// Writes a trie from its [BasicDeletionAwareCursor], which marks the roots of the deletion branches. While the
    /// walk is under one, every step is given to both this writer and the writer of the branch, with the positions
    /// that the latter sees made relative to the root. Each of the two only creates nodes for the content it is
    /// given.
    ///
    /// As this writer is also taken through the paths that lead only to deletions, it can be left with nodes that
    /// have one child and nothing else, like the writer of any trie with branches that lead to no content (see
    /// [OnDiskNodeWriterPageAware#complete]). The result is thus not always the same bytes as [FromCursor]'s.
    static final class FromBasicCursor<T, D extends RangeState<D>> extends OnDiskDeletionAwareTrieWriter<T, D>
    {
        /// The position of the root of the deletion branch that the walk is in, and its depth, -1 if it is not in one.
        private long branchRootPosition;
        private int branchDepth = -1;
        /// The last position given to the branch writer.
        private long branchPosition;

        /// Gives the transitions that the cursor takes inside a deletion branch to both writers.
        private final BasicCursor.TransitionsReceiver bothWriters = new BasicCursor.TransitionsReceiver()
        {
            @Override
            public void addPathByte(int nextByte)
            {
                FromBasicCursor.this.addPathByte(nextByte);
                branchWriter.addPathByte(nextByte);
            }

            @Override
            public void addPathBytes(DirectBuffer buffer, int pos, int count)
            {
                FromBasicCursor.this.addPathBytes(buffer, pos, count);
                branchWriter.addPathBytes(buffer, pos, count);
            }
        };

        FromBasicCursor(OnDiskNodeWriter<T> nodeWriter, OnDiskTrieWriter.DataSerializer<D> deletionSerializer)
        {
            this(nodeWriter, deletionSerializer, null, null);
        }

        FromBasicCursor(OnDiskNodeWriter<T> nodeWriter,
                        OnDiskTrieWriter.DataSerializer<D> deletionSerializer,
                        Predicate<? super T> shouldPreserveLiveWithoutChildren,
                        Predicate<? super D> shouldPreserveDeletionWithoutChildren)
        {
            super(nodeWriter, deletionSerializer, shouldPreserveLiveWithoutChildren, shouldPreserveDeletionWithoutChildren);
        }

        /// Serialize the given trie. A writer can write several tries this way, one after the other.
        ///
        /// The root ends up last, and the trie is read from the end of the stream.
        ///
        /// @return the position of the root, which is where the output is left, or 0 if the trie is empty.
        long writeFrom(BasicDeletionAwareTrie<T, D> trie) throws IOException
        {
            branchDepth = -1;
            try (BasicDeletionAwareCursor<T, D> c = trie.basicCursor())
            {
                long position = c.getPositionAndAssertFresh();
                start(Cursor.direction(position));
                do
                {
                    if (branchDepth < 0 && BasicDeletionAwareCursor.isDeletionBranchRoot(position))
                        enterBranch(position);

                    liveContent(c, position);
                    D deletion = BasicDeletionAwareCursor.deletion(c, position);
                    if (deletion != null)
                    {
                        if (branchDepth < 0)
                            throw new IllegalArgumentException("Deletion " + deletion + " is presented outside a deletion branch at " +
                                                               Cursor.toString(position));
                        branchWriter.content(deletion, position);
                    }

                    position = branchDepth < 0 ? step(c, position) : stepInBranch(c, position);
                }
                while (!Cursor.isExhausted(position));
            }
            // An empty trie leaves the stream untouched and has no root.
            return rootPosition;
        }

        /// The walk is at the root of a deletion branch: prepare both writers for it.
        private void enterBranch(long position)
        {
            branchWriter().start(Cursor.direction(position));
            startInterleavedBranch();
            branchRootPosition = position;
            branchDepth = Cursor.depth(position);
            branchPosition = Cursor.rootPosition(Cursor.direction(position));
        }

        /// Advance the cursor inside a deletion branch, giving the step to both writers, and attach the branch if
        /// the walk has left it. Returns the new position.
        private long stepInBranch(BasicDeletionAwareCursor<T, D> c, long prevPosition) throws IOException
        {
            long position = c.advanceMultiple(bothWriters);
            // The position as the branch sees it, which is exhausted if the walk has left the branch.
            branchPosition = branchWriter.moveTo(DepthAdjustedCursor.fromAdjustedDepth(position, branchRootPosition),
                                                 branchPosition);
            if (!Cursor.isExhausted(branchPosition))
                return moveTo(position, prevPosition);

            // A branch can be entered and produce nothing, e.g. when an intersection leaves none of its content. It
            // writes nothing and has no root, and the node must not be given a branch then.
            if (branchWriter.hasRoot)
                interleavedAlternateBranch(branchWriter, branchDepth);
            branchDepth = -1;
            position = moveTo(position, prevPosition);
            endInterleavedBranch();
            return position;
        }
    }
}
