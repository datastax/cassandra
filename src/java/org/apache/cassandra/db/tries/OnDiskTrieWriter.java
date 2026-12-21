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

import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SequentialWriter;

/// Serializes a plain or range trie in the on-disk trie format; see [OnDiskBaseTrieWriter] and
/// [OnDiskTrie.md](./OnDiskTrie.md). The writer is told what it writes with an [OnDiskCursor.ContentStyle], as the
/// readers are, and content goes in the descent- or ascent-side slot of its node according to that style and the path
/// the walk presents it on. The layout of the result is determined by the [OnDiskNodeWriter] the nodes are given to.
///
/// A plain trie, ordered or not, has at most one content per node, which it presents before the node's branch in
/// forward walks (see "Stopping on the ascent path" in [Trie.md](./Trie.md)). Walked in reverse, an unordered one
/// still presents all of its content on the descent path, and an ordered one all of it on the return path. Content
/// on the other path means that what is given is not a plain trie of the given style: it has content
/// after a branch, which only range tries can have (the merged view of a deletion-aware trie, for example, is a [Trie]
/// that does), or it is ordered differently. Either way the writer rejects it with an [IllegalArgumentException], as
/// the file would not read back as the trie it was written from. The check is made when the walk reaches the content,
/// so part of the trie may have been written by then.
///
/// A trie is normally walked in reverse, which gives nodes whose first child is the closest to them. It can also be
/// walked forward, which is the only way for a basic trie; what this means for the result is determined by the node
/// writer (see [OnDiskNodeWriter.Type#childOrder]), and the readers must be given the order of children that it
/// reports.
public class OnDiskTrieWriter<T> extends OnDiskBaseTrieWriter<T>
{
    public interface DataSerializer<T>
    {
        /// Writes `value` to `out`. The writer takes the content's length from how far `out` moved.
        ///
        /// Note: Implementations cannot assume that `out` is the file the trie is written to. In particular, its
        /// position will likely be different from the position where the content ends up in the file.
        void serialize(DataOutputPlus out, T value) throws IOException;
    }

    /// Create a writer of tries of the given content style that writes each node as soon as it is complete.
    public OnDiskTrieWriter(DataOutputPlus out, DataSerializer<T> dataSerializer, OnDiskCursor.ContentStyle contentStyle)
    {
        this(new OnDiskNodeWriterImmediate<>(out, dataSerializer), contentStyle);
    }

    /// Create a writer of tries of the given content style that gives their nodes to the given node writer.
    public OnDiskTrieWriter(OnDiskNodeWriter<T> nodeWriter, OnDiskCursor.ContentStyle contentStyle)
    {
        this(nodeWriter, contentStyle, null);
    }

    /// Create a writer of tries of the given content style that gives their nodes to the given node writer, and
    /// leaves out the content that makes no sense without children when it turns out to have none: what
    /// `shouldPreserveWithoutChildren` rejects of the content of a node without children is not written, and neither
    /// is a node that is left with nothing, nor the path that leads only to it. The predicate can be null to write
    /// all content.
    public OnDiskTrieWriter(OnDiskNodeWriter<T> nodeWriter,
                            OnDiskCursor.ContentStyle contentStyle,
                            Predicate<? super T> shouldPreserveWithoutChildren)
    {
        super(nodeWriter, checkStyle(contentStyle), shouldPreserveWithoutChildren);
    }

    private static OnDiskCursor.ContentStyle checkStyle(OnDiskCursor.ContentStyle contentStyle)
    {
        if (contentStyle == OnDiskCursor.ContentStyle.ALTERNATE_BRANCH)
            throw new IllegalArgumentException("Deletion-aware tries must be written by OnDiskDeletionAwareTrieWriter");
        return contentStyle;
    }

    /// The style for a plain trie, ordered or not.
    static OnDiskCursor.ContentStyle plainStyle(boolean isOrdered)
    {
        return isOrdered ? OnDiskCursor.ContentStyle.ORDERED : OnDiskCursor.ContentStyle.UNORDERED;
    }

    /// Attach the given content, presented at the given position of the walk, to the node the walk is at.
    void content(T content, long position)
    {
        boolean onReturnPath = Cursor.isOnReturnPath(position);
        // A plain trie presents its content on the descent path, except for an ordered one in a reverse walk, which
        // presents it on the return path. Content on the other path is after its node's branch, or the trie is not
        // ordered as given.
        if (contentStyle != OnDiskCursor.ContentStyle.RANGE && onReturnPath != swapAscentAndDescentSides)
        {
            String style = contentStyle == OnDiskCursor.ContentStyle.ORDERED ? "ordered" : "unordered";
            throw new IllegalArgumentException("A trie written as a plain " + style + " one presents content on the "
                                               + "wrong side of a branch at " + Cursor.toString(position).trim());
        }
        if (onReturnPath)
            ascentContent(content);
        else
            descentContent(content);
    }

    /// Write the trie the given fresh cursor walks, in the direction of the cursor. A writer can write several tries
    /// this way, one after the other.
    ///
    /// Returns the position of the root of the trie, which is where the output is left, or 0 if the trie is empty.
    /// A writer of nested tries (see [OnDiskNodeWriter#nested]) also returns 0 for a trie whose root is not placed
    /// yet; [#hasRoot] tells the two apart.
    long writeFrom(BasicCursor<T> c) throws IOException
    {
        long position = c.encodedPosition();
        start(Cursor.direction(position));

        do
        {
            T content = BasicCursor.content(c, position);
            if (content != null)
                content(content, position);
            position = step(c, position);
        }
        while (!Cursor.isExhausted(position));
        return rootPosition;
    }

    /// Serialize a plain trie into `out`, writing each node as soon as it is complete. Returns the position of the
    /// root, which is the position of `out` when this returns, or 0 if the trie is empty; a non-empty trie always
    /// writes at least one byte, so its root is never 0. The value can be given to the readers as is: they take a root
    /// of 0 as the empty trie.
    public static <T> long write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out) throws IOException
    {
        return write(trie, isOrdered, serializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    /// Serialize a plain trie into `out` with the layout the given type of node writer produces. Returns the position
    /// of the root as above.
    public static <T> long write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, isOrdered, serializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a plain trie into `out` from a walk in the given direction, with the layout the given type of node
    /// writer produces. The readers of the result must be given the order of children that
    /// [OnDiskNodeWriter.Type#childOrder] gives for the direction. Returns the position of the root as above.
    public static <T> long write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, plainStyle(isOrdered), serializer, out, nodeWriterType, walkDirection);
    }

    /// Serialize a plain trie that can only be walked in order into `out`, with the layout the given type of node
    /// writer produces. A basic trie is walked forward, and the readers of the result must be given the order of
    /// children that [OnDiskNodeWriter.Type#childOrder] gives for that direction. Returns the position of the root
    /// as above.
    public static <T> long write(BasicTrie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie.basicCursor(), plainStyle(isOrdered), serializer, out, nodeWriterType);
    }

    /// Serialize a range trie into `out`, writing each node as soon as it is complete. Returns the position of the
    /// root as above.
    public static <S extends RangeState<S>> long write(RangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out) throws IOException
    {
        return write(trie, serializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    /// Serialize a range trie into `out` with the layout the given type of node writer produces. Returns the position
    /// of the root as above.
    public static <S extends RangeState<S>> long write(RangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, serializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a range trie into `out` from a walk in the given direction, as the plain trie version above.
    public static <S extends RangeState<S>> long write(RangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, OnDiskCursor.ContentStyle.RANGE, serializer, out, nodeWriterType, walkDirection);
    }

    /// Serialize a range trie that can only be walked in order into `out`, from a forward walk, as the plain trie
    /// version above.
    public static <S extends RangeState<S>> long write(BasicRangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie.basicCursor(), OnDiskCursor.ContentStyle.RANGE, serializer, out, nodeWriterType);
    }

    /// Serialize a trie of the given content style into `out` with the layout the given type of node writer produces.
    /// Returns the position of the root as above.
    public static <T> long write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, contentStyle, serializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a trie of the given content style into `out` from a walk in the given direction, as the plain trie
    /// version above.
    public static <T> long write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie.cursor(walkDirection), contentStyle, serializer, out, nodeWriterType);
    }

    /// Serialize the trie that the given fresh cursor walks, in the direction of the cursor, and close the cursor.
    private static <T> long write(BasicCursor<T> cursor, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        try (cursor)
        {
            // An empty trie leaves the stream untouched and has no root.
            return new OnDiskTrieWriter<>(nodeWriterType.create(out, serializer), contentStyle).writeFrom(cursor);
        }
    }

    public static <T> File write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, File file) throws IOException
    {
        return write(trie, isOrdered, serializer, file, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    public static <T> File write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, isOrdered, serializer, file, nodeWriterType, Direction.REVERSE);
    }

    public static <T> File write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, plainStyle(isOrdered), serializer, file, nodeWriterType, walkDirection);
    }

    public static <S extends RangeState<S>> File write(RangeTrie<S> trie, DataSerializer<S> serializer, File file) throws IOException
    {
        return write(trie, serializer, file, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    public static <S extends RangeState<S>> File write(RangeTrie<S> trie, DataSerializer<S> serializer, File file, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, serializer, file, nodeWriterType, Direction.REVERSE);
    }

    public static <S extends RangeState<S>> File write(RangeTrie<S> trie, DataSerializer<S> serializer, File file, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, OnDiskCursor.ContentStyle.RANGE, serializer, file, nodeWriterType, walkDirection);
    }

    public static <T> File write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, contentStyle, serializer, file, nodeWriterType, Direction.REVERSE);
    }

    public static <T> File write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            write(trie, contentStyle, serializer, writer, nodeWriterType, walkDirection);
            writer.finish();
            return file;
        }
    }
}
