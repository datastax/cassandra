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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Reads a [DeletionAwareTrie] written by [OnDiskDeletionAwareTrieWriter].
///
/// The data trie is read as an ordinary on-disk trie of the caller's content, walked with
/// [OnDiskCursor#alternateInAscentSlot] set so that the ascent-side content slot is understood as the
/// position of the node's deletion branch. A deletion branch is itself a complete range trie in the same
/// stream, so [Cursor#deletionBranchCursor] is just an [OnDiskRangeCursor] opened at that position.
///
/// See [OnDiskDeletionAwareTrieWriter] for why the branch position lives in that slot rather than in the node
/// encoding.
public class OnDiskDeletionAwareTrie<T, D extends RangeState<D>>
extends OnDiskBaseTrie<T, DeletionAwareCursor<T, D>, DeletionAwareTrie<T, D>>
implements DeletionAwareTrie<T, D>
{
    final OnDiskCursor.DataDeserializer<D> deletionDeserializer;

    OnDiskDeletionAwareTrie(RebuffererFactory rebuffererFactory,
                            OnDiskCursor.DataDeserializer<T> contentDeserializer,
                            OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                            ByteComparable.Version byteComparableVersion,
                            long root)
    {
        super(rebuffererFactory, contentDeserializer, byteComparableVersion, root);
        this.deletionDeserializer = deletionDeserializer;
    }

    @Override
    public DeletionAwareCursor<T, D> makeCursor(Direction direction)
    {
        if (root == 0)
            return new DeletionAwareCursor.Empty<>(direction, byteComparableVersion);
        return new OnDiskDeletionAwareCursor<>(deserializer, deletionDeserializer, rebuffererFactory,
                                               byteComparableVersion, direction, root);
    }

    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    /// The length of the buffer or file the trie is read from.
    public long sizeInBytes()
    {
        return rebuffererFactory.fileLength();
    }

    /// Receives the content [#validate] finds, to check that it is what its position in the trie calls for.
    public interface ContentChecker<T, D>
    {
        /// Content of the data trie, at the key given by the first `keyLength` bytes of `key`, of which the first
        /// `sharedLength` are those of the key of the content before it in the data trie.
        void content(T content, byte[] key, int keyLength, int sharedLength) throws IOException;

        /// The root of a deletion branch.
        void deletionBranch(byte[] key, int keyLength) throws IOException;

        /// Content of a deletion branch, at its key from the root of the trie, presented on the return path of that key
        /// or not, and sharing the first `sharedLength` bytes of the key of the content before it in the branch.
        void deletion(D content, byte[] key, int keyLength, int sharedLength, boolean onReturnPath) throws IOException;
    }

    /// Walk the whole trie in order, its deletion branches included, and give each content item to `checker`, before
    /// anything else reads bytes that can be corrupt. The walk fails with an [IOException] if the bytes are not a trie,
    /// if they list keys out of order, or if it takes more steps and reads more payload bytes than the trie's length
    /// allows. Each node of a trie the writer wrote is reached once and takes at least a byte, and each payload is read
    /// once, but nodes that point to the same child, which only crafted bytes have, are walked once per pointer.
    public void validate(ContentChecker<T, D> checker) throws IOException
    {
        if (root == 0)
            return;
        // A return-path position can present a payload without a node of its own, hence twice the length.
        long maxWork = 2 * sizeInBytes();
        long work = 0;
        byte[] key = new byte[32];
        // The length of the key the walk has kept since the last content: it goes down as the walk moves to a new byte
        // at a depth, and stays at a return path, whose byte is the one the walk came down with.
        int sharedLength = 0;
        try (OnDiskDeletionAwareCursor<T, D> cursor = new OnDiskDeletionAwareCursor<>(deserializer, deletionDeserializer, rebuffererFactory,
                                                                                    byteComparableVersion, Direction.FORWARD, root))
        {
            long position = cursor.encodedPosition();
            while (true)
            {
                int depth = Cursor.depth(position);
                checkWork(++work + cursor.payloadBytesRead(), maxWork);
                T content = cursor.content();
                if (content != null)
                {
                    checker.content(content, key, depth, sharedLength);
                    sharedLength = depth;
                }

                long branchRoot = (position & Cursor.MAY_HAVE_DELETION_BRANCH_BIT) != 0 ? cursor.alternateBranch() : -1;
                if (branchRoot >= 0)
                {
                    checker.deletionBranch(key, depth);
                    try (OnDiskRangeCursor<D> branch = new OnDiskRangeCursor<>(deletionDeserializer, rebuffererFactory, byteComparableVersion,
                                                                               Direction.FORWARD, branchRoot))
                    {
                        long branchPosition = branch.encodedPosition();
                        int branchSharedLength = depth;
                        while (true)
                        {
                            int branchDepth = Cursor.depth(branchPosition);
                            checkWork(++work + cursor.payloadBytesRead() + branch.payloadBytesRead(), maxWork);
                            D deletion = branch.content();
                            if (deletion != null)
                            {
                                checker.deletion(deletion, key, depth + branchDepth, branchSharedLength, Cursor.isOnReturnPath(branchPosition));
                                branchSharedLength = depth + branchDepth;
                            }

                            long next = branch.advance();
                            if (Cursor.isExhausted(next))
                                break;
                            checkOrder(next, branchPosition, key, depth);
                            int nextDepth = Cursor.depth(next);
                            int transition = Cursor.incomingTransition(next);
                            // A return path keeps the byte the walk came down with, unless its key has no descent.
                            if (nextDepth > Cursor.depth(branchPosition)
                                || nextDepth > 0 && (key[depth + nextDepth - 1] & 0xFF) != transition)
                            {
                                key = withByte(key, depth + nextDepth, transition);
                                branchSharedLength = Math.min(branchSharedLength, depth + nextDepth - 1);
                            }
                            branchPosition = next;
                        }
                        work += branch.payloadBytesRead();
                    }
                }

                long next = cursor.advance();
                if (Cursor.isExhausted(next))
                    return;
                checkOrder(next, position, key, 0);
                position = next;
                key = withByte(key, Cursor.depth(next), Cursor.incomingTransition(next));
                sharedLength = Math.min(sharedLength, Cursor.depth(next) - 1);
            }
        }
        catch (UncheckedIOException e)
        {
            throw e.getCause();
        }
    }

    /// Check that a walk moves forward from `previous` to `next`: it descends one byte at a time, and when it comes
    /// back up to a depth, it moves to a greater transition there, or to the return path of the one it was at. A key
    /// with content on its return path only is presented there without a descent.
    /// `key[keyOffset + i]` holds the transition of `previous` at depth `i + 1`.
    private static void checkOrder(long next, long previous, byte[] key, int keyOffset) throws IOException
    {
        int depth = Cursor.depth(next);
        int previousDepth = Cursor.depth(previous);
        boolean onReturnPath = Cursor.isOnReturnPath(next);
        boolean forward;
        if (depth == previousDepth + 1)
            forward = !Cursor.isOnReturnPath(previous);
        else if (depth > previousDepth)
            forward = false;
        else if (depth == 0)
            forward = onReturnPath && !(previousDepth == 0 && Cursor.isOnReturnPath(previous));
        else
        {
            int transition = Cursor.incomingTransition(next);
            int last = key[keyOffset + depth - 1] & 0xFF;
            forward = transition > last
                      || onReturnPath && transition == last && !(depth == previousDepth && Cursor.isOnReturnPath(previous));
        }
        if (!forward)
            throw new IOException("Corrupt serialized trie: key out of order at depth " + depth);
    }

    private void checkWork(long work, long maxWork) throws IOException
    {
        if (work > maxWork)
            throw new IOException("Corrupt serialized trie: walk of a trie of " + sizeInBytes() + " bytes takes more than " + maxWork + " steps");
    }

    /// `key` with the byte at depth `depth` set to `b`, grown if it is too short.
    private static byte[] withByte(byte[] key, int depth, int b)
    {
        if (depth > key.length)
            key = Arrays.copyOf(key, Math.max(depth, key.length * 2));
        key[depth - 1] = (byte) b;
        return key;
    }

    /// Open a trie that is already fully in memory — a commit-log record or a message payload —
    /// rather than a file. The buffer must outlive every cursor taken from the result.
    ///
    /// `root` is the position the trie's root node ends at, as [OnDiskDeletionAwareTrieWriter#write] returns it. A
    /// negative value stands for the end of the buffer, which is where the root is when the trie takes up the whole
    /// buffer, since the writer emits the root last.
    public static <T, D extends RangeState<D>> OnDiskDeletionAwareTrie<T, D> open(ByteBuffer buffer,
                                                                                  OnDiskCursor.DataDeserializer<T> contentDeserializer,
                                                                                  OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                                                                                  ByteComparable.Version version,
                                                                                  long root)
    {
        return new OnDiskDeletionAwareTrie<>(new ByteBufferRebufferer(buffer), contentDeserializer, deletionDeserializer,
                                             version, root);
    }
}
