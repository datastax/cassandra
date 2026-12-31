/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */


package org.apache.cassandra.db.tries;

import java.util.Arrays;

import org.agrona.DirectBuffer;
import org.apache.cassandra.db.tries.EntryStreamTrie.BytesReceiver;
import org.apache.cassandra.db.tries.EntryStreamTrie.EntryStream;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

import static org.apache.cassandra.db.tries.EntryStreamTrie.EXHAUSTED;

/// A [BasicDeletionAwareCursor] that presents a stream of entries, each of which places live content and/or a
/// deletion marker at a given path. This makes it easy to present other data structures as tries: a subclass only
/// needs to list the entries in the order of the walk, and this class takes care of presenting the trie positions,
/// including the intermediate nodes on the paths to the entries.
///
/// The class takes as argument an [EntryStreamTrie.EntryStream] and calls its `advance` method to get entries.
/// The stream responds by adding transition bytes for the next entry that we buffer and follow along in [#advance]
/// and [#advanceMultiple] calls. The stream must obey the following restrictions:
/// - Entries must be returned in iteration order. Because of the complexity involved, this cursor will not verify
///   it is given entries in the correct order.
/// - The relevant flags must be set when the entries present content or deletions.
/// - Deletions can only be presented under a deletion branch root. To make things simple we allow (and ignore) nested
///   deletion branch roots, so that e.g. a stream can set the deletion branch flag every time it has a deletion (beware
///   that this will be problematic in combination with fixed deletion positions). The flag is passed through, and
///   consumers ignore it inside a deletion branch (see [BasicDeletionAwareCursor]).
/// - If the stream presents and return path positions, they must be visited after the children of the branch.
/// - Return path positions cannot carry content or a deletion branch root, i.e. only `HAS_DELETIONS` can be combined
///   with `IS_ON_RETURN_PATH`.
/// - There can be at most one descent-path and one return-path entry for any path.
class EntryStreamCursor<T, D extends RangeState<D>> implements BasicDeletionAwareCursor<T, D>, BytesReceiver
{
    private static final int INITIAL_PATH_SIZE = 64;

    private final Direction direction;
    private final ByteComparable.Version byteComparableVersion;

    /// The path to the current position. The bytes up to `currentDepth` are the path that we have already walked,
    /// and the ones between that and `entryDepth` are the ones we still need to return before going to the entry
    /// position.
    private byte[] currentPath = new byte[INITIAL_PATH_SIZE];
    /// The current trie depth; when we are given a new entry this tracks the length of the prefix that does not change
    /// between the previous and new path.
    private int currentDepth;
    /// Current encoded position.
    private long currentPosition;

    /// While an entry is fetched, the number of bytes we have in currentPath that have been given to the consumer.
    /// Used to match incoming bytes to identify the precise ascent depth.
    private int walkedBytesDepth;

    /// The depth (key length) of the entry to be presented next.
    private int entryDepth;
    /// The encoded position (including on-return-path and content flags) to use when reporting the entry.
    private long entryPosition;

    private final EntryStream<T, D> stream;

    protected EntryStreamCursor(EntryStream<T, D> stream, Direction direction, ByteComparable.Version byteComparableVersion)
    {
        this.stream = stream;
        this.direction = direction;
        this.byteComparableVersion = byteComparableVersion;
        currentDepth = 0;
        currentPosition = Cursor.rootPosition(direction);
        entryDepth = 0;
        fetchEntry();
        // If the first entry is on the return path or exhausted, we can't immediately present it.
        if (entryDepth == 0 && !Cursor.isOnReturnPath(entryPosition))
            setAtEntry();
    }

    private long setAtEntry()
    {
        currentDepth = Cursor.depth(entryPosition);
        return currentPosition = entryPosition;
    }

    private boolean atEntry()
    {
        return currentPosition == entryPosition;
    }

    protected void ensurePathCapacity(int length)
    {
        if (length > currentPath.length)
            currentPath = Arrays.copyOf(currentPath, Math.max(length, currentPath.length * 2));
    }

    /// Fetch the next entry from the stream. When we receive the bytes of the new key, set [#entryDepth] and
    /// [#entryPosition] and find the length of the common prefix and put it in [#currentDepth] to prepare for any
    /// ascent we may need.
    private void fetchEntry()
    {
        walkedBytesDepth = currentDepth;
        // This will call our BytesReceiver methods below.
        int entryFeatures;
        do
        {
            entryFeatures = stream.advance(this);
        }
        while (entryFeatures == 0); // skip unproductive entries

        // The call above has added the new path bytes and resulted in new entryDepth and currentDepth values.
        if (entryFeatures == EXHAUSTED)
        {
            entryDepth = -1;
            entryPosition = Cursor.exhaustedPosition(direction);
        }
        else
        {
            entryPosition = Cursor.encode(entryDepth, entryDepth > 0 ? currentPath[entryDepth - 1] & 0xFF : 0, direction) | entryFeatures;
        }
    }

    @Override
    public void resetPathLength(int newLength)
    {
        if (newLength > entryDepth)
            throw new IllegalArgumentException("Path length " + newLength + " outside previously given " + entryDepth + " bytes");
        entryDepth = newLength;
        // we can receive multiple resetPathLength calls (e.g. reset(0) add("path") reset(4) add("more"));
        // make sure we don't move currentDepth ahead in these cases.
        if (newLength < currentDepth)
            currentDepth = newLength;
    }

    @Override
    public int addPathBytes(ByteSource src)
    {
        int next;
        while ((next = src.next()) != ByteSource.END_OF_STREAM)
            addPathByte(next);
        return entryDepth;
    }

    @Override
    public void addPathByte(int nextByte)
    {
        byte b = (byte) nextByte;
        if (entryDepth == currentDepth)
        {
            if (entryDepth < walkedBytesDepth && b == currentPath[currentDepth])
            {
                ++currentDepth;
                ++entryDepth;
                return;
            }
            else
                walkedBytesDepth = currentDepth; // make sure we don't match against bytes we have already modified if the path length gets reset again
        }

        ensurePathCapacity(entryDepth + 1);
        currentPath[entryDepth] = b;
        ++entryDepth;
    }

    @Override
    public void addPathBytes(DirectBuffer buffer, int pos, int count)
    {
        for (int i = 0; i < count; ++i)
            addPathByte(buffer.getByte(pos + i));
    }

    @Override
    public long advance()
    {
        if (atEntry())
            fetchEntry();

        if (currentDepth >= entryDepth - 1)
        {
            // There are three ways we can enter this section.
            assert // By being exhausted,
                   entryDepth < 0 ||
                   // by returning to the return path of (a prefix of) the last entry position,
                   currentDepth == entryDepth && Cursor.isOnReturnPath(entryPosition) ||
                   // by ascending through the last byte of the current entry's key
                   currentDepth + 1 == entryDepth;
            // In all three cases we need to move to the entry's position.
            return setAtEntry();
        }

        // Descend one step towards the entry's node.
        ++currentDepth;
        int transition = currentPath[currentDepth - 1] & 0xFF;
        return currentPosition = Cursor.encode(currentDepth, transition, direction);
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        // We can only advanceMultiple if we don't need to ascend, i.e. if our current depth is the depth we reported last.
        while (currentDepth < entryDepth - 1)
        {
            if (receiver != null)
                receiver.addPathByte(currentPath[currentDepth] & 0xFF);
            ++currentDepth;
        }
        return advance();
    }

    @Override
    public long encodedPosition()
    {
        return currentPosition;
    }

    /// The stream's values are only valid for the features it reported for the entry; see [EntryStream].
    @Override
    public T content()
    {
        // The flag can only be set when we are at an entry position.
        return (currentPosition & EntryStreamTrie.HAS_CONTENT) != 0 ? stream.content() : null;
    }

    @Override
    public D deletion()
    {
        // The flag can only be set when we are at an entry position.
        return (currentPosition & EntryStreamTrie.HAS_DELETION) != 0 ? stream.deletion() : null;
    }

    @Override
    public Direction direction()
    {
        return direction;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    @Override
    public void close()
    {
        stream.close();
    }
}
