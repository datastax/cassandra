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

import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// A deletion-aware cursor over entries that a subclass produces in increasing key order, used to apply them to an
/// in-memory trie without building a trie of them first. Each entry has content and may also carry a deletion branch,
/// given as the root deletion branch of a trie. Only forward walks are supported, and no tail cursors.
public abstract class SortedEntriesCursor<T, D extends RangeState<D>> implements DeletionAwareCursor<T, D>
{
    private final ByteComparable.Version byteComparableVersion;

    /// The key of the entry [#nextEntry] produces. It starts as a copy of the previous entry's key.
    protected byte[] nextKey = new byte[64];
    protected int nextKeyLength;
    /// A trie whose root deletion branch is attached at the entry [#nextEntry] produces, or null.
    protected DeletionAwareTrie<?, D> nextDeletions;

    private byte[] key = new byte[64];
    private int keyLength;
    private T content;
    private DeletionAwareTrie<?, D> deletions;
    private long position;

    protected SortedEntriesCursor(ByteComparable.Version byteComparableVersion)
    {
        this.byteComparableVersion = byteComparableVersion;
    }

    /// Writes the key of the next entry into [#nextKey] and [#nextKeyLength], sets [#nextDeletions], and returns the
    /// entry's content, or returns null if there are no more entries.
    protected abstract T nextEntry();

    /// Positions the cursor on the root. To be called once the subclass is ready to produce entries.
    protected void start()
    {
        position = Cursor.ROOT_POSITION_FORWARD;
        keyLength = 0;
        if (!loadNextEntry())
        {
            keyLength = -1;
            return;
        }
        if (keyLength == 0)
            position |= entryFlags();
    }

    /// Writes the bytes of the given source into [#nextKey] from position `pos`, and returns the position after them.
    protected int append(int pos, ByteSource src)
    {
        int next;
        while ((next = src.next()) != ByteSource.END_OF_STREAM)
        {
            if (pos >= nextKey.length)
                nextKey = Arrays.copyOf(nextKey, nextKey.length * 2);
            nextKey[pos++] = (byte) next;
        }
        return pos;
    }

    private boolean loadNextEntry()
    {
        if (nextKey.length < keyLength)
            nextKey = new byte[key.length];
        System.arraycopy(key, 0, nextKey, 0, keyLength);
        nextKeyLength = keyLength;
        nextDeletions = null;
        T nextContent = nextEntry();
        if (nextContent == null)
        {
            content = null;
            deletions = null;
            return false;
        }

        byte[] previous = key;
        key = nextKey;
        nextKey = previous;
        keyLength = nextKeyLength;
        content = nextContent;
        deletions = nextDeletions;
        return true;
    }

    private long entryFlags()
    {
        return deletions != null ? MAY_HAVE_CONTENT_BIT | MAY_HAVE_DELETION_BRANCH_BIT : MAY_HAVE_CONTENT_BIT;
    }

    @Override
    public long advance()
    {
        int depth = Cursor.depth(position);
        if (depth < keyLength)
        {
            position = Cursor.positionForDescentWithByte(position, key[depth] & 0xFF);
            if (depth + 1 == keyLength)
                position |= entryFlags();
            return position;
        }

        if (keyLength < 0)
            return position = Cursor.exhaustedPosition(position);

        byte[] previous = key;
        int previousLength = keyLength;
        if (!loadNextEntry())
        {
            keyLength = -1;
            return position = Cursor.exhaustedPosition(position);
        }

        int common = Arrays.mismatch(previous, 0, previousLength, key, 0, keyLength);
        if (common < 0 || common >= keyLength || common < previousLength && (key[common] & 0xFF) <= (previous[common] & 0xFF))
            throw new AssertionError("Entries out of order");

        position = Cursor.encode(common + 1, key[common] & 0xFF, Direction.FORWARD);
        if (common + 1 == keyLength)
            position |= entryFlags();
        return position;
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        long current = advance();
        while (!Cursor.isExhausted(current) && Cursor.compare(current, encodedSkipPosition) < 0)
            current = advance();
        return current;
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public T content()
    {
        return Cursor.depth(position) == keyLength ? content : null;
    }

    @Override
    public RangeCursor<D> deletionBranchCursor(Direction direction)
    {
        if (deletions == null || Cursor.depth(position) != keyLength)
            return null;
        return deletions.cursor(direction).deletionBranchCursor(direction);
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    @Override
    public DeletionAwareCursor<T, D> tailCursor(Direction direction)
    {
        throw new UnsupportedOperationException();
    }
}
