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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.agrona.concurrent.UnsafeBuffer;

/// Serializer that keeps content of any type in a map and writes its key into the trie cell, followed by filler bytes
/// up to a declared content size that varies with the key, so that chain nodes share content cells with different
/// amounts of room left. Content of odd size classes stands for content with an external value, which must be
/// released exactly once.
public class SharedCellsTestSerializer<T> implements ContentSerializer<T>
{
    /// Number of different content sizes; offset bits from this value up are content presented after its branch.
    private static final int SIZES = 14;

    private final Map<Integer, T> values = new ConcurrentHashMap<>();
    private final Set<Integer> liveExternalValues = ConcurrentHashMap.newKeySet();
    private final AtomicInteger nextKey = new AtomicInteger();
    private volatile int fixedSizeClass;
    private final boolean verifyOnRead;

    /// Content of varying sizes, checked on every read. Not for tests with concurrent readers, which can see content
    /// that is being updated in place.
    public SharedCellsTestSerializer()
    {
        this(-1, true);
    }

    /// @param size         the size of all content (4 to 30, even), or -1 for sizes that vary
    /// @param verifyOnRead whether reads check that the content's bytes are intact
    public SharedCellsTestSerializer(int size, boolean verifyOnRead)
    {
        this.fixedSizeClass = size < 0 ? -1 : (size - 4) / 2;
        this.verifyOnRead = verifyOnRead;
    }

    public static <T> SharedCellsTestSerializer<T> forConcurrentReaders()
    {
        return new SharedCellsTestSerializer<>(-1, false);
    }

    /// Makes all content serialized from now on take the given size (4 to 30, even).
    public void setSize(int size)
    {
        fixedSizeClass = (size - 4) / 2;
    }

    /// Returns the number of external values that have not been released.
    public int liveExternalValues()
    {
        return liveExternalValues.size();
    }

    private static byte filler(int key, int pos)
    {
        return (byte) (key * 31 + pos);
    }

    private static boolean hasExternalValue(int offsetBits)
    {
        return (offsetBits % SIZES) % 2 == 1;
    }

    @Override
    public int idIfSpecial(T content, boolean shouldPresentAfterBranch)
    {
        return -1;
    }

    @Override
    public int serialize(T content, boolean shouldPresentAfterBranch, UnsafeBuffer buffer, int inBufferPos)
    {
        int key = nextKey.getAndIncrement();
        values.put(key, content);
        int sizeClass = fixedSizeClass >= 0 ? fixedSizeClass : key % SIZES;
        int offsetBits = (shouldPresentAfterBranch ? SIZES : 0) + sizeClass;
        buffer.putInt(inBufferPos, key);
        for (int pos = 4; pos < contentSize(offsetBits); ++pos)
            buffer.putByte(inBufferPos + pos, filler(key, pos));
        if (hasExternalValue(offsetBits))
            liveExternalValues.add(key);
        return offsetBits;
    }

    @Override
    public int contentSize(int offsetBits)
    {
        // 4 to 30 bytes
        return 4 + 2 * (offsetBits % SIZES);
    }

    @Override
    public T special(int id)
    {
        throw new AssertionError();
    }

    @Override
    public T deserialize(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
    {
        int key = buffer.getInt(inBufferPos);
        if (verifyOnRead)
        {
            for (int pos = 4; pos < contentSize(offsetBits); ++pos)
                if (buffer.getByte(inBufferPos + pos) != filler(key, pos))
                    throw new AssertionError("Byte " + pos + " of content " + key + " was overwritten");
        }
        return values.get(key);
    }

    @Override
    public int updateInPlace(UnsafeBuffer buffer, int inBufferPos, int offsetBits, T newContent)
    {
        if (releaseNeeded(offsetBits))
            release(buffer, inBufferPos, offsetBits);
        // Leaves any bytes of the old content beyond the new content's size.
        return serialize(newContent, shouldPresentAfterBranch(offsetBits), buffer, inBufferPos);
    }

    @Override
    public void releaseSpecial(int id)
    {
        throw new AssertionError();
    }

    @Override
    public boolean releaseNeeded(int offsetBits)
    {
        return hasExternalValue(offsetBits);
    }

    @Override
    public void release(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
    {
        int key = buffer.getInt(inBufferPos);
        if (!liveExternalValues.remove(key))
            throw new AssertionError("External value of content " + key + " released twice");
    }

    @Override
    public boolean shouldPreserveSpecialWithoutChildren(int id)
    {
        return true;
    }

    @Override
    public boolean shouldPreserveWithoutChildren(int offsetBits)
    {
        return true;
    }

    @Override
    public boolean shouldPreserveWithoutChildren(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
    {
        return true;
    }

    @Override
    public boolean shouldPresentSpecialAfterBranch(int id)
    {
        return false;
    }

    @Override
    public boolean shouldPresentAfterBranch(int offsetBits)
    {
        return offsetBits >= SIZES;
    }

    @Override
    public void releaseReferencesUnsafe()
    {
        // nothing to release
    }

    @Override
    public String dumpSpecial(int id)
    {
        throw new AssertionError();
    }

    @Override
    public String dumpContent(UnsafeBuffer buffer, int inBufferPos, int offsetBits)
    {
        return String.valueOf(deserialize(buffer, inBufferPos, offsetBits));
    }

    @Override
    public void completeMutation()
    {
        // nothing to do
    }

    @Override
    public void abortMutation()
    {
        // nothing to do
    }

    @Override
    public long usedSizeOffHeap()
    {
        return 0;
    }

    @Override
    public long usedSizeOnHeap()
    {
        return 0;
    }

    @Override
    public long unusedReservedOnHeapMemory()
    {
        return 0;
    }
}
