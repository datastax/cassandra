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

package org.apache.cassandra.db.memtable;

import java.nio.ByteBuffer;

import org.agrona.concurrent.UnsafeBuffer;
import org.apache.cassandra.db.rows.AbstractBufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FastByteOperations;

/// [CellData] objects stored in in-memory tries.
/// Uses the start of one 32-byte cell of an in-memory trie's buffer to store the data of a cell (without path and column
/// id). This includes liveness (timestamp/ttl/local deletion time) and value. If the value is small enough to fit, it is
/// placed directly inside the cell; otherwise we use the given saver/loader to map it to a long integer handle and store
/// the handle. Counter values are always stored externally.
public abstract class TrieCellData extends AbstractBufferCellData
{
    public interface ExternalBufferHandler
    {
        /// Store the data in the given buffer and return an integer handle for it (e.g. a native address).
        long store(ByteBuffer buffer, int length) throws TrieSpaceExhaustedException;

        /// Load the data from the given handle (e.g. a native address) and return it in a buffer.
        ByteBuffer load(long handle, int length);

        /// Release a handle which will no longer be used.
        void release(long handle, int length);

        /// Copy the data of the given handle into the given array.
        default void copy(long handle, int length, byte[] dst)
        {
            ByteBuffer src = load(handle, length);
            FastByteOperations.copy(src, src.position(), dst, 0, length);
        }
    }

    // The data is placed at the start of the cell, so that a cell with room left can also hold the trie's chain node
    // leading to it (see `ContentSerializer.contentSize`).
    public static final int OFFSET_TIMESTAMP = 0;
    public static final int OFFSET_LOCAL_DELETION_TIME = 8;
    public static final int OFFSET_TTL = 12;
    /// Values of up to this length are placed in the cell, after the TTL.
    public static final int MAX_EMBEDDED_LENGTH = 16;
    public static final int OFFSET_DATA = 16;
    /// Values of live cells without TTL of up to this length are placed in the cell, after the timestamp.
    public static final int MAX_EMBEDDED_LENGTH_NO_TTL = 24;
    public static final int OFFSET_DATA_NO_TTL = 8;
    /// If the value does not fit, these 4 bytes hold its length, with the sign bit set for counters, followed by the 8
    /// bytes of its external handle.
    public static final int OFFSET_EXTERNAL_LENGTH = 16;
    public static final int OFFSET_EXTERNAL_LENGTH_NO_TTL = 8;
    private static final int EXTERNAL_HANDLE_OFFSET_FROM_LENGTH = 4;
    private static final int EXTERNAL_COUNTER_FLAG = 0x80000000;

    final UnsafeBuffer buffer;
    final int inBufferPos;

    /// Store the given cell data in the 32 bytes of `buffer` starting at position `inBufferPos`. If the value cannot fit in
    /// this space, use the given external saver to store it, and save the resulting handle and the length of the value.
    public static int serialize(CellData<?, ?> cell,
                                UnsafeBuffer buffer, int inBufferPos,
                                ExternalBufferHandler externalBufferSaver)
    throws TrieSpaceExhaustedException
    {
        ByteBuffer value = cell.buffer();
        int length = value.remaining();
        buffer.putLong(inBufferPos + OFFSET_TIMESTAMP, cell.timestamp());
        // No expiration time implies no TTL
        boolean noTTL = cell.localDeletionTime() == NO_DELETION_TIME;
        boolean isCounterCell = cell.isCounterCell();
        if (!isCounterCell && length <= MAX_EMBEDDED_LENGTH)
        {
            putDeletionTimeAndTTL(cell, buffer, inBufferPos);
            // using the inBufferPos, length version of putBytes to make sure the source buffer's position is not touched
            buffer.putBytes(inBufferPos + OFFSET_DATA, value, value.position(), length);
            return length;
        }
        if (!isCounterCell && noTTL && length <= MAX_EMBEDDED_LENGTH_NO_TTL)
        {
            buffer.putBytes(inBufferPos + OFFSET_DATA_NO_TTL, value, value.position(), length);
            return length;
        }

        // stored externally
        long handle = externalBufferSaver.store(value, length);
        int lengthOffset = noTTL ? OFFSET_EXTERNAL_LENGTH_NO_TTL : OFFSET_EXTERNAL_LENGTH;
        if (!noTTL)
            putDeletionTimeAndTTL(cell, buffer, inBufferPos);
        buffer.putInt(inBufferPos + lengthOffset, isCounterCell ? length | EXTERNAL_COUNTER_FLAG : length);
        buffer.putLong(inBufferPos + lengthOffset + EXTERNAL_HANDLE_OFFSET_FROM_LENGTH, handle);
        return noTTL ? TrieMemtable.TrieSerializer.TYPE_CELL_EXTERNAL_VALUE_NO_TTL
                     : TrieMemtable.TrieSerializer.TYPE_CELL_EXTERNAL_VALUE;
    }

    private static void putDeletionTimeAndTTL(CellData<?, ?> cell, UnsafeBuffer buffer, int inBufferPos)
    {
        buffer.putInt(inBufferPos + OFFSET_LOCAL_DELETION_TIME, CellData.deletionTimeLongToUnsignedInteger(cell.localDeletionTime()));
        buffer.putInt(inBufferPos + OFFSET_TTL, cell.ttl());
    }

    /// Returns the number of bytes at the start of the cell that cell data with the given offset bits uses.
    public static int size(int offsetBits)
    {
        if (offsetBits <= MAX_EMBEDDED_LENGTH)
            return OFFSET_DATA + offsetBits;
        if (offsetBits <= MAX_EMBEDDED_LENGTH_NO_TTL)
            return OFFSET_DATA_NO_TTL + offsetBits;
        if (offsetBits == TrieMemtable.TrieSerializer.TYPE_CELL_EXTERNAL_VALUE_NO_TTL)
            return OFFSET_EXTERNAL_LENGTH_NO_TTL + EXTERNAL_HANDLE_OFFSET_FROM_LENGTH + Long.BYTES;
        return OFFSET_EXTERNAL_LENGTH + EXTERNAL_HANDLE_OFFSET_FROM_LENGTH + Long.BYTES;
    }

    private static boolean cellValueCanBeEmbedded(CellData<?, ?> cell, int length)
    {
        // No expiration time implies no TTL
        return !cell.isCounterCell() && (length <= MAX_EMBEDDED_LENGTH || length <= MAX_EMBEDDED_LENGTH_NO_TTL && cell.localDeletionTime() == NO_DELETION_TIME);
    }

    TrieCellData(UnsafeBuffer buffer, int inBufferPos)
    {
        this.buffer = buffer;
        this.inBufferPos = inBufferPos;
    }

    /// Returns a copy of the value on the heap, as `HeapCloner.instance.clone(value())` does, without making a view of
    /// the value first.
    public ByteBuffer copyValueToHeap()
    {
        int length = valueSize();
        if (length == 0)
            return ByteBufferUtil.EMPTY_BYTE_BUFFER;
        byte[] copy = new byte[length];
        copyValue(copy);
        return ByteBuffer.wrap(copy);
    }

    /// Copies the value into the given array, which has the value's size.
    abstract void copyValue(byte[] dst);

    @Override
    public boolean isCounterCell()
    {
        return false;
    }

    @Override
    public long timestamp()
    {
        return buffer.getLong(inBufferPos + OFFSET_TIMESTAMP);
    }

    @Override
    public int ttl()
    {
        return buffer.getInt(inBufferPos + OFFSET_TTL);
    }

    @Override
    public int localDeletionTimeAsUnsignedInt()
    {
        return buffer.getInt(inBufferPos + OFFSET_LOCAL_DELETION_TIME);
    }

    @Override
    public long unsharedHeapSizeExcludingData()
    {
        // Managed separately by trie/external handler
        return 0;
    }

    @Override
    public long unsharedHeapSize()
    {
        // Managed separately by trie/external handler
        return 0;
    }

    public static long offTrieSize(CellData<?, ?> cell)
    {
        int sz = cell.valueSize();
        return cellValueCanBeEmbedded(cell, sz)
               ? 0
               : sz;
    }

    public static TrieCellData embedded(UnsafeBuffer buffer, int inBufferPos, int length)
    {
        return length <= MAX_EMBEDDED_LENGTH ? new Embedded(buffer, inBufferPos, length, OFFSET_DATA)
                                             : new EmbeddedNoTTL(buffer, inBufferPos, length);
    }

    public static class Embedded extends TrieCellData
    {
        final int length;
        final int dataOffset;

        Embedded(UnsafeBuffer buffer, int inBufferPos, int length, int dataOffset)
        {
            super(buffer, inBufferPos);
            this.length = length;
            this.dataOffset = dataOffset;
        }

        @Override
        public int valueSize()
        {
            return length;
        }

        @Override
        public ByteBuffer value()
        {
            ByteBuffer buf = buffer.byteBuffer().duplicate();
            buf.position(inBufferPos + dataOffset);
            buf.limit(inBufferPos + dataOffset + length);
            return buf; // we don't need to slice
        }

        @Override
        void copyValue(byte[] dst)
        {
            buffer.getBytes(inBufferPos + dataOffset, dst, 0, length);
        }
    }

    public static class EmbeddedNoTTL extends Embedded
    {
        public EmbeddedNoTTL(UnsafeBuffer buffer, int inBufferPos, int length)
        {
            super(buffer, inBufferPos, length, OFFSET_DATA_NO_TTL);
        }

        @Override
        public int ttl()
        {
            return NO_TTL;
        }

        @Override
        public int localDeletionTimeAsUnsignedInt()
        {
            return NO_DELETION_TIME_UNSIGNED_INTEGER;
        }
    }

    public static class External extends TrieCellData
    {
        final ExternalBufferHandler handler;
        final int lengthOffset;

        public External(UnsafeBuffer buffer, int inBufferPos, ExternalBufferHandler handler)
        {
            this(buffer, inBufferPos, handler, OFFSET_EXTERNAL_LENGTH);
        }

        External(UnsafeBuffer buffer, int inBufferPos, ExternalBufferHandler handler, int lengthOffset)
        {
            super(buffer, inBufferPos);
            this.handler = handler;
            this.lengthOffset = lengthOffset;
        }

        @Override
        public boolean isCounterCell()
        {
            return (buffer.getInt(inBufferPos + lengthOffset) & EXTERNAL_COUNTER_FLAG) != 0;
        }

        @Override
        public int valueSize()
        {
            return buffer.getInt(inBufferPos + lengthOffset) & ~EXTERNAL_COUNTER_FLAG;
        }

        @Override
        public ByteBuffer value()
        {
            return handler.load(buffer.getLong(inBufferPos + lengthOffset + EXTERNAL_HANDLE_OFFSET_FROM_LENGTH), valueSize());
        }

        @Override
        void copyValue(byte[] dst)
        {
            handler.copy(buffer.getLong(inBufferPos + lengthOffset + EXTERNAL_HANDLE_OFFSET_FROM_LENGTH), dst.length, dst);
        }

        public static void release(UnsafeBuffer buffer, int inBufferPos, int offsetBits, ExternalBufferHandler handler)
        {
            int lengthOffset = offsetBits == TrieMemtable.TrieSerializer.TYPE_CELL_EXTERNAL_VALUE_NO_TTL ? OFFSET_EXTERNAL_LENGTH_NO_TTL
                                                                                                         : OFFSET_EXTERNAL_LENGTH;
            long handle = buffer.getLong(inBufferPos + lengthOffset + EXTERNAL_HANDLE_OFFSET_FROM_LENGTH);
            int length = buffer.getInt(inBufferPos + lengthOffset) & ~EXTERNAL_COUNTER_FLAG;
            handler.release(handle, length);
        }
    }

    public static class ExternalNoTTL extends External
    {
        public ExternalNoTTL(UnsafeBuffer buffer, int inBufferPos, ExternalBufferHandler handler)
        {
            super(buffer, inBufferPos, handler, OFFSET_EXTERNAL_LENGTH_NO_TTL);
        }

        @Override
        public int ttl()
        {
            return NO_TTL;
        }

        @Override
        public int localDeletionTimeAsUnsignedInt()
        {
            return NO_DELETION_TIME_UNSIGNED_INTEGER;
        }
    }
}
