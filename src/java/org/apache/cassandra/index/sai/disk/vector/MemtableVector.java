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

package org.apache.cassandra.index.sai.disk.vector;

import java.nio.ByteBuffer;

import io.github.jbellis.jvector.disk.IndexWriter;
import io.github.jbellis.jvector.util.RamUsageEstimator;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.FloatArray;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.utils.memory.BigEndianMemoryUtil;
import org.apache.cassandra.utils.memory.MemoryUtil;
import org.github.jamm.Unmetered;

/**
 * A memtable index's vector held by the memtable: the incoming vector until the write that added it completes, then the
 * memtable's stored copy of the cell, read in place (see {@link Memtable#unsafeGetStoredCellValue}). Every
 * {@link MemtableVectorType} but {@code FP32_COPY} keeps one of these per distinct vector instead of its own
 * full-precision copy, so each live vector is held once.
 * <p>
 * The stored copy is read only while the memtable holds it. Every reader runs before the memtable frees its memory:
 * the memtable's flush reads it before the memtable is discarded; a query reads it inside a read operation, and the
 * memtable is freed only after a read barrier that waits for every read started before; and the memtable index's
 * background work is stopped when the memtable is discarded, before that barrier
 * ({@link org.apache.cassandra.index.sai.IndexContext#discardMemtable}). A new reader must run in one of these. A read
 * that starts after the memtable has started discarding throws rather than reading memory that may be freed.
 * Cells hold vectors as big-endian floats.
 */
public final class MemtableVector implements VectorFloat<float[]>, FloatArray
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    /** Heap bytes of one memtable vector once it reads the memtable's stored copy. */
    static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(MemtableVector.class);

    private final int dimension;
    // the incoming vector until the write that added it completes, then null; volatile, and cleared only after the
    // stored copy below is set, so a reader that sees it null sees the stored copy
    private volatile VectorFloat<?> incoming;
    // the stored copy (big-endian floats): its heap array and the offset of its first float, or null and its native
    // address; a heap array is kept alive by this reference
    private byte[] storedArray;
    private long storedOffsetOrAddress;
    // the memtable whose stored cell this reads once attached; null for copies, which never attach
    @Unmetered
    private final Memtable memtable;
    // whether the incoming vector's heap is charged to the memtable, so that attach releases it; guarded by this
    private boolean incomingCharged;

    public MemtableVector(VectorFloat<?> incoming, Memtable memtable)
    {
        this.dimension = incoming.length();
        this.incoming = incoming;
        this.memtable = memtable;
    }

    /** Orders vectors by dimension, then by their floats, so equal vectors compare equal whichever copy each reads. */
    public static int compare(MemtableVector a, MemtableVector b)
    {
        if (a == b)
            return 0;
        int c = Integer.compare(a.dimension, b.dimension);
        for (int i = 0; c == 0 && i < a.dimension; i++)
            c = Integer.compare(Float.floatToIntBits(a.get(i)), Float.floatToIntBits(b.get(i)));
        return c;
    }

    /**
     * The stored copy's heap array, or null for native memory. Every read of native memory goes through here, so a
     * read after the memtable is discarded, which frees that memory, throws; a heap array stays valid.
     */
    private byte[] stored()
    {
        if (storedArray == null && memtable.isDiscarded())
            throw new IllegalStateException("A vector index read a stored vector of " + memtable +
                                            " after the memtable was discarded");
        return storedArray;
    }

    /**
     * @return the heap bytes of the incoming vector, for the caller to charge to the memtable; 0 when another write of
     *         the same vector already released it
     */
    synchronized long chargeIncoming()
    {
        VectorFloat<?> current = incoming;
        if (current == null)
            return 0;
        incomingCharged = true;
        return current.ramBytesUsed();
    }

    /**
     * Reads this vector from the memtable's stored copy from now on, if {@code value} holds the same floats, and
     * releases the incoming vector.
     *
     * @return the charged heap bytes this released: 0 when the incoming vector was already released or is not charged
     *         (yet: another write may attach this before the write that added it charges it), or when
     *         {@code value} is null, {@link Memtable#NOT_IN_PLACE}, read-only, or holds other floats and this keeps
     *         its own copy
     */
    public synchronized long attach(ByteBuffer value)
    {
        VectorFloat<?> current = incoming;
        if (current == null || value == null || value == Memtable.NOT_IN_PLACE
            || value.remaining() != dimension * Float.BYTES
            || !(MemoryUtil.isExactlyDirect(value) || value.hasArray()))
            return 0;
        byte[] array = value.isDirect() ? null : value.array();
        long offsetOrAddress = array == null ? MemoryUtil.getAddress(value) + value.position()
                                             : MemoryUtil.byteArrayOffset(value.arrayOffset() + value.position());
        for (int i = 0; i < dimension; i++)
            if (Float.floatToIntBits(BigEndianMemoryUtil.getFloat(array, offsetOrAddress + (long) i * Float.BYTES)) != Float.floatToIntBits(current.get(i)))
                return 0;
        storedArray = array;
        storedOffsetOrAddress = offsetOrAddress;
        incoming = null; // published after the stored copy, so a reader that sees null finds it
        return incomingCharged ? current.ramBytesUsed() : 0;
    }

    /**
     * The native address of the first float of the memtable's stored copy (big-endian), for scoring it in place; 0
     * while this holds its own copy or reads a heap copy.
     */
    public long storedAddress()
    {
        return incoming == null && stored() == null ? storedOffsetOrAddress : 0;
    }

    /** Whether this still holds the incoming vector, its own copy, rather than reading the memtable's. */
    public boolean holdsCopy()
    {
        return incoming != null;
    }

    @Override
    public float get(int i)
    {
        VectorFloat<?> current = incoming;
        return current != null ? current.get(i)
                               : BigEndianMemoryUtil.getFloat(stored(), storedOffsetOrAddress + (long) i * Float.BYTES);
    }

    /** Copies this vector into {@code destination} at {@code offset}, allocating nothing. */
    public void readInto(VectorFloat<?> destination, int offset)
    {
        VectorFloat<?> current = incoming;
        if (current != null)
        {
            destination.copyFrom(current, 0, offset, dimension);
            return;
        }
        byte[] array = stored();
        for (int i = 0; i < dimension; i++)
            destination.set(offset + i, BigEndianMemoryUtil.getFloat(array, storedOffsetOrAddress + (long) i * Float.BYTES));
    }

    /** This vector as a new vector of its own, for callers that keep it. */
    public VectorFloat<?> vector()
    {
        VectorFloat<?> current = incoming;
        return current != null ? current : vts.createFloatVector(array());
    }

    @Override
    public float[] array()
    {
        float[] result = new float[dimension];
        VectorFloat<?> current = incoming;
        if (current != null)
        {
            for (int i = 0; i < dimension; i++)
                result[i] = current.get(i);
            return result;
        }
        byte[] array = stored();
        for (int i = 0; i < dimension; i++)
            result[i] = BigEndianMemoryUtil.getFloat(array, storedOffsetOrAddress + (long) i * Float.BYTES);
        return result;
    }

    @Override
    public float[] get()
    {
        return array();
    }

    @Override
    public int length()
    {
        return dimension;
    }

    @Override
    public VectorFloat<float[]> copy()
    {
        return new MemtableVector(vector(), null);
    }

    @Override
    public long ramBytesUsed()
    {
        VectorFloat<?> current = incoming;
        return SHALLOW_SIZE + (current == null ? 0 : current.ramBytesUsed());
    }

    @Override
    public void writeTo(IndexWriter indexWriter)
    {
        throw new UnsupportedOperationException("A memtable vector is read through vector()");
    }

    @Override
    public void copyFrom(VectorFloat<?> src, int srcOffset, int destOffset, int length)
    {
        throw new UnsupportedOperationException("A memtable vector is read-only");
    }

    @Override
    public void set(int i, float value)
    {
        throw new UnsupportedOperationException("A memtable vector is read-only");
    }

    @Override
    public void zero()
    {
        throw new UnsupportedOperationException("A memtable vector is read-only");
    }
}
