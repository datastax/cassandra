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
import java.nio.ByteOrder;

import io.github.jbellis.jvector.disk.IndexWriter;
import io.github.jbellis.jvector.util.RamUsageEstimator;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.FloatArray;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.utils.memory.MemoryUtil;
import org.github.jamm.Unmetered;

/**
 * A memtable index's vector held by the memtable: the incoming vector until the write that added it completes, then
 * the memtable's stored copy of the cell, read in place (see {@link org.apache.cassandra.db.memtable.Memtable#getStoredCellValue}).
 * A memtable index whose graph is built with compressed codes keeps one of these per distinct vector instead of its
 * own full-precision copy, so each live vector is held once.
 * <p>
 * The stored copy stays valid until the memtable is discarded: stored values are freed only with the memtable, which
 * is discarded only after its flush and after every read that started before. Cells hold vectors as big-endian
 * floats, which reads convert.
 */
public final class MemtableVector implements VectorFloat<float[]>, FloatArray
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    /** Heap bytes of one memtable vector once its stored copy is attached. */
    static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(MemtableVector.class);

    // a thread's reusable big-endian view of native memory, so reads of stored vectors allocate nothing
    private static final ThreadLocal<ByteBuffer> nativeView = ThreadLocal.withInitial(() -> MemoryUtil.getHollowDirectByteBuffer(ByteOrder.BIG_ENDIAN));
    // a second view, for compare, where both vectors may read native memory
    private static final ThreadLocal<ByteBuffer> otherNativeView = ThreadLocal.withInitial(() -> MemoryUtil.getHollowDirectByteBuffer(ByteOrder.BIG_ENDIAN));

    private final int dimension;
    // orders vectors in the index's postings map, so that most comparisons read no floats
    private final long hash;
    // the incoming vector until the stored copy is attached; null after
    private volatile VectorFloat<?> incoming;
    // the stored copy: a native address, or a big-endian heap buffer and the position of its first float
    private volatile long address;
    private volatile ByteBuffer heap;
    private volatile int heapStart;
    // the memtable whose stored cell this reads once attached; null for lookup keys and copies, which never attach
    @Unmetered
    private final Memtable memtable;

    public MemtableVector(VectorFloat<?> incoming, Memtable memtable)
    {
        this.dimension = incoming.length();
        this.incoming = incoming;
        this.memtable = memtable;
        long h = dimension;
        for (int i = 0; i < dimension; i++)
            h = (h ^ Float.floatToIntBits(incoming.get(i))) * 0x9E3779B97F4A7C15L;
        this.hash = h ^ (h >>> 31);
    }

    /**
     * Orders memtable vectors by hash, then by content, so equal vectors compare equal whichever copy each reads.
     * Only vectors with the same hash, almost always equal ones, are read.
     */
    public static int compare(MemtableVector a, MemtableVector b)
    {
        int byHash = Long.compare(a.hash, b.hash);
        if (byHash != 0 || a == b)
            return byHash;
        int byDimension = Integer.compare(a.dimension, b.dimension);
        if (byDimension != 0)
            return byDimension;
        // where each vector's floats are is found once, not per float as get does
        VectorFloat<?> aIncoming = a.incoming, bIncoming = b.incoming;
        ByteBuffer aStored = aIncoming == null ? a.stored(nativeView) : null;
        ByteBuffer bStored = bIncoming == null ? b.stored(otherNativeView) : null;
        int aStart = aIncoming == null && a.address == 0 ? a.heapStart : 0;
        int bStart = bIncoming == null && b.address == 0 ? b.heapStart : 0;
        for (int i = 0; i < a.dimension; i++)
        {
            float x = aIncoming != null ? aIncoming.get(i) : aStored.getFloat(aStart + i * Float.BYTES);
            float y = bIncoming != null ? bIncoming.get(i) : bStored.getFloat(bStart + i * Float.BYTES);
            int c = Integer.compare(Float.floatToIntBits(x), Float.floatToIntBits(y));
            if (c != 0)
                return c;
        }
        return 0;
    }

    /**
     * The stored copy's native address, 0 for a heap copy. Fails once the memtable has started discarding, when its
     * memory may already be freed, so a read that outlives its memtable throws instead of reading freed memory.
     */
    private long storedBase()
    {
        if (memtable.isDiscarded())
            throw new IllegalStateException("A vector index read a stored vector of " + memtable +
                                            " after the memtable was discarded");
        return address;
    }

    /** The stored copy's floats (big-endian): the heap buffer, or {@code view} pointed at the native copy. */
    private ByteBuffer stored(ThreadLocal<ByteBuffer> view)
    {
        long base = storedBase();
        if (base == 0)
            return heap;
        ByteBuffer v = view.get();
        MemoryUtil.setDirectByteBuffer(v, base, dimension * Float.BYTES);
        return v;
    }

    /**
     * Reads this vector from the memtable's stored copy from now on, if {@code value} holds the same floats, and
     * releases the incoming vector.
     *
     * @return the heap bytes of the incoming vector this released: 0 when it was already released, or when
     *         {@code value} is null or holds other floats and this keeps its own copy
     */
    public synchronized long attach(ByteBuffer value)
    {
        VectorFloat<?> current = incoming;
        if (current == null || value == null || value.remaining() != dimension * Float.BYTES)
            return 0;
        ByteBuffer stored = value.duplicate().order(ByteOrder.BIG_ENDIAN);
        int start = stored.position();
        for (int i = 0; i < dimension; i++)
            if (Float.floatToIntBits(stored.getFloat(start + i * Float.BYTES)) != Float.floatToIntBits(current.get(i)))
                return 0;
        if (stored.isDirect())
        {
            address = MemoryUtil.getAddress(stored) + start;
        }
        else
        {
            heapStart = start;
            heap = stored;
        }
        incoming = null; // published after the stored copy, so a reader that sees null finds it
        return current.ramBytesUsed();
    }

    /**
     * The native address of the first float of the memtable's stored copy (big-endian), for scoring it in place; 0
     * while this holds its own copy or reads a heap copy.
     */
    public long storedAddress()
    {
        // incoming is cleared after the address is set, so a reader that sees it cleared sees the address
        return incoming == null ? storedBase() : 0;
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
        if (current != null)
            return current.get(i);
        long base = storedBase();
        if (base != 0)
        {
            ByteBuffer view = nativeView.get();
            MemoryUtil.setDirectByteBuffer(view, base, dimension * Float.BYTES);
            return view.getFloat(i * Float.BYTES);
        }
        return heap.getFloat(heapStart + i * Float.BYTES);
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
        long base = storedBase();
        if (base != 0)
        {
            ByteBuffer view = nativeView.get();
            MemoryUtil.setDirectByteBuffer(view, base, dimension * Float.BYTES);
            for (int i = 0; i < dimension; i++)
                destination.set(offset + i, view.getFloat(i * Float.BYTES));
            return;
        }
        ByteBuffer h = heap;
        int start = heapStart;
        for (int i = 0; i < dimension; i++)
            destination.set(offset + i, h.getFloat(start + i * Float.BYTES));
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
        long base = storedBase();
        if (base != 0)
        {
            ByteBuffer view = nativeView.get();
            MemoryUtil.setDirectByteBuffer(view, base, dimension * Float.BYTES);
            // one byte-swapping copy of the whole vector
            view.asFloatBuffer().get(result);
            return result;
        }
        ByteBuffer h = heap;
        int start = heapStart;
        for (int i = 0; i < dimension; i++)
            result[i] = h.getFloat(start + i * Float.BYTES);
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
