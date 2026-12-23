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
import java.util.concurrent.atomic.AtomicLong;

import io.github.jbellis.jvector.graph.InPlaceVectorValues;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.util.DenseIntMap;
import io.github.jbellis.jvector.util.RamUsageEstimator;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

/**
 * A memtable index's vectors by ordinal, each read from the memtable's stored copy once its write completes (see
 * {@link MemtableVector}), so the index holds no full-precision copy of its own. {@link #getVector} returns a new
 * vector; reranking reads through {@link #getVectorInto}, which allocates nothing. Where the vector provider scores in
 * place, exact scores read stored copies in native memory directly ({@link #storedAddress}).
 */
public class MemtableVectorValues implements RamAwareVectorValues, InPlaceVectorValues
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    private final int dimension;
    private final DenseIntMap<MemtableVector> values = new DenseIntMap<>(1024);
    // heap charged for incoming vectors not yet attached to the memtable's stored copies
    private final AtomicLong incomingBytes = new AtomicLong();

    public MemtableVectorValues(int dimension)
    {
        this.dimension = dimension;
    }

    /**
     * @return the heap the new entry holds: its reference and the memtable vector, without the incoming vector, which
     *         {@link #chargeIncoming} counts
     */
    public long add(int ordinal, MemtableVector vector)
    {
        if (!values.compareAndPut(ordinal, null, vector))
            throw new IllegalStateException("Vector already exists for ordinal " + ordinal);
        return RamUsageEstimator.NUM_BYTES_OBJECT_REF + MemtableVector.SHALLOW_SIZE;
    }

    /**
     * Counts the incoming vector that {@code vector} keeps until {@link #attach} releases it. Called once the vector is
     * added to the graph: a write that fails before is charged nothing, so nothing may be released for it.
     *
     * @return the heap of the incoming vector, for the caller to charge to the memtable
     */
    public long chargeIncoming(MemtableVector vector)
    {
        long incoming = vector.chargeIncoming();
        incomingBytes.addAndGet(incoming);
        return incoming;
    }

    /**
     * Points {@code vector} at the memtable's stored copy {@code value} (see {@link MemtableVector#attach}).
     *
     * @return the heap released, for the caller to return to the memtable's pool
     */
    public long attach(MemtableVector vector, ByteBuffer value)
    {
        long released = vector.attach(value);
        if (released > 0)
            incomingBytes.addAndGet(-released);
        return released;
    }

    @Override
    public int size()
    {
        return values.size();
    }

    @Override
    public int dimension()
    {
        return dimension;
    }

    @Override
    public VectorFloat<?> getVector(int i)
    {
        MemtableVector vector = values.get(i);
        return vector == null ? null : vector.vector();
    }

    @Override
    public void getVectorInto(int node, VectorFloat<?> destination, int offset)
    {
        values.get(node).readInto(destination, offset);
    }

    @Override
    public ByteOrder storedByteOrder()
    {
        return ByteOrder.BIG_ENDIAN;
    }

    @Override
    public long storedAddress(int node)
    {
        MemtableVector vector = values.get(node);
        return vector == null ? 0 : vector.storedAddress();
    }

    @Override
    public boolean isValueShared()
    {
        return false;
    }

    @Override
    public MemtableVectorValues copy()
    {
        // every read returns a new vector or reads into the caller's, so this can be shared
        return this;
    }

    /**
     * A view for the streaming index whose {@link #getVector} returns a vector's own copy while it holds one, and
     * otherwise reads into a scratch vector of the view's own, valid until its next read; JVector reads it through a
     * copy per thread.
     */
    public RandomAccessVectorValues sharedView()
    {
        return new SharedView();
    }

    private class SharedView implements RandomAccessVectorValues
    {
        private final VectorFloat<?> scratch = vts.createFloatVector(dimension);

        @Override
        public int size()
        {
            return values.size();
        }

        @Override
        public int dimension()
        {
            return dimension;
        }

        @Override
        public VectorFloat<?> getVector(int i)
        {
            MemtableVector vector = values.get(i);
            if (vector == null)
                return null;
            if (vector.holdsCopy())
                return vector.vector();
            vector.readInto(scratch, 0);
            return scratch;
        }

        @Override
        public void getVectorInto(int node, VectorFloat<?> destination, int offset)
        {
            MemtableVectorValues.this.getVectorInto(node, destination, offset);
        }

        @Override
        public boolean isValueShared()
        {
            return true;
        }

        @Override
        public RandomAccessVectorValues copy()
        {
            return new SharedView();
        }
    }

    /**
     * A view whose vectors are the memtable vectors themselves, the keys of the index's postings map, for writers that
     * look postings up by ordinal through the vectors.
     */
    public RandomAccessVectorValues mapKeys()
    {
        return new RandomAccessVectorValues()
        {
            @Override
            public int size()
            {
                return values.size();
            }

            @Override
            public int dimension()
            {
                return dimension;
            }

            @Override
            public VectorFloat<?> getVector(int i)
            {
                return values.get(i);
            }

            @Override
            public boolean isValueShared()
            {
                return false;
            }

            @Override
            public RandomAccessVectorValues copy()
            {
                return this;
            }
        };
    }

    /** The number of vectors that hold their own copy rather than reading the memtable's stored cell. */
    public int vectorsHoldingCopies()
    {
        int count = 0;
        for (int i = 0; i < values.size(); i++)
        {
            MemtableVector vector = values.get(i);
            if (vector != null && vector.holdsCopy())
                count++;
        }
        return count;
    }

    @Override
    public long ramBytesUsed()
    {
        return 2L * RamUsageEstimator.NUM_BYTES_OBJECT_REF
               + RamEstimation.denseIntMapRamUsed(values.size())
               + values.size() * (RamUsageEstimator.NUM_BYTES_OBJECT_REF + MemtableVector.SHALLOW_SIZE)
               + incomingBytes.get();
    }
}
