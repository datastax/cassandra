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

import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorUtil;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.compress.BufferType;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE;

/**
 * The vectors a memtable index builds and searches its graph with, and those it reranks with. Each value is a supported
 * combination, named {@code <primary type>[_rerank_<rerank type>]}. The graph's structure and parameters come from the
 * index options, whatever the vector type.
 */
public enum MemtableVectorType
{
    /** Full-precision vectors that the index keeps its own copy of. */
    FP32_COPY(false, false),
    /** Full-precision vectors read in place from the memtable's stored cells. */
    FP32(true, false),
    /** Affine INT8 codes, not reranked. */
    AINT8(true, true),
    /** Affine INT8 codes, reranked with the full-precision vectors in the memtable's stored cells. */
    AINT8_RERANK_FP32(true, false);

    private static final Logger logger = LoggerFactory.getLogger(MemtableVectorType.class);
    private static final AtomicBoolean unknownTypeLogged = new AtomicBoolean();

    /** Whether the index reads the memtable's stored vectors, through a streaming index, rather than its own copies. */
    final boolean readsMemtableVectors;
    /** Whether searches return the primary type's approximate scores, not reranked with exact ones. */
    final boolean returnsApproximateScores;

    MemtableVectorType(boolean readsMemtableVectors, boolean returnsApproximateScores)
    {
        this.readsMemtableVectors = readsMemtableVectors;
        this.returnsApproximateScores = returnsApproximateScores;
    }

    /**
     * The type that is set, whether or not this node can use it.
     *
     * @throws IllegalArgumentException if the setting names no type
     */
    public static MemtableVectorType configured()
    {
        String value = SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.getString();
        // not getEnum, whose upper-casing depends on the default locale
        for (MemtableVectorType type : values())
            if (type.name().equalsIgnoreCase(value))
                return type;
        throw new IllegalArgumentException(SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.getKey() + " must be one of " +
                                           Arrays.toString(values()).toLowerCase(Locale.ROOT) + ", got " + value);
    }

    /**
     * The type memtable indexes use: the one that is set, except that {@link #FP32} becomes {@link #FP32_COPY} where
     * vectors can't be scored in place, since every score would first copy its vector out of the memtable. A setting
     * that names no type, which the startup check refuses, is {@link #FP32_COPY}: writes must not fail for it.
     */
    public static MemtableVectorType effective()
    {
        MemtableVectorType type;
        try
        {
            type = configured();
        }
        catch (IllegalArgumentException e)
        {
            if (unknownTypeLogged.compareAndSet(false, true))
                logger.error("{}; memtable vector indexes use fp32_copy", e.getMessage());
            return FP32_COPY;
        }
        return type == FP32 && !canScoreInPlace() ? FP32_COPY : type;
    }

    /** Whether the memtable's stored vectors can be scored where they are: only in native memory, on JDK 22 or later. */
    static boolean canScoreInPlace()
    {
        return VectorUtil.supportsInPlaceScoring()
               && DatabaseDescriptor.getMemtableAllocationType().toBufferType() == BufferType.OFF_HEAP;
    }
}
