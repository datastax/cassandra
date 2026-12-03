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

package org.apache.cassandra.index.sai.disk.vector;

import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;

/**
 * The mean of every vector an index's memtables have flushed, weighted by their rows, which a new Affine INT8 memtable
 * index centers on instead of fixing a mean of its own first vectors. Each flush folds in the mean of the memtable's
 * vectors, so the mean converges on the column's as data arrives, whatever order rows are written in. After a restart
 * it starts from the means the on-disk segments were written with (their NVQ means), before the first flush;
 * segments written without NVQ keep no mean, so without them the first memtable index fixes its own.
 * <p>
 * COSINE centers unit-length vectors, so for COSINE only means of unit-length vectors are folded in; a memtable or
 * segment holding other vectors adds nothing.
 */
public class LiveIndexMean
{
    private static final Logger logger = LoggerFactory.getLogger(LiveIndexMean.class);

    private double[] sum;
    private long rows;
    private boolean seeded;

    /** The mean to center a new memtable index on, or null when there is none yet. */
    public synchronized VectorFloat<?> get(IndexContext context)
    {
        if (!seeded)
        {
            seeded = true;
            seedFromSegments(context);
        }
        if (rows == 0)
            return null;
        var mean = VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(sum.length);
        for (int d = 0; d < sum.length; d++)
            mean.set(d, (float) (sum[d] / rows));
        return mean;
    }

    /**
     * Folds in the mean of {@code rows} flushed vectors.
     *
     * @param unitVectors whether every one of them is unit length; required for COSINE
     */
    public synchronized void add(VectorFloat<?> mean, long rows, boolean unitVectors, VectorSimilarityFunction similarity)
    {
        if (mean == null || rows <= 0 || (similarity == VectorSimilarityFunction.COSINE && !unitVectors))
            return;
        if (sum == null)
            sum = new double[mean.length()];
        if (sum.length != mean.length())
            return;
        for (int d = 0; d < sum.length; d++)
            sum[d] += (double) mean.get(d) * rows;
        this.rows += rows;
    }

    private void seedFromSegments(IndexContext context)
    {
        var view = context.getReferencedView(TimeUnit.SECONDS.toNanos(5));
        if (view == null)
            return;
        try
        {
            for (SSTableIndex index : view.getIndexes())
            {
                for (Segment segment : index.getSegments())
                {
                    if (!(segment.getIndexSearcher() instanceof V2VectorIndexSearcher))
                        continue;
                    var graph = ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph;
                    add(graph.nvqMean(), segment.metadata.numRows, graph.containsUnitVectors(),
                        context.getIndexWriterConfig().getSimilarityFunction());
                }
            }
        }
        catch (RuntimeException e)
        {
            // a mean is an optimization: without one, memtable indexes fix their own
            logger.warn("Unable to read the vector means of {}'s segments", context, e);
        }
        finally
        {
            view.release();
        }
    }
}
