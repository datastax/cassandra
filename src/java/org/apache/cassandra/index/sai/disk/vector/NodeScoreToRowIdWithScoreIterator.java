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

import java.io.IOException;
import java.util.PrimitiveIterator;
import java.util.stream.IntStream;

import io.github.jbellis.jvector.graph.SearchResult;
import org.apache.cassandra.index.sai.utils.RowIdWithScore;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;

/**
 * An iterator over {@link RowIdWithScore} sorted by score descending. The iterator converts ordinals (node ids) to
 * segment row ids and pairs them with the score given by the index.
 */
public class NodeScoreToRowIdWithScoreIterator extends AbstractIterator<RowIdWithScore>
{
    private final CloseableIterator<SearchResult.NodeScore> nodeScores;
    private final RowIdsView rowIdsView;
    private final boolean isScoreApproximate;
    private final float scoreScale;

    private PrimitiveIterator.OfInt segmentRowIdIterator = IntStream.empty().iterator();
    private float currentScore;

    public NodeScoreToRowIdWithScoreIterator(CloseableIterator<SearchResult.NodeScore> nodeScores,
                                             RowIdsView rowIdsView,
                                             boolean isScoreApproximate)
    {
        this(nodeScores, rowIdsView, isScoreApproximate, 1);
    }

    /**
     * @param scoreScale scales the scores' distance from 0.5, the score of orthogonal vectors
     */
    public NodeScoreToRowIdWithScoreIterator(CloseableIterator<SearchResult.NodeScore> nodeScores,
                                             RowIdsView rowIdsView,
                                             boolean isScoreApproximate,
                                             float scoreScale)
    {
        this.nodeScores = nodeScores;
        this.rowIdsView = rowIdsView;
        this.isScoreApproximate = isScoreApproximate;
        this.scoreScale = scoreScale;
    }

    @Override
    protected RowIdWithScore computeNext()
    {
        try
        {
            if (segmentRowIdIterator.hasNext())
                return new RowIdWithScore(segmentRowIdIterator.nextInt(), currentScore, isScoreApproximate);

            while (nodeScores.hasNext())
            {
                SearchResult.NodeScore result = nodeScores.next();
                currentScore = scoreScale == 1 ? result.score : 0.5f + (result.score - 0.5f) * scoreScale;
                var ordinal = result.node;
                segmentRowIdIterator = rowIdsView.getSegmentRowIdsMatching(ordinal);
                if (segmentRowIdIterator.hasNext())
                    return new RowIdWithScore(segmentRowIdIterator.nextInt(), currentScore, isScoreApproximate);
            }
            return endOfData();
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(rowIdsView, nodeScores);
    }
}
