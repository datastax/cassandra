/*
 * Copyright DataStax, Inc.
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

import java.util.List;

import com.google.common.annotations.VisibleForTesting;

import io.github.jbellis.jvector.graph.StreamingPQIndex;
import io.github.jbellis.jvector.management.GraphIndexBuilderConfig;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.index.sai.disk.format.Version;

public class JVectorVersionUtil
{
    /*
     * Some attributes are volatile to allow for changing in unit tests. Thery are only accessed on flush and compaction,
     * so their access is infrequent.
     */

    /** Whether to fuse quantized vectors into the graph when writing indexes, assuming all other conditions are met. */
    public static volatile boolean ENABLE_FUSED = CassandraRelevantProperties.SAI_VECTOR_ENABLE_FUSED.getBoolean();
    public static volatile boolean ENABLE_NVQ = CassandraRelevantProperties.SAI_VECTOR_ENABLE_NVQ.getBoolean();
    public static volatile boolean FLUSH_ENABLE_NVQ = CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENABLE_NVQ.getBoolean();
    public static final int NUM_SUB_VECTORS = CassandraRelevantProperties.SAI_VECTOR_NVQ_NUM_SUB_VECTORS.getInt();

    // the cassandra.sai.vector.reconnect_orphans value last applied to JVector; null until one is
    private static volatile String appliedReconnectOrphans;

    /** The memtable vector index kinds {@code cassandra.sai.vector.live_index} accepts. */
    private static final List<String> LIVE_INDEX_KINDS = List.of("fp", "aint8", "pq");

    /** Clusters per subspace that a PQ memtable index trains, as flushes do. */
    public static final int LIVE_PQ_CLUSTERS = 256;

    /**
     * Why the node's memtable vector index settings are invalid, or null if they are valid. A PQ memtable index trains
     * {@link #LIVE_PQ_CLUSTERS} clusters per subspace, so it needs at least that many training vectors.
     */
    public static String liveIndexSettingsError()
    {
        var kind = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX;
        if (LIVE_INDEX_KINDS.stream().noneMatch(kind.getString()::equalsIgnoreCase))
            return kind.getKey() + " must be one of " + String.join(", ", LIVE_INDEX_KINDS) + ", got " + kind.getString();
        var training = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS;
        int trainingVectors = training.getInt();
        if (trainingVectors < 0)
            return training.getKey() + " must not be negative, got " + trainingVectors;
        if ("pq".equalsIgnoreCase(kind.getString()) && trainingVectors > 0 && trainingVectors < LIVE_PQ_CLUSTERS)
            return training.getKey() + " must be 0 (the default) or at least " + LIVE_PQ_CLUSTERS + " with " +
                   kind.getKey() + "=pq, got " + trainingVectors;
        return null;
    }

    /**
     * A warning about the node's memtable vector index settings, or null if there is none: a PQ memtable index trained
     * on fewer vectors than JVector recommends for its clusters gives less accurate codes.
     */
    public static String liveIndexSettingsWarning()
    {
        var training = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS;
        int trainingVectors = training.getInt();
        int recommended = StreamingPQIndex.DEFAULT_POINTS_PER_CLUSTER * LIVE_PQ_CLUSTERS;
        if ("pq".equalsIgnoreCase(CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.getString())
            && trainingVectors >= LIVE_PQ_CLUSTERS && trainingVectors < recommended)
            return training.getKey() + '=' + trainingVectors + " trains the PQ memtable index's " + LIVE_PQ_CLUSTERS +
                   " clusters on fewer than JVector's recommended " + recommended + " vectors (" +
                   StreamingPQIndex.DEFAULT_POINTS_PER_CLUSTER + " per cluster), so its codes may be less accurate; " +
                   "0 uses the recommended count.";
        return null;
    }

    /**
     * Applies the node's graph builder settings to JVector, whose graph builders read them from a process-wide,
     * JMX-managed configuration when they are created. Called before every SAI graph builder is created, it applies
     * a setting only when its property has changed since it was last applied, so changes made through JVector's JMX are
     * kept until then.
     */
    public static void applyGraphBuilderSettings()
    {
        String reconnectOrphans = CassandraRelevantProperties.SAI_VECTOR_RECONNECT_ORPHANS.getString();
        if (reconnectOrphans != null && !reconnectOrphans.equals(appliedReconnectOrphans))
        {
            applyGraphBuilderSettings(GraphIndexBuilderConfig.getInstance());
            appliedReconnectOrphans = reconnectOrphans;
        }
    }

    /**
     * Sets JVector's orphan repair only when {@code cassandra.sai.vector.reconnect_orphans} is set, so that otherwise
     * JVector's own setting ({@code -Djvector.reconnectOrphans} or JMX) applies.
     */
    @VisibleForTesting
    static void applyGraphBuilderSettings(GraphIndexBuilderConfig config)
    {
        if (CassandraRelevantProperties.SAI_VECTOR_RECONNECT_ORPHANS.isPresent())
            config.setReconnectOrphans(CassandraRelevantProperties.SAI_VECTOR_RECONNECT_ORPHANS.getBoolean());
    }

    /**
     * Decide whether we should write NVQ vectors to disk.
     * With NVQ, we use M * (7 + D / M) bytes, where D is the number of dimensions and M is the number of subvectors.
     * For FP vectors, we trivially use 4D bytes
     * @param dimension vector dimension for the index
     * @param version SAI on disk version, which internally determines the jvector version
     * @return true if NVQ should be used for the graph or false otherwise
     */
    public static boolean shouldWriteNVQ(int dimension, Version version)
    {
        return ENABLE_NVQ && versionSupportsNVQ(version) && NUM_SUB_VECTORS * (7 + dimension / NUM_SUB_VECTORS) < 4 * dimension;
    }

    public static boolean versionSupportsNVQ(Version version)
    {
        return version.onDiskFormat().jvectorFileFormatVersion() >= 4;
    }

    /**
     * Decide whether to attempt to write the quantized vectors as fused parts of the graph. Note that this method
     * does not take into account whether the graph has enough information to build a quantization, as that depends on
     * external factors.
     * <p>
     * FusedPQ is not supported in versions before FA, so it is not enabled regardless of any config.
     * For version FA, FusedPQ is always enabled regardless of {@code ENABLE_FUSED}.
     * For version FB and later, FusedPQ is opt-in via {@code cassandra.sai.vector.enable_fused}.
     *
     * @param version the SAI on disk format to use when writing to disk
     * @return true if conditions are met, false otherwise
     */
    public static boolean shouldWriteFused(Version version)
    {
        if (!versionSupportsFused(version))
            return false;
        // FA always uses FusedPQ; FB+ requires the flag to be set
        return version.equals(Version.FA) || ENABLE_FUSED;
    }

    public static boolean versionSupportsFused(Version version)
    {
        return version.onDiskFormat().jvectorFileFormatVersion() >= 6;
    }
}
