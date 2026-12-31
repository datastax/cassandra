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

package org.apache.cassandra.distributed.test.dsecompat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.commons.io.FileUtils;

import com.google.common.collect.ImmutableMap;

import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * The helpers of the tests of nodes in the DSE modes on the files of DSE nodes with materialized views
 * ({@link DseFixtures#viewsNodeDirectory}).
 */
final class DseViewsFixture
{
    private DseViewsFixture()
    {
    }

    /**
     * The rows of each view the DSE node of the fixture returned, as cqlsh printed them: {@code name=value} per column,
     * without the user type column {@code u}, whose text form differs.
     */
    static Map<String, List<String>> dseRows(DseViewsNode node) throws IOException
    {
        Map<String, List<String>> rows = new HashMap<>();
        List<String> lines = Files.readAllLines(DseFixtures.ROOT.resolve(node.fixture).resolve(node.dir + "-rows.txt"));
        for (int i = 0; i < lines.size(); i++)
        {
            String view = lines.get(i).substring("> SELECT * FROM v.".length());
            String[] names = cqlshCells(lines.get(i + 1));
            List<String> viewRows = new ArrayList<>();
            for (i += 3; !lines.get(i).startsWith("("); i++)
                viewRows.add(namedRow(names, cqlshCells(lines.get(i))));
            rows.put(view, viewRows);
        }
        return rows;
    }


    static String[] cqlshCells(String line)
    {
        String[] cells = line.split("\\|");
        for (int i = 0; i < cells.length; i++)
            cells[i] = cells[i].trim();
        return cells;
    }


    static String namedRow(String[] names, Object[] values)
    {
        List<String> cells = new ArrayList<>();
        for (int i = 0; i < names.length; i++)
        {
            if (!names[i].equals("u"))
                cells.add(names[i] + '=' + values[i]);
        }
        return String.join(", ", cells);
    }


    static List<String> namedRows(Cluster cluster, String view)
    {
        SimpleQueryResult result = cluster.coordinator(1)
                                          .executeWithResult("SELECT * FROM v." + view, ConsistencyLevel.ONE);
        String[] names = result.names().toArray(new String[0]);
        List<String> rows = new ArrayList<>();
        for (Object[] row : result.toObjectArrays())
            rows.add(namedRow(names, row));
        return rows;
    }


    static List<String> viewRows(Cluster cluster, String view)
    {
        List<String> rows = new ArrayList<>();
        for (Object[] row : cluster.coordinator(1).execute("SELECT * FROM v." + view, ConsistencyLevel.ONE))
            rows.add(Arrays.toString(row));
        return rows;
    }


    // builds the view again from its base, as the view builder does
    static void rebuild(IInvokableInstance node, String view)
    {
        node.runOnInstance(() -> {
            Keyspace keyspace = Keyspace.open("v");
            keyspace.getColumnFamilyStore(view).truncateBlocking();
            keyspace.viewManager.getByName(view).forceRebuild();
        });
        Util.spinAssertEquals(true, () -> node.callOnInstance(() -> SystemKeyspace.isViewBuilt("v", view)), 60);
        node.flush("v");
    }


    /**
     * The contents of the sstables of a table, merged: the partition key, clustering, primary key liveness, row
     * deletion and cells of each row, with timestamps and TTLs but without local deletion times, which depend on when
     * the write was made.
     */
    static List<String> cells(IInvokableInstance node, String table)
    {
        return node.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open("v").getColumnFamilyStore(table);
            TableMetadata metadata = cfs.metadata();
            List<ISSTableScanner> scanners = cfs.getLiveSSTables().stream().map(SSTableReader::getScanner)
                                                .collect(Collectors.toList());
            List<String> lines = new ArrayList<>();
            if (scanners.isEmpty())
                return lines;
            UnfilteredPartitionIterators.MergeListener listener = UnfilteredPartitionIterators.MergeListener.NOOP;
            try (UnfilteredPartitionIterator partitions = UnfilteredPartitionIterators.merge(scanners, listener))
            {
                while (partitions.hasNext())
                {
                    try (UnfilteredRowIterator partition = partitions.next())
                    {
                        String key = metadata.partitionKeyType.getString(partition.partitionKey().getKey());
                        if (!partition.partitionLevelDeletion().isLive())
                            lines.add(key + " partition deletion@" +
                                      partition.partitionLevelDeletion().markedForDeleteAt());
                        if (!partition.staticRow().isEmpty())
                            lines.add(key + ' ' + describe(metadata, partition.staticRow()));
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            lines.add(key + ' ' + (unfiltered.isRow() ? describe(metadata, (Row) unfiltered)
                                                                      : describe(metadata,
                                                                                 (RangeTombstoneMarker) unfiltered)));
                        }
                    }
                }
            }
            return lines;
        });
    }


    /**
     * A one-node cluster in {@code mode} whose node, not started, has the files of {@code dse}.
     */
    static Cluster cluster(DseViewsNode dse, String mode) throws IOException
    {
        Cluster cluster = Cluster.build(1)
                                 .withTokenSupplier((TokenSupplier) nodeId -> Collections.singletonList(dse.token))
                                 .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(1, "dc1", "rack1"))
                                 .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                   .set("cluster_name", "dse_fixture")
                                                   .set("storage_compatibility_mode", mode)
                                                   .set("materialized_views_enabled", true)
                                                   .set("sstable",
                                                        ImmutableMap.of("selected_format",
                                                                        mode.equals("DSE_5_1") ? "big" : "bti")))
                                 .createWithoutStarting();
        install(cluster.get(1), dse);
        return cluster;
    }


    static void install(IInvokableInstance node, DseViewsNode dse) throws IOException
    {
        Path fixture = DseFixtures.viewsNodeDirectory(dse);
        Path data = Paths.get(((String[]) node.config().get("data_file_directories"))[0]);
        for (String keyspace : new String[]{ SchemaConstants.SCHEMA_KEYSPACE_NAME,
                                             SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                             "v" })
            FileUtils.copyDirectory(fixture.resolve(keyspace).toFile(), data.resolve(keyspace).toFile());
        // DSE 5.1 keeps its node metadata in system.local and system.peers
        if (Files.exists(fixture.resolve("nodes")))
            FileUtils.copyDirectory(fixture.resolve("nodes").toFile(),
                                    new File((String) node.config().get("metadata_directory"), "nodes"));
    }


    /**
     * Makes the writes of the fixture on the base table {@code base}, except those in {@code skipped}.
     */
    static void replay(Cluster cluster, String base, List<String> skipped) throws IOException, InterruptedException
    {
        List<String> statements = new ArrayList<>(DseFixtures.viewsWrites(base));
        statements.removeAll(skipped);
        replay(cluster, statements);
    }


    /**
     * Makes the writes {@code statements}, with the {@code -- flush} and {@code -- sleep <seconds>} lines of the
     * fixtures, and flushes.
     */
    static void replay(Cluster cluster, List<String> statements) throws InterruptedException
    {
        for (String statement : statements)
        {
            if (statement.equals("-- flush"))
                flush(cluster.get(1));
            else if (statement.startsWith("-- sleep "))
                Thread.sleep(1000L * Integer.parseInt(statement.substring("-- sleep ".length())));
            else
                cluster.coordinator(1).execute(statement, ConsistencyLevel.ONE);
        }
        flush(cluster.get(1));
    }

    /**
     * Flushes keyspace {@code v} once the view updates of the writes made, which can be applied on the view mutation
     * stage, are.
     */
    static void flush(IInvokableInstance node)
    {
        waitForViewMutations(node);
        node.flush("v");
    }

    static void waitForViewMutations(IInvokableInstance node)
    {
        node.runOnInstance(() -> Util.spinAssertEquals(true, () -> Stage.VIEW_MUTATION.getPendingTaskCount() == 0 &&
                                                                   Stage.VIEW_MUTATION.getActiveTaskCount() == 0, 60));
    }


    static String describe(TableMetadata metadata, Row row)
    {
        StringBuilder builder = new StringBuilder(row.clustering().toString(metadata));
        builder.append(" liveness=");
        if (row.primaryKeyLivenessInfo().isEmpty())
            builder.append('-');
        else
            builder.append(row.primaryKeyLivenessInfo().timestamp())
                   .append(row.primaryKeyLivenessInfo().isExpiring()
                           ? " ttl=" + row.primaryKeyLivenessInfo().ttl()
                           : "");
        builder.append(" deletion=")
               .append(row.deletion().isLive()
                       ? "-"
                       : row.deletion().time().markedForDeleteAt() +
                         (row.deletion().isShadowable() ? " shadowable" : ""));
        for (ColumnData data : row)
        {
            if (data.column().isComplex())
            {
                ComplexColumnData complex = (ComplexColumnData) data;
                if (!complex.complexDeletion().isLive())
                    builder.append(' ').append(data.column().name).append(" deleted@")
                           .append(complex.complexDeletion().markedForDeleteAt());
                for (Cell<?> cell : complex)
                    builder.append(' ').append(describe(cell));
            }
            else
            {
                builder.append(' ').append(describe((Cell<?>) data));
            }
        }
        return builder.toString();
    }


    static String describe(TableMetadata metadata, RangeTombstoneMarker marker)
    {
        String bound = marker.clustering().toString(metadata) + ' ' + marker.kind();
        if (marker.isBoundary())
            return bound + " close@" + marker.closeDeletionTime(false).markedForDeleteAt() +
                   " open@" + marker.openDeletionTime(false).markedForDeleteAt();
        return bound + (marker.isOpen(false)
                        ? " open@" + marker.openDeletionTime(false).markedForDeleteAt()
                        : " close@" + marker.closeDeletionTime(false).markedForDeleteAt());
    }


    static String describe(Cell<?> cell)
    {
        String name =
            cell.column().name + (cell.path() == null ? "" : "[" + ByteBufferUtil.bytesToHex(cell.path().get(0)) + ']');
        if (cell.isTombstone())
            return name + '@' + cell.timestamp() + " deleted";
        return name + '@' + cell.timestamp() + (cell.isExpiring() ? " ttl=" + cell.ttl() : "") + " = " +
               ByteBufferUtil.bytesToHex(cell.buffer());
    }

}
