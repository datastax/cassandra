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

package org.apache.cassandra.schema;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.RestorableMeter;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.nodes.PeerInfo;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node started in the DSE 6 mode runs the writers of the local system tables (system.local, peers, peer_events,
 * compaction_history, paxos, batches, prepared_statements, sstable_activity, size_estimates, a TRUNCATE) and flushes:
 * every sstable of a table DSE 6.9.26 has ({@code test/data/dse-compat/schema/dse-6.9.26/describe-schema.txt}) holds
 * only columns DSE has, with DSE's types, and DSE's key and clustering types, so that a later write of a column DSE
 * lacks fails here rather than at DSE's start after a rollback. The mode DSE_6_8 writes the same tables, and the
 * columns of DSE 6.8.65's system keyspaces, their types and keys, are those of DSE 6.9.26.
 */
public class Dse6FlushedSystemTablesTest extends CQLTester
{
    private static final Pattern TABLE = Pattern.compile("CREATE TABLE (\\w+)\\.\"?(\\w+)\"? \\((.*?)\\n\\) WITH",
                                                         Pattern.DOTALL);
    private static final Pattern PRIMARY_KEY = Pattern.compile("PRIMARY KEY \\((.*)\\)");
    private static final Set<String> KEYSPACES = Set.of(SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                        SchemaConstants.SCHEMA_KEYSPACE_NAME,
                                                        SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                        SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        SchemaConstants.TRACE_KEYSPACE_NAME);

    @BeforeClass
    public static void setUpClass()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_9;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BtiFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
    }

    @Test
    public void flushedSystemTablesHaveDse6sColumnsAndKeyTypes() throws Throwable
    {
        Map<String, DseTable> dse = dseTables();
        assertThat(dse).containsKeys("system.local", "system.paxos", "system.batches", "system.compaction_history");

        // what the start wrote, the schema rows included, before this test's own schema changes
        assertFlushedAsDseDefines(dse, KEYSPACES);

        // the schema is frozen in the mode: the tables of the test need the property, and their schema rows are not
        // checked
        try (WithProperties allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            createTable("CREATE TABLE %s (k int, c int, v int, l list<int>, PRIMARY KEY (k, c))");
            ColumnFamilyStore user = getCurrentColumnFamilyStore();
            user.disableAutoCompaction();
            for (int i = 0; i < 2; i++)
            {
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", i, i, i);
                flush();
            }
            // compaction_history and sstable_activity
            compact();
            SSTableReader sstable = user.getLiveSSTables().iterator().next();
            SystemKeyspace.persistSSTableReadMeter(KEYSPACE, currentTable(), sstable.descriptor.id,
                                                   new RestorableMeter(1.0, 2.0));
            // batches and paxos (a statement with a condition run here does not go through Paxos)
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 7)
                                                                   .timestamp(FBUtilities.timestampMicros());
            builder.row(7).add("v", 7).add("l", List.of(1));
            Mutation mutation = builder.buildAsMutation();
            PartitionUpdate update = mutation.getPartitionUpdates().iterator().next();
            Ballot ballot = Ballot.atUnixMicrosWithLsb(FBUtilities.timestampMicros(), 0, Ballot.Flag.GLOBAL);
            SystemKeyspace.savePaxosProposal(new Commit.Proposal(ballot, update));
            SystemKeyspace.savePaxosCommit(new Commit.Committed(ballot, update));
            BatchlogManager.store(Batch.createLocal(TimeUUID.Generator.nextTimeUUID(), FBUtilities.timestampMicros(),
                                                    List.of(mutation)));
            // prepared_statements, peer_events, size_estimates
            SystemKeyspace.writePreparedStatement(KEYSPACE, MD5Digest.compute("SELECT * FROM t"), "SELECT * FROM t",
                                                  FBUtilities.timestampMicros());
            InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.42");
            SystemKeyspace.updateHintsDropped(peer, TimeUUID.Generator.nextTimeUUID(), 3);
            SystemKeyspace.updateSizeEstimates(KEYSPACE, currentTable(), new HashMap<>());
            // system.local, with a truncation record, and the peers
            execute("TRUNCATE %s");
            NodesPersistence persistence = new NodesPersistence();
            persistence.saveLocal(persistence.loadLocal());
            persistence.savePeer(new PeerInfo().setPeerAddressAndPort(peer)
                                               .setHostId(UUID.randomUUID())
                                               .setDataCenter("dc1")
                                               .setRack("r1"));
        }

        Set<String> checked = assertFlushedAsDseDefines(dse, Set.of(SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                                    SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                                    SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                    SchemaConstants.TRACE_KEYSPACE_NAME));
        assertThat(checked).containsAll(Set.of("system.local", "system.peers", "system.peer_events",
                                               "system.compaction_history", "system.sstable_activity",
                                               "system.paxos", "system.batches", "system.prepared_statements",
                                               "system.size_estimates"));
    }

    /**
     * Flushes every table of {@code keyspaces} and checks each live sstable of a table DSE has; returns the tables with
     * a checked sstable.
     */
    private static Set<String> assertFlushedAsDseDefines(Map<String, DseTable> dse, Set<String> keyspaces)
    {
        Set<String> checked = new HashSet<>();
        for (String keyspace : keyspaces)
        {
            // the distributed system keyspaces exist only once the node joins the ring
            if (Schema.instance.getKeyspaceMetadata(keyspace) == null)
                continue;
            for (ColumnFamilyStore cfs : Keyspace.open(keyspace).getColumnFamilyStores())
            {
                DseTable table = dse.get(keyspace + '.' + cfs.name);
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
                if (table == null)
                    continue;
                for (SSTableReader sstable : cfs.getLiveSSTables())
                {
                    String where = keyspace + '.' + cfs.name + ' ' + sstable.descriptor.baseFile().name();
                    assertThat(sstable.descriptor.id).as(where).isInstanceOf(SequenceBasedSSTableId.class);
                    assertThat(keyCql(sstable.header.keyType())).as(where + " key").isEqualTo(table.partitionKey);
                    List<String> clustering = new ArrayList<>();
                    for (AbstractType<?> type : sstable.header.clusteringTypes())
                        clustering.add(cql(type));
                    assertThat(clustering).as(where + " clustering").isEqualTo(table.clustering);
                    sstable.header.columns().forEach(column -> {
                        String name = column.name.toString();
                        assertThat(table.columns).as(where + " lacks " + name).containsKey(name);
                        assertThat(cql(column.type)).as(where + ' ' + name).isEqualTo(table.columns.get(name));
                    });
                    checked.add(keyspace + '.' + cfs.name);
                }
            }
        }
        assertThat(checked).isNotEmpty();
        return checked;
    }

    /** A composite partition key as the tuple of its components, as {@link #dseTables()} writes it. */
    private static String keyCql(AbstractType<?> type)
    {
        if (!(type instanceof CompositeType))
            return cql(type);
        List<String> components = new ArrayList<>();
        for (AbstractType<?> component : type.subTypes())
            components.add(cql(component));
        return "tuple<" + String.join(", ", components) + '>';
    }

    private static String cql(AbstractType<?> type)
    {
        return type.asCQL3Type().toString();
    }

    private static final class DseTable
    {
        final Map<String, String> columns = new LinkedHashMap<>();
        String partitionKey;
        final List<String> clustering = new ArrayList<>();
    }

    /** The tables of DSE 6.9.26's local and distributed system keyspaces as cqlsh describes them. */
    private static Map<String, DseTable> dseTables() throws IOException
    {
        String schema = new String(Files.readAllBytes(DseFixtures.describeSchema(DseFixtures.DseVersion.DSE_6_9_26)),
                                   StandardCharsets.UTF_8);
        Map<String, DseTable> tables = new HashMap<>();
        Matcher matcher = TABLE.matcher(schema);
        while (matcher.find())
        {
            if (!KEYSPACES.contains(matcher.group(1)))
                continue;
            DseTable table = new DseTable();
            List<String> partitionKey = new ArrayList<>();
            List<String> clustering = new ArrayList<>();
            for (String line : matcher.group(3).split("\n"))
            {
                line = line.trim();
                if (line.endsWith(","))
                    line = line.substring(0, line.length() - 1);
                if (line.isEmpty())
                    continue;
                Matcher key = PRIMARY_KEY.matcher(line);
                if (line.startsWith("PRIMARY KEY") && key.matches())
                {
                    String spec = key.group(1);
                    if (spec.startsWith("("))
                    {
                        int end = spec.indexOf(')');
                        partitionKey.addAll(names(spec.substring(1, end)));
                        spec = spec.substring(end + 1);
                    }
                    else
                    {
                        int comma = spec.indexOf(',');
                        partitionKey.add(comma < 0 ? spec.trim() : spec.substring(0, comma).trim());
                        spec = comma < 0 ? "" : spec.substring(comma);
                    }
                    clustering.addAll(names(spec));
                    continue;
                }
                boolean primaryKey = line.endsWith(" PRIMARY KEY");
                if (primaryKey)
                    line = line.substring(0, line.length() - " PRIMARY KEY".length());
                int space = line.indexOf(' ');
                String name = line.substring(0, space).replace("\"", "");
                table.columns.put(name, line.substring(space + 1).replace(" static", ""));
                if (primaryKey)
                    partitionKey.add(name);
            }
            List<String> keyTypes = new ArrayList<>();
            for (String name : partitionKey)
                keyTypes.add(table.columns.remove(name));
            table.partitionKey = keyTypes.size() == 1 ? keyTypes.get(0) : "tuple<" + String.join(", ", keyTypes) + '>';
            for (String name : clustering)
                table.clustering.add(table.columns.remove(name));
            tables.put(matcher.group(1) + '.' + matcher.group(2), table);
        }
        return tables;
    }

    private static List<String> names(String list)
    {
        List<String> names = new ArrayList<>();
        for (String name : list.split(","))
            if (!name.trim().isEmpty())
                names.add(name.trim().replace("\"", ""));
        return names;
    }
}
