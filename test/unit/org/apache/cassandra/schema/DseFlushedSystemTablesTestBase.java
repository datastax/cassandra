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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.RestorableMeter;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.nodes.PeerInfo;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The writers of the local system tables and the check of the flushed sstables against DSE's definitions of the
 * tables, shared by the tests of the DSE modes.
 */
public abstract class DseFlushedSystemTablesTestBase extends CQLTester
{
    /** The tables {@link #runTheWriters} writes. */
    static final Set<String> WRITTEN = Set.of("system.local", "system.peers", "system.peer_events",
                                              "system.compaction_history", "system.sstable_activity",
                                              "system.paxos", "system.batches", "system.prepared_statements",
                                              "system.size_estimates");

    /** DSE's definition of a table, its types as CQL; a composite partition key as the tuple of its components. */
    static final class DseTable
    {
        final Map<String, String> columns = new HashMap<>();
        String partitionKey;
        final List<String> clustering = new ArrayList<>();
    }

    /**
     * The CQL queries of a node in the mode see DSE's system tables: no port column of system.local is written, and the
     * id of system.compaction_history is a uuid, which toTimestamp refuses.
     */
    protected void assertQueriesSeeDsesSystemTables() throws Throwable
    {
        UntypedResultSet.Row local = execute("SELECT broadcast_port, listen_port, rpc_port FROM system.local").one();
        for (String column : List.of("broadcast_port", "listen_port", "rpc_port"))
            assertThat(local.has(column)).as(column).isFalse();
        assertThatThrownBy(() -> execute("SELECT toTimestamp(id) FROM system.compaction_history"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("Invalid call to function totimestamp, none of its type signatures match");
    }

    /**
     * Creates a table and runs the writers of the tables of {@link #WRITTEN}, a TRUNCATE of the table included. The
     * caller lifts the schema freeze of the mode, which refuses both.
     */
    protected void runTheWriters() throws Throwable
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
        // for a generation that no sstable has, because the TRUNCATE below deletes the meters of the table's sstables
        SystemKeyspace.persistSSTableReadMeter(KEYSPACE, currentTable(), new SequenceBasedSSTableId(0),
                                               new RestorableMeter(1.0, 2.0));
        // batches and paxos (a statement with a condition run here does not go through Paxos)
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 7)
                                                               .timestamp(FBUtilities.timestampMicros());
        builder.row(7).add("v", 7).add("l", List.of(1));
        Mutation mutation = builder.buildAsMutation();
        PartitionUpdate update = mutation.getPartitionUpdates().iterator().next();
        Ballot ballot = Ballot.atUnixMicrosWithLsb(FBUtilities.timestampMicros(), 0, Ballot.Flag.GLOBAL);
        // with the TTL the Paxos paths give them under paxos_state_purging legacy, the default
        SystemKeyspace.savePaxosProposal(Commit.AcceptedWithTTL.withDefaultTTL(new Commit.Proposal(ballot, update)));
        SystemKeyspace.savePaxosCommit(Commit.CommittedWithTTL.withDefaultTTL(new Commit.Committed(ballot, update)));
        BatchlogManager.store(Batch.createLocal(TimeUUID.Generator.nextTimeUUID(), FBUtilities.timestampMicros(),
                                                List.of(mutation)));
        // prepared_statements, peer_events, size_estimates
        SystemKeyspace.writePreparedStatement(KEYSPACE, MD5Digest.compute("SELECT * FROM t"), "SELECT * FROM t",
                                              FBUtilities.timestampMicros());
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.42");
        SystemKeyspace.updateHintsDropped(peer, TimeUUID.Generator.nextTimeUUID(), 3);
        // with an estimate, because the range tombstone alone is fully expired and compaction could drop its sstable
        SystemKeyspace.updateSizeEstimates(KEYSPACE, currentTable(),
                                           Map.of(new Range<>(new LongToken(0), new LongToken(1)), Pair.create(1L, 1L)));
        // system.local, with a truncation record, and the peers
        execute("TRUNCATE %s");
        NodesPersistence persistence = new NodesPersistence();
        persistence.saveLocal(persistence.loadLocal());
        persistence.savePeer(new PeerInfo().setPeerAddressAndPort(peer)
                                           .setHostId(UUID.randomUUID())
                                           .setDataCenter("dc1")
                                           .setRack("r1"));
    }

    /**
     * Flushes every table of the keyspaces of {@code keyspaces} that the node has, and checks each live sstable of a
     * table DSE has: of version {@code sstableVersion} unless null, with a numeric id, only columns DSE has, with
     * DSE's types, and DSE's key and clustering types. Returns the tables with a checked sstable.
     */
    static Set<String> assertFlushedAsDseDefines(Map<String, DseTable> dse, Set<String> keyspaces,
                                                 String sstableVersion)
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
                    if (sstableVersion != null)
                        assertThat(sstable.descriptor.version.version).as(where).isEqualTo(sstableVersion);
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

    /** A composite partition key as the tuple of its components, as {@link DseTable#partitionKey} has it. */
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
}
