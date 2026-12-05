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

import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.service.DseAccessControlCheck;
import org.apache.cassandra.service.Dse6NonCoreTraces;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.streaming.StreamResultFuture;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The operational guards of the DSE 6 upgrade on a cluster of this software in {@code DSE_6} mode: every refused
 * operation answers with its error, the schema freeze applies to both statement paths and is lifted by the property,
 * no node can bootstrap or replace, the access-control check refuses a start, and {@code compatstatus} counts the
 * refusals (the assassination of a lost DSE node is {@link Dse6LostDseNodeTest}'s).
 * <p>
 * A node may only run in {@code DSE_6} mode once it has joined a ring (a former DSE node has), so the nodes
 * are started without the mode first, on the storage settings DSE reads (trie {@code bb}, numeric generations,
 * {@code HCD_1}), and restarted in the mode ({@code DSE_6_8}): the same restart as an upgraded DSE node.
 */
public class Dse6GuardsTest extends TestBaseImpl
{
    private static final String REASON = ": it is not available while the upgrade from DSE is in progress";
    private static final String SCHEMA_FROZEN = refused("schema change");
    private static final String ACCESS_CONTROLS_REFUSED = "storage_compatibility_mode DSE_6_8 refuses starting " +
                                                          "with DSE access controls: this software does not " +
                                                          "enforce them; found: ";
    private static final String ROW_GRANT = "VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})";
    /** A DSE node that exists only in the gossip state injected on node 1. */
    static final String DSE_NODE = "127.0.10.99:7012";
    /** A subnet of its own: in-JVM clusters of other suites on 127.0.0.x must not reach these nodes. */
    static final int SUBNET = 10;

    /**
     * The {@code DSE_6} mode sets {@code cassandra.trie_index_format_version} as a system property, which the in-JVM
     * instances share: every test starts without it and restores it, so that the order of the tests does not matter
     * (the {@code NONE} test must not run with the trie version of the mode).
     */
    private WithProperties trieIndexFormatVersion;

    @Before
    public void setSystemProperties()
    {
        trieIndexFormatVersion = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
    }

    @After
    public void restoreSystemProperties()
    {
        trieIndexFormatVersion.close();
    }

    private static void dseStorage(IInstanceConfig config)
    {
        config.with(Feature.NETWORK, Feature.GOSSIP)
              .set("storage_compatibility_mode", "HCD_1")
              .set("uuid_sstable_identifiers_enabled", false);
    }

    /**
     * Starts the nodes without the mode on DSE-readable storage settings, creates the test keyspace, then restarts each
     * node in DSE_6 mode.
     */
    static Cluster formerDseNodes(int nodes, Consumer<Cluster.Builder> more) throws Throwable
    {
        Cluster.Builder builder = Cluster.build(nodes).withSubnet(SUBNET).withDynamicPortAllocation(true)
                                         .withConfig(Dse6GuardsTest::dseStorage);
        more.accept(builder);
        Cluster cluster = builder.createWithoutStarting();
        try
        {
            try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION,
                                                                      DSE_6_TRIE_INDEX_FORMAT_VERSION))
            {
                cluster.startup();
                init(cluster);
            }
            for (int node = 1; node <= nodes; node++)
                restartInDse6Mode(cluster.get(node));
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    private static void restartInDse6Mode(IInvokableInstance node) throws Throwable
    {
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", "DSE_6_8");
        node.startup();
    }

    @Test
    public void operationsAndSchemaChangesAreRefusedInDse6Mode() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            // the schema is frozen: the property is needed to get a table at all
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (id int PRIMARY KEY, v text)"));
                cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.t2 (id int PRIMARY KEY)"),
                                               ConsistencyLevel.ALL);
            }
            for (int i = 0; i < 10; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (id, v) VALUES (?, ?)"),
                                               ConsistencyLevel.ALL, i, "v" + i);
            cluster.get(1).flush(KEYSPACE);

            // the freeze, through the client path and the internal one
            assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.t ADD w int"),
                                                                    ConsistencyLevel.ALL))
            .hasMessageContaining(SCHEMA_FROZEN);
            Throwable internal = catchThrowable(() -> cluster.schemaChange(withKeyspace("DROP TABLE %s.t2")));
            assertThat(internal).isNotNull();
            assertThat(messages(internal)).contains(SCHEMA_FROZEN);
            // DML and reads are not frozen
            Object[][] rows = cluster.coordinator(2).execute(withKeyspace("SELECT v FROM %s.t WHERE id = 7"),
                                                             ConsistencyLevel.ALL);
            assertThat(rows).hasNumberOfRows(1);
            assertThat(rows[0][0]).isEqualTo("v7");

            IInvokableInstance node = cluster.get(1);
            String hostId2 = cluster.get(2).callOnInstance(() -> StorageService.instance.getLocalHostId());
            assertRefused(node.nodetoolResult("decommission"), refused("decommission"));
            assertRefused(node.nodetoolResult("move", "0"), refused("move"));
            assertRefused(node.nodetoolResult("removenode", hostId2), refused("removenode"));
            assertRefused(node.nodetoolResult("removenode", UUID.randomUUID().toString()), refused("removenode"));
            // removenode force streams nothing: allowed (with nothing to force, no WARN)
            long forced = node.logs().mark();
            node.nodetoolResult("removenode", "force").asserts().success();
            assertThat(node.logs().grep(forced, "removenode force of .* during the DSE upgrade").getResult()).isEmpty();
            assertRefused(node.nodetoolResult("rebuild"), refused("rebuild"));
            // nodetool bootstrap resume is disabled in this build: the JMX operation behind it is called directly
            Throwable resume = catchThrowable(() -> node.runOnInstance(
                () -> StorageService.instance.resumeBootstrap()));
            assertThat(resume).isNotNull();
            assertThat(messages(resume)).contains(refused("bootstrap resume"));
            // the rewrites write what compaction writes in the mode: trie bb with a numeric generation
            node.flush(KEYSPACE);
            node.nodetoolResult("upgradesstables", "-a", KEYSPACE, "t").asserts().success();
            node.nodetoolResult("recompress_sstables", KEYSPACE, "t").asserts().success();
            assertThat(node.callOnInstance(() -> sstableVersions(KEYSPACE, "t"))).containsExactly("bb numeric");
            assertRefused(node.nodetoolResult("import", KEYSPACE, "t", "/nonexistent/dse6-import"), refused("import"));
            assertRefused(node.nodetoolResult("refresh", KEYSPACE, "t"), refused("refresh"));
            assertRefused(node.nodetoolResult("repair", KEYSPACE), refused("repair"));
            assertRefused(node.nodetoolResult("resetlocalschema"), refused("resetlocalschema"));
            // paxos_variant through its JMX operation (no nodetool command sets it)
            Throwable paxos = catchThrowable(() -> node.runOnInstance(
                () -> StorageProxy.instance.setPaxosVariant("v2")));
            assertThat(paxos).isNotNull();
            assertThat(messages(paxos)).contains(refused("changing paxos_variant to v2"));
            // and to the v1 variant without linearizable reads: the mode accepts exactly v1
            String nonLinearizableV1 = "v1_without_linearizable_reads_or_rejected_writes";
            Throwable nonLinearizable = catchThrowable(() -> node.runOnInstance(
                () -> StorageProxy.instance.setPaxosVariant(nonLinearizableV1)));
            assertThat(nonLinearizable).isNotNull();
            assertThat(messages(nonLinearizable)).contains("requires paxos_variant v1, found " + nonLinearizableV1);
            assertThat(node.callOnInstance(() -> StorageProxy.instance.getPaxosVariant())).isEqualTo("v1");
            // a stream session of sstableloader's operation (BULK_LOAD) opened by node 2 with node 1: node 1 refuses
            // it with a WARN, and node 2 sees the session failed
            InetSocketAddress address = node.broadcastAddress();
            String target = address.getAddress().getHostAddress() + ':' + address.getPort();
            long mark = node.logs().mark();
            String bulkLoad = cluster.get(2).callOnInstance(() -> bulkLoadFailure(target));
            assertThat(bulkLoad).contains("Stream failed");
            String refusedStream = "Refusing the stream #.* from .*: " + Pattern.quote(refused("bulk load"));
            assertThat(node.logs().grep(mark, refusedStream).getResult()).hasSize(1);
            assertThat(node.logs().grep(mark, "ERROR .*[Ss]tream").getResult()).isEmpty();

            // the cluster still works: every node is up, the data is still readable
            node.nodetoolResult("status").asserts().success();
            rows = cluster.coordinator(1).execute(withKeyspace("SELECT count(*) FROM %s.t"), ConsistencyLevel.ALL);
            assertThat(rows[0][0]).isEqualTo(10L);

            NodeToolResult status = node.nodetoolResult("compatstatus");
            status.asserts().success();
            String out = status.getStdout();
            assertThat(out).contains("Storage compatibility mode   : DSE_6_8");
            // the peer of this software is not a DSE peer
            assertThat(out).contains("DSE peers                    : 0\n");
            assertThat(out).contains("Requests refused (upgrade)   : 14\n");
            assertThat(out).containsPattern("  bulk load +1\n");
            assertThat(out).containsPattern("  changing paxos_variant to v2 +1\n");
            assertThat(out).containsPattern("  bootstrap resume +1\n");
            assertThat(out).containsPattern("  decommission +1\n");
            assertThat(out).containsPattern("  import +1\n");
            assertThat(out).containsPattern("  move +1\n");
            assertThat(out).containsPattern("  rebuild +1\n");
            assertThat(out).containsPattern("  refresh +1\n");
            assertThat(out).containsPattern("  removenode +2\n");
            assertThat(out).containsPattern("  repair +1\n");
            assertThat(out).containsPattern("  resetlocalschema +1\n");
            assertThat(out).containsPattern("  schema change +2\n");
        }
    }

    @Test
    public void noNodeCanBootstrapOrReplaceInDse6Mode() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(1, Dse6GuardsTest::fourNodeTopology))
        {
            // a new node that would stream (auto_bootstrap) and one that would just take tokens (a seed-like node with
            // auto_bootstrap: false): neither has completed a bootstrap, both are refused
            for (boolean autoBootstrap : new boolean[]{ true, false })
            {
                IInstanceConfig config = cluster.newInstanceConfig();
                config.set("auto_bootstrap", autoBootstrap).set("storage_compatibility_mode", "DSE_6_8");
                IInvokableInstance newNode = cluster.bootstrap(config);
                Throwable failure = catchThrowable(() -> newNode.startup(cluster));
                assertThat(failure).as("auto_bootstrap " + autoBootstrap).isNotNull();
                assertThat(messages(failure)).contains(refused("bootstrapping a new node"));
                shutdownIfRunning(newNode);
            }

            // a replacement of node 1 (its address, on a fresh directory) is refused too
            IInstanceConfig replacement = cluster.newInstanceConfig();
            replacement.set("auto_bootstrap", true).set("storage_compatibility_mode", "DSE_6_8");
            IInvokableInstance replacing = cluster.bootstrap(replacement);
            InetSocketAddress first = cluster.get(1).broadcastAddress();
            String replaced = first.getAddress().getHostAddress() + ':' + first.getPort();
            Throwable failure;
            try (WithProperties properties = new WithProperties().set(REPLACE_ADDRESS, replaced))
            {
                failure = catchThrowable(() -> replacing.startup(cluster));
            }
            assertThat(failure).isNotNull();
            assertThat(messages(failure)).contains(refused("replacing a node"));
            shutdownIfRunning(replacing);

            cluster.get(1).nodetoolResult("status").asserts().success();
        }
    }

    @Test
    public void aNodeWithoutTheModeCannotJoinWhileDseNodesAreInGossip() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(1, Dse6GuardsTest::fourNodeTopology))
        {
            // node 1 gossips a DSE node, as an upgraded node does while DSE nodes remain (DSE's own NET_VERSION)
            cluster.get(1).runOnInstance(() -> Gossiper.runInGossipStageBlocking(() -> {
                try
                {
                    Gossiper.instance.initializeNodeUnsafe(InetAddressAndPort.getByName(DSE_NODE), UUID.randomUUID(),
                                                           1536, 1);
                }
                catch (UnknownHostException e)
                {
                    throw new RuntimeException(e);
                }
            }));

            // node 1 (DSE_6 mode) lists the DSE node known only from its gossip state in compatstatus
            assertRefused(cluster.get(1).nodetoolResult("move", "0"), refused("move"));
            assertThat(cluster.get(1).nodetoolResult("compatstatus").getStdout())
            .containsPattern("DSE peers +: 1\n  " + DSE_NODE.replace(".", "\\.") + " +release ");

            // a new node without the mode, with and without auto_bootstrap: refused by the shadow round of its start
            for (boolean autoBootstrap : new boolean[]{ true, false })
            {
                IInstanceConfig config = cluster.newInstanceConfig();
                config.set("auto_bootstrap", autoBootstrap);
                IInvokableInstance newNode = cluster.bootstrap(config);
                Throwable failure = catchThrowable(() -> newNode.startup(cluster));
                assertThat(failure).as("auto_bootstrap " + autoBootstrap).isNotNull();
                assertThat(messages(failure)).contains("refuses bootstrapping a new node" + REASON);
                shutdownIfRunning(newNode);
            }

            // a replacement without the mode: refused by the shadow round of the replacement
            IInstanceConfig replacement = cluster.newInstanceConfig();
            replacement.set("auto_bootstrap", true);
            IInvokableInstance replacing = cluster.bootstrap(replacement);
            InetSocketAddress first = cluster.get(1).broadcastAddress();
            String replaced = first.getAddress().getHostAddress() + ':' + first.getPort();
            Throwable failure;
            try (WithProperties properties = new WithProperties().set(REPLACE_ADDRESS, replaced))
            {
                failure = catchThrowable(() -> replacing.startup(cluster));
            }
            assertThat(failure).isNotNull();
            assertThat(messages(failure)).contains("refuses replacing a node" + REASON);
            shutdownIfRunning(replacing);
        }
    }

    /**
     * Runs on node 2: a stream plan with the operation of sstableloader (BULK_LOAD) that asks {@code target} for the
     * whole ring of the test table; the operation travels in the init message whatever the direction of the data.
     *
     * @return the failure of the plan, or null when it succeeded
     */
    private static String bulkLoadFailure(String target)
    {
        InetAddressAndPort to;
        try
        {
            to = InetAddressAndPort.getByName(target);
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
        Token min = DatabaseDescriptor.getPartitioner().getMinimumToken();
        RangesAtEndpoint full = RangesAtEndpoint.toDummyList(Collections.singleton(new Range<>(min, min)));
        StreamResultFuture plan = new StreamPlan(StreamOperation.BULK_LOAD)
                                  .requestRanges(to, KEYSPACE, full,
                                                 RangesAtEndpoint.toDummyList(Collections.emptyList()), "t")
                                  .execute();
        if (!plan.awaitUninterruptibly(1, TimeUnit.MINUTES))
            return "timed out";
        return plan.isSuccess() ? null : String.valueOf(plan.cause());
    }

    @Test
    public void dseAccessControlsRefuseTheStart() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            // a DSE row-level grant, as DSE leaves it in system_auth (on one node: the default RF of system_auth)
            cluster.coordinator(1).execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) " +
                                           ROW_GRANT, ConsistencyLevel.ALL);
            String select = "SELECT role FROM system_auth.role_permissions WHERE role = 'analyst'";
            int holder = 0;
            for (int node = 1; node <= 2; node++)
                if (cluster.get(node).executeInternal(select).length > 0)
                    holder = node;
            assertThat(holder).isNotZero();
            final int replica = holder;
            final int other = 3 - replica;

            // only this node's replica is read: the other node's preflight report covers the grant
            cluster.get(other).runOnInstance(Dse6GuardsTest::startupCheck);
            Throwable local = catchThrowable(() -> cluster.get(replica).runOnInstance(Dse6GuardsTest::startupCheck));
            assertThat(local).isNotNull();
            assertThat(messages(local)).contains(ACCESS_CONTROLS_REFUSED + "[row-level grant role 'analyst' on " +
                                                 "rows/top_secret/data/ks1/table1: [SELECT]]");

            // the replica does not start again in the mode while the grant exists
            IInvokableInstance node = cluster.get(replica);
            node.shutdown().get();
            Throwable failure = catchThrowable(node::startup);
            assertThat(failure).isNotNull();
            assertThat(messages(failure)).contains(ACCESS_CONTROLS_REFUSED);
            shutdownIfRunning(node);

            // nothing of the refusal stays behind: started with the override, the grant removed while the node is up,
            // the node restarts without any property
            try (WithProperties properties = ignoreRestrictions())
            {
                node.startup();
            }
            cluster.coordinator(other).execute("DELETE FROM system_auth.role_permissions WHERE role = 'analyst'",
                                               ConsistencyLevel.ALL);
            node.shutdown().get();
            node.startup();
        }
    }

    @Test
    public void tablesRestrictedToRowsRefuseTheStart() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(1, builder -> {}))
        {
            // a table as DSE's RESTRICT ROWS ON <table> USING tenant leaves it; the schema is frozen in the mode, the
            // property lets the test create it
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.restricted (tenant text PRIMARY KEY, v int) " +
                                                  "WITH extensions = {'DSE_RLACA': 0x74656e616e74, 'other': 0x02}"));
            }
            IInvokableInstance node = cluster.get(1);
            String found = ACCESS_CONTROLS_REFUSED + "[table " + KEYSPACE + ".restricted restricted to rows]";
            Throwable local = catchThrowable(() -> node.runOnInstance(Dse6GuardsTest::startupCheck));
            assertThat(local).isNotNull();
            assertThat(messages(local)).contains(found);

            // the node does not start again in the mode while the table is restricted
            node.shutdown().get();
            Throwable failure = catchThrowable(node::startup);
            assertThat(failure).isNotNull();
            assertThat(messages(failure)).contains(found);
            shutdownIfRunning(node);

            // started with the override, which logs what it drops; the extension removed while the node is up, the node
            // restarts without any property
            try (WithProperties properties = ignoreRestrictions())
            {
                node.startup();
            }
            String dropped = "Dropping DSE access controls this software does not enforce .*restricted to rows";
            assertThat(node.logs().grep(dropped).getResult()).hasSize(1);
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.restricted WITH extensions = {'other': 0x02}"));
            }
            node.shutdown().get();
            node.startup();
        }
    }

    @Test
    public void aKeyspaceOfAnUnsupportedDseFeatureRefusesTheStart() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(1, builder -> {}))
        {
            IInvokableInstance node = cluster.get(1);
            // the start in DSE_6 mode found no trace, and compatstatus says so
            assertThat(node.logs().grep("INFO .*DSE 6 compatibility mode: no trace of DSE Search, Graph, Analytics, DSEFS, CFS or " +
                                        "Advanced Replication found").getResult()).hasSize(1);
            assertThat(node.nodetoolResult("compatstatus").getStdout()).contains("Non-core DSE traces          : none\n");

            // the keyspace of DSE Advanced Replication, empty, as DSE creates it; the schema is frozen in DSE_6 mode, the
            // property lets the test create it
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange("CREATE KEYSPACE dse_advrep WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            }
            String refusal = "storage_compatibility_mode DSE_6_8 refused: found traces of DSE features that this " +
                             "software does not support; only DSE core (the Cassandra workload) can be upgraded. DSE " +
                             "Advanced Replication: keyspace dse_advrep. Roll this node back to DSE, remove them " +
                             "there (stop Advanced Replication, migrate what its keyspace holds if it is needed and " +
                             "drop it, empty or not) and upgrade it again";
            Throwable check = catchThrowable(() -> node.runOnInstance(Dse6GuardsTest::nonCoreTracesCheck));
            assertThat(check).isNotNull();
            assertThat(messages(check)).contains(refusal);

            // the node does not start again in DSE_6 mode while the keyspace exists; the override of the entries of
            // nodes/peers does not cover it
            node.shutdown().get();
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS, true))
            {
                Throwable failure = catchThrowable(node::startup);
                assertThat(failure).isNotNull();
                assertThat(messages(failure)).contains(refusal);
            }
            shutdownIfRunning(node);
        }
    }

    @Test
    public void aSearchIndexAndASolrDataDirectoryRefuseTheStart() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(1, builder -> {}))
        {
            IInvokableInstance node = cluster.get(1);
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.searched (k int PRIMARY KEY, v text)"));
            }
            // the row of system_schema.indexes DSE writes for CREATE SEARCH INDEX ON the table (its class and target), and
            // the empty solr.data directory of a Search node, in the first data directory
            node.executeInternal("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) " +
                                 "VALUES (?, 'searched', 'searched_solr_query_index', 'CUSTOM', " +
                                 "{'class_name': 'com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex', 'target': 'solr_query'})", KEYSPACE);
            node.flush("system_schema");
            String solrData = node.callOnInstance(() -> {
                File directory = new File(DatabaseDescriptor.getAllDataFileLocations()[0], Dse6NonCoreTraces.SOLR_DATA);
                directory.createDirectoriesIfNotExists();
                return directory.toString();
            });

            // one refusal from the startup check, before the index is instantiated
            node.shutdown().get();
            Throwable failure = catchThrowable(node::startup);
            assertThat(failure).isNotNull();
            assertThat(messages(failure)).contains("storage_compatibility_mode DSE_6_8 refused: found traces of DSE " +
                                                   "features that this software does not support; only DSE core (the " +
                                                   "Cassandra workload) can be upgraded. DSE Search: " +
                                                   "index " + KEYSPACE + ".searched.searched_solr_query_index (com.datastax.bdp.search.solr." +
                                                   "Cql3SolrSecondaryIndex), directory " + solrData + ". Roll this node back to DSE, remove " +
                                                   "them there (drop the search indexes (DROP SEARCH INDEX ON <keyspace>.<table>); delete the " +
                                                   "solr.data directories once no search index is left) and upgrade it again");
            assertThat(messages(failure)).doesNotContain("the schema contains the DSE Search index");
            shutdownIfRunning(node);
        }
    }

    /** The startup check of the traces of the DSE features this software does not support, run inside an instance. */
    private static void nonCoreTracesCheck()
    {
        try
        {
            Dse6NonCoreTraces.verifyAtStartup();
        }
        catch (StartupException e)
        {
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    @Test
    public void noneModeIsUnchanged() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1).withSubnet(SUBNET).withDynamicPortAllocation(true).withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (id int PRIMARY KEY, v text)"));
            cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.t ADD w int"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) " +
                                           "VALUES ('analyst', 'rows/top_secret/data/ks1/table1', {'SELECT'})", ConsistencyLevel.ALL);
            cluster.get(1).nodetoolResult("upgradesstables", KEYSPACE, "t").asserts().success();
            cluster.get(1).nodetoolResult("refresh", KEYSPACE, "t").asserts().success();
            cluster.get(1).runOnInstance(Dse6GuardsTest::startupCheck);
            String out = cluster.get(1).nodetoolResult("compatstatus").getStdout();
            assertThat(out).contains("Storage compatibility mode   : HCD_1");
            assertThat(out).contains("Requests refused (upgrade)   : 0\n");
            assertThat(cluster.get(1).logs().grep("DSE 6 upgrade status").getResult()).isEmpty();
            assertThat(cluster.get(1).logs().grep("DSE access controls").getResult()).isEmpty();

            // the traces of the DSE features this software does not support are not looked for: a node with the keyspace of
            // DSE Advanced Replication and a solr.data directory restarts
            cluster.schemaChange("CREATE KEYSPACE dse_advrep WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.get(1).runOnInstance(() -> new File(DatabaseDescriptor.getAllDataFileLocations()[0], Dse6NonCoreTraces.SOLR_DATA).createDirectoriesIfNotExists());
            cluster.get(1).shutdown().get();
            cluster.get(1).startup();
            assertThat(cluster.get(1).nodetoolResult("compatstatus").getStdout())
            .contains("Non-core DSE traces          : not checked (storage_compatibility_mode HCD_1)\n");
            assertThat(cluster.get(1).logs().grep("trace of DSE Search").getResult()).isEmpty();
        }
    }

    private static WithProperties ignoreRestrictions()
    {
        CassandraRelevantProperties override =
            CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS;
        return new WithProperties().set(override, true);
    }

    /** A node whose start was refused is usually not running any more; one whose start got further is stopped. */
    private static void shutdownIfRunning(IInvokableInstance node) throws Exception
    {
        if (!node.isShutdown())
            node.shutdown().get();
    }

    private static void fourNodeTopology(Cluster.Builder builder)
    {
        builder.withTokenSupplier(evenlyDistributedTokens(4, 1))
               .withNodeIdTopology(singleDcNetworkTopology(4, "dc0", "rack0"));
    }

    /** The distinct "version generation-kind" pairs of the live sstables of a table. */
    private static Set<String> sstableVersions(String keyspace, String table)
    {
        Set<String> versions = new HashSet<>();
        for (SSTableReader sstable : Keyspace.open(keyspace).getColumnFamilyStore(table).getLiveSSTables())
            versions.add(sstable.descriptor.version.version + ' ' +
                         (sstable.descriptor.id instanceof SequenceBasedSSTableId ? "numeric" : "other"));
        return versions;
    }

    private static String refused(String what)
    {
        return "storage_compatibility_mode DSE_6_8 refuses " + what + REASON;
    }

    /** The access-control check, run inside an instance; a refusal surfaces as a RuntimeException. */
    private static void startupCheck()
    {
        try
        {
            DseAccessControlCheck.verifyAtStartup();
        }
        catch (StartupException e)
        {
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    static void assertRefused(NodeToolResult result, String message)
    {
        result.asserts().failure();
        String stderr = String.valueOf(result.getStderr());
        String error = result.getError() == null ? "" : messages(result.getError());
        assertThat(stderr + "\n" + error).as(String.join(" ", result.getCommandAndArgs())).contains(message);
    }

    /** The messages of a throwable and its causes, one per line. */
    private static String messages(Throwable t)
    {
        StringBuilder messages = new StringBuilder();
        for (Throwable cause = t; cause != null; cause = cause.getCause())
            messages.append(cause.getMessage()).append('\n');
        return messages.toString();
    }
}
