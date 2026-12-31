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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstance;
import org.apache.cassandra.distributed.api.IInstanceInitializer;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.DistributedTestSnitch;
import org.apache.cassandra.distributed.shared.AssertUtils;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.metrics.TableMetrics;

import static org.apache.cassandra.config.CassandraRelevantProperties.BOOTSTRAP_SKIP_SCHEMA_CHECK;
import static org.apache.cassandra.config.CassandraRelevantProperties.BROADCAST_INTERVAL_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_QUARANTINE_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIPER_SKIP_WAITING_TO_SETTLE;
import static org.apache.cassandra.config.CassandraRelevantProperties.RING_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

/**
 * Switches the SAI on-disk version of the nodes of a cluster from {@link Version#EC} to {@link Version#GA} and back,
 * one node at a time with a restart, as an operator would with {@code cassandra.sai.latest.version}. Between the
 * steps, nodes hold SSTables of both versions, which are queried, repaired between nodes on different versions and
 * streamed to a replacement node. Index query results are compared against unindexed copies of the tables.
 */
public class RollingVersionSwitchTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(RollingVersionSwitchTest.class);

    private static final int NODES = 3;
    private static final String EC = Version.EC.toString();
    private static final String GA = Version.GA.toString();
    private static final String SKINNY = "skinny";
    private static final String WIDE = "wide";
    private static final List<String> TABLES = ImmutableList.of(SKINNY, WIDE);
    private static final Map<String, String> COLUMNS = ImmutableMap.of(SKINNY, "k, a, b", WIDE, "k, c, s, a, b");
    private static final List<ConsistencyLevel> CONSISTENCY_LEVELS = ImmutableList.of(ONE, QUORUM, ALL);
    private static final int ANN_LIMIT = 3;

    // the reserved rows of each round match every query (see insertReserved)
    private static final List<String> SKINNY_QUERIES = ImmutableList.of("a > 2 AND a < 6",
                                                                        "a >= 5 AND b = 'b1'",
                                                                        "a = 3 OR b = 'b1'",
                                                                        "token(k) > 0 AND a < 4");
    private static final List<String> WIDE_QUERIES = ImmutableList.of("s = 1 AND a > 5",
                                                                      "s >= 1 AND b = 'b2'",
                                                                      "a = 3 AND b = 'b1'",
                                                                      "a > 2 AND a < 7 AND b = 'b1'",
                                                                      "a = 3 OR b = 'b1'",
                                                                      "s = 1 AND (a = 3 OR b = 'b1')");
    // read at ONE on a node that just switched, so that its peers can't fill in rows missing from its pages
    private static final Set<String> SWITCHED_NODE_QUERIES = ImmutableSet.of("s = 1 AND a > 5",
                                                                             "a = 3 AND b = 'b1'",
                                                                             "s = 1 AND (a = 3 OR b = 'b1')");

    // SAI version of each node, read when the node's instance is created, before it starts
    private static final Map<Integer, String> nodeVersions = new ConcurrentHashMap<>();

    private final long seed = System.nanoTime();
    private final Random random = new Random(seed);
    private final List<IInvokableInstance> nodes = new ArrayList<>();
    private final List<Integer> skinnyKeys = new ArrayList<>();
    private final Map<Integer, Set<Integer>> wideRows = new TreeMap<>();
    private Consumer<String> writer;
    private long timestamp = 1;
    private int nextKey;
    private int nextValue;
    private int nextCoordinator;
    private int nextConsistencyLevel;

    @Test
    public void testSwitchToGAAndBack() throws IOException
    {
        logger.info("Seed: {}", seed);
        for (int node = 1; node <= NODES + 1; node++)
            nodeVersions.put(node, EC);

        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(NODES);
        // nodes restarted after the replacement would otherwise ignore the replacement node for a minute, and the test
        // waits for the ring to be healthy instead of letting gossip settle
        try (WithProperties properties = new WithProperties().set(GOSSIPER_QUARANTINE_DELAY, 0)
                                                             .set(GOSSIPER_SKIP_WAITING_TO_SETTLE, 0);
             // one data directory, as a table with a vector index can't flush with several
             Cluster cluster = init(Cluster.build(NODES)
                                           .withDataDirCount(1)
                                           .withTokenSupplier(node -> tokens.token(node > NODES ? NODES : node))
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .set("dynamic_snitch", false)
                                                                       .set("sai_sstable_indexes_per_query_warn_threshold", -1)
                                                                       .set("read_request_timeout", "30s")
                                                                       .set("range_request_timeout", "30s"))
                                           .withInstanceInitializer(new VersionInitializer())
                                           .start()))
        {
            cluster.forEach(node -> nodes.add((IInvokableInstance) node));
            awaitHealthy(cluster);
            writer = this::writeThroughCoordinator;
            createTables(cluster);

            for (int i = 0; i < 3; i++)
                writeRound(true);
            assertIndexVersions(EC);
            assertQueries(null);

            switchVersion(cluster, cluster.get(1), GA);
            repairMissedWrites(cluster, cluster.get(3), cluster.get(1));
            switchVersion(cluster, cluster.get(2), GA);
            repairMissedWrites(cluster, cluster.get(2), cluster.get(3));
            switchVersion(cluster, cluster.get(3), GA);

            replaceNode(cluster, cluster.get(3));

            switchVersion(cluster, cluster.get(1), EC);
            switchVersion(cluster, cluster.get(2), EC);
            switchVersion(cluster, cluster.get(4), EC);

            for (IInvokableInstance node : nodes)
                TABLES.forEach(table -> node.forceCompact(KEYSPACE, table));
            assertIndexVersions(EC);
            assertQueries(null);
        }
    }

    private void createTables(Cluster cluster)
    {
        String compaction = " WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}";
        for (String table : new String[]{ SKINNY, twin(SKINNY) })
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY, a int, b text)" + compaction));
        // ANN reads go only to the replica the test snitch puts first
        for (String table : new String[]{ WIDE, twin(WIDE) })
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int, c int, s int static, a int, b text, " +
                                              "v vector<float, 2>, PRIMARY KEY (k, c))" + compaction + " AND speculative_retry = 'NEVER'"));

        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.skinny(a) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.skinny(b) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.wide(s) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.wide(a) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.wide(b) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.wide(v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
    }

    /**
     * Restarts the node on the given version, with writes in its commit log, then writes, flushes and compacts some
     * of its SSTables into the new version.
     */
    private void switchVersion(Cluster cluster, IInvokableInstance node, String version)
    {
        writeRound(false);
        Map<String, Map<List<String>, String>> before = new HashMap<>();
        for (String table : TABLES)
            before.put(table, indexVersions(node, table));

        ClusterUtils.stopUnchecked(node);
        nodeVersions.put(node.config().num(), version);
        node.startup();
        awaitHealthy(cluster);

        // the SSTable indexes of the old version are loaded as they are, and the commit log is flushed in the new one
        for (String table : TABLES)
        {
            Map<List<String>, String> after = indexVersions(node, table);
            assertThat(after).as(table).containsAllEntriesOf(before.get(table));
            after.keySet().removeAll(before.get(table).keySet());
            assertThat(after.values()).as(table).isNotEmpty().containsOnly(version);
        }
        assertQueries(node);

        writeRound(true);
        for (String table : TABLES)
        {
            Set<String> live = liveSSTables(node, table);
            List<String> inputs = compactOldest(node, table, 2);
            Set<String> outputs = liveSSTables(node, table);
            assertThat(outputs).as(table).doesNotContainAnyElementsOf(inputs);
            outputs.removeAll(live);
            assertThat(outputs).as(table).hasSize(1);

            Map<List<String>, String> after = indexVersions(node, table);
            assertThat(new HashSet<>(after.values())).as(table).containsExactlyInAnyOrder(EC, GA);
            after.keySet().removeIf(index -> !outputs.contains(index.get(1)));
            assertThat(after.values()).as(table).isNotEmpty().containsOnly(version);
        }
        assertQueries(node);
    }

    /**
     * Writes partitions of one token range to the sender only, then repairs them from the receiver. The new SSTables
     * of the sender hold only these partitions, so they stream as entire SSTables with their indexes, keeping the
     * sender's version. Parts of older SSTables can stream too, and are indexed in the receiver's version.
     */
    private void repairMissedWrites(Cluster cluster, IInvokableInstance receiver, IInvokableInstance sender)
    {
        List<Long> ring = nodes.stream()
                               .map(node -> Long.parseLong(node.config().getString("initial_token")))
                               .sorted()
                               .collect(Collectors.toList());
        long left = ring.get(0);
        long right = ring.get(1);

        Map<String, List<Long>> tokens = new HashMap<>();
        writer = sender::executeInternal;
        insertReserved(left, right, tokens);
        for (int i = 0; i < 20; i++)
            insertSkinny(nextKeyInRange(left, right, tokens.computeIfAbsent(SKINNY, table -> new ArrayList<>())));
        for (int i = 0; i < 3; i++)
            insertWide(nextKeyInRange(left, right, tokens.computeIfAbsent(WIDE, table -> new ArrayList<>())));
        writer = this::writeThroughCoordinator;
        sender.flush(KEYSPACE);

        Map<String, Set<String>> before = new HashMap<>();
        for (String table : TABLES)
            before.put(table, sstables(indexVersions(receiver, table)));
        receiver.nodetoolResult("repair", "--full", KEYSPACE).asserts().success();

        String senderVersion = nodeVersions.get(sender.config().num());
        for (String table : TABLES)
        {
            String first = String.valueOf(Collections.min(tokens.get(table)));
            String last = String.valueOf(Collections.max(tokens.get(table)));
            List<Object[]> received = Arrays.stream(sstableIndexes(receiver, table))
                                            .filter(index -> !before.get(table).contains(index[1]))
                                            .filter(index -> index[3].equals(first) && index[4].equals(last))
                                            .collect(Collectors.toList());
            List<List<Object>> sent = Arrays.stream(sstableIndexes(sender, table))
                                            .filter(index -> index[3].equals(first) && index[4].equals(last))
                                            .map(index -> Arrays.asList(index[0], index[2]))
                                            .collect(Collectors.toList());
            assertThat(sent).as(table).isNotEmpty().allSatisfy(index -> assertThat(index.get(1)).as(table).isEqualTo(senderVersion));
            assertThat(received.stream().map(index -> Arrays.asList(index[0], index[2])))
            .as("%s indexes received by node %d from node %d", table, receiver.config().num(), sender.config().num())
            .containsExactlyInAnyOrderElementsOf(sent);

            assertLocalRows(receiver, sender, table, "token(k) > " + left + " AND token(k) <= " + right + " AND a >= 0");
        }
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
        assertQueries(null);
    }

    private void replaceNode(Cluster cluster, IInvokableInstance replaced)
    {
        writeRound(true);
        ClusterUtils.stopUnchecked(replaced);
        nodes.remove(replaced);
        nodeVersions.put(cluster.size() + 1, nodeVersions.get(replaced.config().num()));

        IInvokableInstance replacement = ClusterUtils.replaceHostAndStart(cluster, replaced, properties -> {
            properties.set(BOOTSTRAP_SKIP_SCHEMA_CHECK, true);
            properties.set(BROADCAST_INTERVAL_MS, TimeUnit.SECONDS.toMillis(5));
            properties.set(RING_DELAY, TimeUnit.SECONDS.toMillis(5));
        });
        for (IInvokableInstance node : nodes)
        {
            ClusterUtils.awaitRingJoin(node, replacement);
            ClusterUtils.awaitRingJoin(replacement, node);
        }
        nodes.add(replacement);
        awaitHealthy(cluster);

        // a GA node gets EC indexes only with entire SSTables
        for (String table : TABLES)
        {
            Map<String, Set<String>> versionsBySSTable = new HashMap<>();
            indexVersions(replacement, table).forEach((index, version) -> versionsBySSTable.computeIfAbsent(index.get(1), sstable -> new HashSet<>()).add(version));
            assertThat(versionsBySSTable.values()).as(table).allSatisfy(versions -> assertThat(versions).hasSize(1));
            assertThat(versionsBySSTable.values().stream().flatMap(Set::stream)).as(table).contains(EC, GA);

            // before any distributed read, which could repair the replacement's missing rows
            assertLocalRows(replacement, nodes.get(0), table, "a >= 0");
        }
        assertQueries(null);
    }

    private void awaitHealthy(Cluster cluster)
    {
        nodes.forEach(ClusterUtils::awaitRingHealthy);
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
    }

    /**
     * Inserts new rows, then updates and deletes some existing ones, on both the indexed tables and their copies.
     */
    private void writeRound(boolean flush)
    {
        insertReserved(Long.MIN_VALUE, Long.MAX_VALUE, new HashMap<>());
        for (int i = 0; i < 20; i++)
            insertSkinny(nextKey++);
        for (int i = 0; i < 4; i++)
        {
            int k = randomElement(skinnyKeys);
            write(SKINNY, "UPDATE %s USING TIMESTAMP " + timestamp++ + " SET a = " + random.nextInt(10) + ", b = '" + randomText() + "' WHERE k = " + k);
        }
        for (int i = 0; i < 2; i++)
        {
            Integer k = randomElement(skinnyKeys);
            skinnyKeys.remove(k);
            write(SKINNY, "DELETE FROM %s USING TIMESTAMP " + timestamp++ + " WHERE k = " + k);
        }

        for (int i = 0; i < 4; i++)
            insertWide(nextKey++);
        List<Integer> partitions = new ArrayList<>(wideRows.keySet());
        for (int i = 0; i < 8; i++)
        {
            int k = randomElement(partitions);
            int c = randomElement(new ArrayList<>(wideRows.get(k)));
            write(WIDE, "UPDATE %s USING TIMESTAMP " + timestamp++ + " SET a = " + random.nextInt(10) + ", b = '" + randomText() +
                        "', v = " + randomVector() + " WHERE k = " + k + " AND c = " + c);
        }
        for (int i = 0; i < 2; i++)
            write(WIDE, "UPDATE %s USING TIMESTAMP " + timestamp++ + " SET s = " + random.nextInt(3) + " WHERE k = " + randomElement(partitions));
        for (int i = 0; i < 3; i++)
        {
            int k = randomElement(partitions);
            Set<Integer> rows = wideRows.get(k);
            if (rows.size() > 1)
            {
                Integer c = randomElement(new ArrayList<>(rows));
                rows.remove(c);
                write(WIDE, "DELETE FROM %s USING TIMESTAMP " + timestamp++ + " WHERE k = " + k + " AND c = " + c);
            }
        }
        Integer deleted = randomElement(partitions);
        wideRows.remove(deleted);
        write(WIDE, "DELETE FROM %s USING TIMESTAMP " + timestamp++ + " WHERE k = " + deleted);

        if (flush)
            nodes.forEach(node -> node.flush(KEYSPACE));
    }

    /**
     * Inserts rows that are never updated or deleted, with matches for every fixed query, in the given token range.
     */
    private void insertReserved(long left, long right, Map<String, List<Long>> tokens)
    {
        List<Long> skinnyTokens = tokens.computeIfAbsent(SKINNY, table -> new ArrayList<>());
        int k = nextKeyInRange(Math.max(left, 0), right, skinnyTokens);
        write(SKINNY, "INSERT INTO %s (k, a, b) VALUES (" + k + ", 3, 'b1') USING TIMESTAMP " + timestamp++);
        k = nextKeyInRange(left, right, skinnyTokens);
        write(SKINNY, "INSERT INTO %s (k, a, b) VALUES (" + k + ", 5, 'b1') USING TIMESTAMP " + timestamp++);

        k = nextKeyInRange(left, right, tokens.computeIfAbsent(WIDE, table -> new ArrayList<>()));
        write(WIDE, "INSERT INTO %s (k, s) VALUES (" + k + ", 1) USING TIMESTAMP " + timestamp++);
        for (int c = 0; c < 4; c++)
            write(WIDE, "INSERT INTO %s (k, c, a, b, v) VALUES (" + k + ", " + c + ", " + (c % 2 == 0 ? "3, 'b1', " : "6, 'b2', ") +
                        randomVector() + ") USING TIMESTAMP " + timestamp++);
    }

    /**
     * Inserts a row whose values of a and b cycle with each insert, through 10 and 4 values.
     */
    private void insertSkinny(int k)
    {
        skinnyKeys.add(k);
        int value = nextValue++;
        write(SKINNY, "INSERT INTO %s (k, a, b) VALUES (" + k + ", " + value % 10 + ", 'b" + value % 4 + "') USING TIMESTAMP " + timestamp++);
    }

    /**
     * Inserts a partition with the static value {@code k % 3} and 8 rows with values cycling as in {@link #insertSkinny}.
     */
    private void insertWide(int k)
    {
        Set<Integer> rows = new TreeSet<>();
        wideRows.put(k, rows);
        write(WIDE, "INSERT INTO %s (k, s) VALUES (" + k + ", " + k % 3 + ") USING TIMESTAMP " + timestamp++);
        for (int c = 0; c < 8; c++)
        {
            rows.add(c);
            int value = nextValue++;
            write(WIDE, "INSERT INTO %s (k, c, a, b, v) VALUES (" + k + ", " + c + ", " + value % 10 + ", 'b" + value % 4 + "', " +
                        randomVector() + ") USING TIMESTAMP " + timestamp++);
        }
    }

    private void write(String table, String statement)
    {
        writer.accept(String.format(statement, KEYSPACE + '.' + table));
        writer.accept(String.format(statement, KEYSPACE + '.' + twin(table)));
    }

    private void writeThroughCoordinator(String statement)
    {
        nodes.get(nextCoordinator++ % nodes.size()).coordinator().execute(statement, ALL);
    }

    private int nextKeyInRange(long left, long right, List<Long> tokens)
    {
        while (true)
        {
            int k = nextKey++;
            long token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getLongValue();
            if (token > left && token <= right)
            {
                tokens.add(token);
                return k;
            }
        }
    }

    /**
     * @param switched the node that just switched its version, or null
     */
    private void assertQueries(IInvokableInstance switched)
    {
        for (String restrictions : SKINNY_QUERIES)
            assertQuery(SKINNY, restrictions, switched);
        for (String restrictions : WIDE_QUERIES)
            assertQuery(WIDE, restrictions, switched);
        List<Integer> wideKeys = wideRows.keySet().stream().filter(k -> wideRows.get(k).size() >= 3).collect(Collectors.toList());
        int wideKey = randomElement(wideKeys);
        assertQuery(WIDE, "k = " + wideKey + " AND a >= 0", switched);
        assertAnnQueries(wideKey);
    }

    /**
     * Compares the rows of an index query, paged on each coordinator and unpaged on each node's SSTables, against
     * the unindexed copy of the table. Every node is a replica of every row.
     */
    private void assertQuery(String table, String restrictions, IInvokableInstance switched)
    {
        String query = "SELECT " + COLUMNS.get(table) + " FROM %s WHERE " + restrictions;
        String indexedQuery = String.format(query, KEYSPACE + '.' + table);
        Object[][] expected = nodes.get(0).coordinator().execute(String.format(query + " ALLOW FILTERING", KEYSPACE + '.' + twin(table)), ALL);
        assertThat(expected.length).as(indexedQuery).isGreaterThanOrEqualTo(3);
        int pageSize = expected.length / 3;

        // each node coordinates at another consistency level, changing with every query
        int firstConsistencyLevel = nextConsistencyLevel++;
        if (switched != null && SWITCHED_NODE_QUERIES.contains(restrictions))
            firstConsistencyLevel = CONSISTENCY_LEVELS.size() - nodes.indexOf(switched);
        for (int i = 0; i < nodes.size(); i++)
        {
            IInvokableInstance node = nodes.get(i);
            int num = node.config().num();
            ConsistencyLevel cl = CONSISTENCY_LEVELS.get((firstConsistencyLevel + i) % CONSISTENCY_LEVELS.size());
            assertRows(() -> node.coordinator().executeWithPaging(indexedQuery, cl, pageSize), expected,
                       "%s on node %d at %s with page size %d", indexedQuery, num, cl, pageSize);
            for (int level : new int[]{ 0, 1 })
            {
                String atLevel = indexedQuery + " WITH optimizer_options = {'query_optimization_level': '" + level + "'}";
                assertRows(() -> Arrays.asList(node.executeInternal(atLevel)).iterator(), expected, "%s on node %d at query optimization level %d", indexedQuery, num, level);
            }
        }
    }

    /**
     * Compares the rows of an index query on the SSTables of a node against the unindexed copy on another node.
     */
    private static void assertLocalRows(IInvokableInstance node, IInvokableInstance other, String table, String restrictions)
    {
        String query = "SELECT " + COLUMNS.get(table) + " FROM %s WHERE " + restrictions;
        String indexedQuery = String.format(query, KEYSPACE + '.' + table);
        Object[][] expected = other.executeInternal(String.format(query + " ALLOW FILTERING", KEYSPACE + '.' + twin(table)));
        assertRows(() -> Arrays.asList(node.executeInternal(indexedQuery)).iterator(), expected, "%s on node %d against node %d", indexedQuery, node.config().num(), other.config().num());
    }

    private static void assertRows(Supplier<Iterator<Object[]>> actual, Object[][] expected, String message, Object... args)
    {
        try
        {
            AssertUtils.assertRows(actual.get(), expected);
        }
        catch (AssertionError | RuntimeException e)
        {
            throw new AssertionError(String.format(message, args) + ": " + e.getMessage(), e);
        }
    }

    /**
     * Checks ANN queries over the table and restricted to a partition on each coordinator, read from another node,
     * on the other SAI version if there is one.
     */
    private void assertAnnQueries(int k)
    {
        float[] target = { random.nextFloat() * 10, random.nextFloat() * 10 };
        Map<List<Object>, Double> distances = new HashMap<>();
        for (Object[] row : nodes.get(0).coordinator().execute(withKeyspace("SELECT k, c, v FROM %s." + twin(WIDE)), ALL))
            distances.put(Arrays.asList(row[0], row[1]), distance(target, (List<?>) row[2]));
        Map<List<Object>, Double> partitionDistances = new HashMap<>(distances);
        partitionDistances.keySet().removeIf(row -> !row.get(0).equals(k));

        for (IInvokableInstance coordinator : nodes)
        {
            String version = nodeVersions.get(coordinator.config().num());
            IInvokableInstance replica = nodes.stream()
                                              .filter(node -> node != coordinator)
                                              .min(Comparator.comparing(node -> nodeVersions.get(node.config().num()).equals(version)))
                                              .get();
            preferReplica(coordinator, replica);
            try
            {
                assertAnnQuery(coordinator, replica, "", distances, target);
                assertAnnQuery(coordinator, replica, " WHERE k = " + k, partitionDistances, target);
            }
            finally
            {
                preferReplica(coordinator, null);
            }
        }
    }

    /**
     * Checks that the rows of an ANN query are the closest ones, in order, and that only the replica read them.
     */
    private void assertAnnQuery(IInvokableInstance coordinator, IInvokableInstance replica, String restriction, Map<List<Object>, Double> distances, float[] target)
    {
        String query = withKeyspace("SELECT k, c FROM %s." + WIDE + restriction + " ORDER BY v ANN OF [" + target[0] + ", " + target[1] + "] LIMIT " + ANN_LIMIT);
        String message = query + " on node " + coordinator.config().num() + " from node " + replica.config().num();
        Map<IInvokableInstance, Long> reads = new HashMap<>();
        nodes.forEach(node -> reads.put(node, localReads(node)));
        List<Double> sorted = distances.values().stream().sorted().collect(Collectors.toList());
        int count = Math.min(ANN_LIMIT, sorted.size());
        double limitDistance = sorted.get(count - 1);

        List<List<Object>> rows = Arrays.stream(coordinator.coordinator().execute(query, ONE))
                                        .map(Arrays::asList)
                                        .collect(Collectors.toList());
        assertThat(rows).as(message).hasSize(count).doesNotHaveDuplicates();
        double previous = 0;
        for (List<Object> row : rows)
        {
            Double distance = distances.get(row);
            assertThat(distance).as(message).isNotNull().isLessThanOrEqualTo(limitDistance + 1e-4).isGreaterThanOrEqualTo(previous - 1e-4);
            previous = distance;
        }

        for (IInvokableInstance node : nodes)
        {
            if (node == replica)
                assertThat(localReads(node)).as("%s: reads on node %d", message, node.config().num()).isGreaterThan(reads.get(node));
            else
                assertThat(localReads(node)).as("%s: reads on node %d", message, node.config().num()).isEqualTo(reads.get(node));
        }
    }

    private static double distance(float[] target, List<?> vector)
    {
        double sum = 0;
        for (int i = 0; i < target.length; i++)
        {
            double d = target[i] - ((Number) vector.get(i)).doubleValue();
            sum += d * d;
        }
        return sum;
    }

    /**
     * Makes the coordinator's test snitch sort the given replica first, or the coordinator itself if null.
     */
    private static void preferReplica(IInvokableInstance coordinator, IInvokableInstance replica)
    {
        InetSocketAddress address = replica == null ? null : replica.broadcastAddress();
        coordinator.acceptsOnInstance((IIsolatedExecutor.SerializableConsumer<InetSocketAddress>) preferred -> {
            DistributedTestSnitch.sortByProximityAddressOverride = preferred == null ? null : DistributedTestSnitch.toCassandraInetAddressAndPort(preferred);
        }).accept(address);
    }

    /**
     * @return the number of local reads of the wide table on the node
     */
    private static long localReads(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            TableMetrics metrics = Keyspace.open(KEYSPACE).getColumnFamilyStore(WIDE).metric;
            return metrics.readLatency.tableOrKeyspaceMetric().latency.getCount() + metrics.rangeLatency.tableOrKeyspaceMetric().latency.getCount();
        });
    }

    private void assertIndexVersions(String version)
    {
        for (IInvokableInstance node : nodes)
            for (String table : TABLES)
                assertThat(indexVersions(node, table).values()).as("%s on node %d", table, node.config().num()).isNotEmpty().containsOnly(version);
    }

    /**
     * @return the index name, SSTable name, version, first token and last token of each SSTable index of the table
     */
    private static Object[][] sstableIndexes(IInvokableInstance node, String table)
    {
        return Arrays.stream(node.executeInternal("SELECT index_name, sstable_name, format_version, start_token, end_token, table_name " +
                                                  "FROM system_views.sai_sstable_indexes WHERE keyspace_name = ?", KEYSPACE))
                     .filter(row -> table.equals(row[5]))
                     .toArray(Object[][]::new);
    }

    /**
     * @return the version of each SSTable index of the table on the node, by index and SSTable name
     */
    private static Map<List<String>, String> indexVersions(IInvokableInstance node, String table)
    {
        Map<List<String>, String> versions = new HashMap<>();
        for (Object[] row : sstableIndexes(node, table))
            versions.put(Arrays.asList((String) row[0], (String) row[1]), (String) row[2]);
        return versions;
    }

    private static Set<String> sstables(Map<List<String>, String> indexVersions)
    {
        return indexVersions.keySet().stream().map(index -> index.get(1)).collect(Collectors.toSet());
    }

    /**
     * @return the names of the live SSTables of the table on the node
     */
    private static Set<String> liveSSTables(IInvokableInstance node, String table)
    {
        return node.callOnInstance(() -> Keyspace.open(KEYSPACE)
                                                 .getColumnFamilyStore(table)
                                                 .getLiveSSTables()
                                                 .stream()
                                                 .map(SSTableReader::getFilename)
                                                 .collect(Collectors.toCollection(HashSet::new)));
    }

    /**
     * Compacts the oldest SSTables of the table into one.
     *
     * @return the names of the compacted SSTables
     */
    private static List<String> compactOldest(IInvokableInstance node, String table, int count)
    {
        return node.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
            List<String> files = cfs.getLiveSSTables()
                                    .stream()
                                    .sorted(Comparator.comparing(sstable -> sstable.descriptor.id, SSTableIdFactory.COMPARATOR))
                                    .limit(count)
                                    .map(SSTableReader::getFilename)
                                    .collect(Collectors.toList());
            CompactionManager.instance.forceUserDefinedCompaction(String.join(",", files));
            return files;
        });
    }

    private static String twin(String table)
    {
        return table + "_unindexed";
    }

    private <T> T randomElement(List<T> elements)
    {
        return elements.get(random.nextInt(elements.size()));
    }

    private String randomText()
    {
        return "b" + random.nextInt(4);
    }

    private String randomVector()
    {
        return "[" + random.nextFloat() * 10 + ", " + random.nextFloat() * 10 + ']';
    }

    /**
     * Loads the SAI version of each instance with {@code cassandra.sai.latest.version} set to the node's version, as
     * if the node had been started with it.
     */
    public static class VersionInitializer implements IInstanceInitializer
    {
        @Override
        public void initialise(ClassLoader classLoader, ThreadGroup threadGroup, int node, int generation)
        {
            // nothing to install: the version is set before each startup
        }

        @Override
        public void beforeStartup(IInstance instance)
        {
            String version = nodeVersions.get(instance.config().num());
            try (WithProperties properties = new WithProperties().set(SAI_CURRENT_VERSION, version))
            {
                ((IInvokableInstance) instance).runOnInstance(() -> assertEquals(version, Version.current(KEYSPACE).toString()));
            }
        }
    }
}
