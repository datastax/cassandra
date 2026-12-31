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

package org.apache.cassandra.tools.dsepreflight;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.LegacyTimeUUIDType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.Dse51ColumnTypes;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.JAVA_IO_TMPDIR;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/**
 * The preflight inspection of a DSE 5.1.51 node, run through its command line on node 1 of the three-node cluster of
 * the fixtures ({@link Dse51NodeFixture}). The node as it ran is ready once Thrift is off; each problem added to a copy
 * makes the tool name it. The rows a test adds are written as big {@code me} sstables by this JVM, a client in the
 * DSE 5.1 compatibility mode.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse51PreflightTest
{
    private static final String SCRATCH_PREFIX = "dsepreflight-";
    private static final String SCHEMA = "system_schema";
    private static final List<String> KEYSPACES_KEY = List.of("keyspace_name");
    private static final Map<String, String> SIMPLE_1 = Map.of("class", "org.apache.cassandra.locator.SimpleStrategy",
                                                               "replication_factor", "1");

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void initialise()
    {
        // the sstables the tests add next to DSE's are written at big me, as a client in the DSE 5.1 mode writes them
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_5_1"))
        {
            DatabaseDescriptor.clientInitialization();
        }
        assertThat(BigFormat.getInstance().getLatestVersion().version)
        .isEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
    }

    /** Node 1 as it ran, with the changes of its schema the upgrade requires made ({@link #schemaChangesMade}). */
    private Dse51NodeFixture node() throws IOException
    {
        return schemaChangesMade(Dse51NodeFixture.create(temporaryFolder.newFolder().toPath()));
    }

    private Dse51NodeFixture node(boolean running, Path systemTables) throws IOException
    {
        return schemaChangesMade(Dse51NodeFixture.create(temporaryFolder.newFolder().toPath(), running,
                                                         systemTables));
    }

    /** Thrift off, with the schema of system_schema and system_auth as DSE 5.1.51 left them. */
    private Dse51NodeFixture schemaAsCaptured() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath());
        node.replace(NodeLayout.CASSANDRA_YAML, "start_rpc: true", "start_rpc: false");
        return node;
    }

    /**
     * Node 1 once the changes its schema needs are made on DSE 5.1, written over what DSE wrote: the compact tables and
     * the SASI index dropped, the restriction of rlac to rows removed, the row of system_schema.tables a failed
     * UNRESTRICT ROWS on the view rlac_by_v left removed, and the two views dropped.
     */
    private static Dse51NodeFixture schemaChangesMade(Dse51NodeFixture node) throws IOException
    {
        dropTable(node, "compact_dense");
        dropTable(node, "compact_static");
        node.deleteRows(SCHEMA, "indexes", KEYSPACES_KEY, List.of("table_name", "index_name"),
                        row("test_ks", "sasi_t", "sasi_t_v"));
        node.writeRows(SCHEMA, "tables", KEYSPACES_KEY, List.of("table_name"),
                       row("test_ks", "rlac").with("extensions", Map.of()));
        node.deleteRows(SCHEMA, "tables", KEYSPACES_KEY, List.of("table_name"), row("test_ks", "rlac_by_v"));
        node.deleteRows(SCHEMA, "views", KEYSPACES_KEY, List.of("view_name"),
                        row("test_ks", "rlac_by_v"), row("test_ks", "wide_by_v"));
        return node;
    }

    /** The table {@code test_ks.<table>} dropped: its row of system_schema.tables and those of its columns deleted. */
    private static void dropTable(Dse51NodeFixture node, String table) throws IOException
    {
        List<String> columnsKey = List.of("table_name", "column_name");
        DseTableReader.TableRows columns = DseTableReader.readBig(List.of(new File(node.data)), SCHEMA, "columns",
                                                                  KEYSPACES_KEY, columnsKey);
        List<DseNodeFixture.SchemaRow> rows = new ArrayList<>();
        for (UntypedResultSet.Row r : columns.rows)
            if (r.getString("keyspace_name").equals("test_ks") && r.getString("table_name").equals(table))
                rows.add(row("test_ks", table, r.getString("column_name")));
        assertThat(rows).as("columns of test_ks.%s", table).isNotEmpty();
        node.deleteRows(SCHEMA, "columns", KEYSPACES_KEY, columnsKey, rows.toArray(new DseNodeFixture.SchemaRow[0]));
        node.deleteRows(SCHEMA, "tables", KEYSPACES_KEY, List.of("table_name"), row("test_ks", table));
    }

    /** A table {@code test_ks.<table> (id int PRIMARY KEY)} with {@code compaction}, as DSE 5.1 writes its rows. */
    private static void writeTable(Dse51NodeFixture node, String table, Map<String, String> compaction)
    throws IOException
    {
        node.writeRows(SCHEMA, "tables", KEYSPACES_KEY, List.of("table_name"),
                       row("test_ks", table).with("id", UUID.nameUUIDFromBytes(table.getBytes(StandardCharsets.UTF_8)))
                                            .with("flags", Set.of("compound"))
                                            .with("compaction", compaction));
        node.writeRows(SCHEMA, "columns", KEYSPACES_KEY, List.of("table_name", "column_name"),
                       row("test_ks", table, "id").with("clustering_order", "none")
                                                  .with("column_name_bytes", ByteBufferUtil.bytes("id"))
                                                  .with("kind", "partition_key")
                                                  .with("position", 0)
                                                  .with("type", "int"));
    }

    /** A regular column {@code test_ks.<table>.<column>} of {@code type}, as DSE 5.1 writes its row. */
    private static void writeColumn(Dse51NodeFixture node, String table, String column, String type)
    throws IOException
    {
        node.writeRows(SCHEMA, "columns", KEYSPACES_KEY, List.of("table_name", "column_name"),
                       row("test_ks", table, column).with("clustering_order", "none")
                                                    .with("column_name_bytes", ByteBufferUtil.bytes(column))
                                                    .with("kind", "regular")
                                                    .with("position", -1)
                                                    .with("type", type));
    }

    private static DseNodeFixture.SchemaRow customIndex(String name, String className)
    {
        return row("test_ks", "sasi_t", name).with("kind", "CUSTOM")
                                             .with("options", Map.of("class_name", className, "target", "v"));
    }

    private static void writeKeyspace(Dse51NodeFixture node, String keyspace, Map<String, String> replication)
    throws IOException
    {
        node.writeRows(SCHEMA, "keyspaces", KEYSPACES_KEY, List.of(),
                       row(keyspace).with("durable_writes", true).with("replication", replication));
    }

    /** The rows of system_schema.tables outside system and system_schema, as the schema summary counts tables. */
    private static int userTableRows(Dse51NodeFixture node) throws IOException
    {
        int count = 0;
        for (UntypedResultSet.Row r : DseTableReader.readBig(List.of(new File(node.data)), SCHEMA, "tables",
                                                             KEYSPACES_KEY, List.of("table_name")).rows)
            if (!List.of("system", SCHEMA).contains(r.getString("keyspace_name")))
                count++;
        return count;
    }

    private static Object schemaSummary(DsePreflightTest.Run run, String key)
    {
        return ((Map<?, ?>) run.report.inputs.get("schema")).get(key);
    }

    /** The node as it ran, with Thrift turned off in its cassandra.yaml. */
    private Dse51NodeFixture thriftOff() throws IOException
    {
        Dse51NodeFixture node = node();
        node.replace(NodeLayout.CASSANDRA_YAML, "start_rpc: true", "start_rpc: false");
        return node;
    }

    /** {@link #thriftOff} with client encryption enabled. */
    private Dse51NodeFixture clientEncryption() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.replace(NodeLayout.CASSANDRA_YAML, "client_encryption_options:\n    enabled: false",
                     "client_encryption_options:\n    enabled: true");
        return node;
    }

    /** The scratch directories of the big sstable reads in the temporary directory. */
    static Set<String> scratchDirectories() throws IOException
    {
        try (Stream<Path> entries = Files.list(Path.of(JAVA_IO_TMPDIR.getString())))
        {
            return entries.map(p -> p.getFileName().toString())
                          .filter(n -> n.startsWith(SCRATCH_PREFIX))
                          .collect(Collectors.toSet());
        }
    }

    private DsePreflightTest.Run run(Dse51NodeFixture node, String... extra) throws IOException
    {
        Path json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        return DsePreflightTest.run(json, node.args(extra));
    }

    private static DsePreflightTest.Run assertBlocked(DsePreflightTest.Run run, String code)
    {
        assertThat(run.exitCode).as("exit code; output:\n%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.result).isEqualTo(NodeReport.BLOCKED);
        assertThat(run.codes(Finding.Severity.BLOCKING)).as("blocking findings; output:\n%s", run.out).contains(code);
        assertThat(run.out).contains("Result: BLOCKED").contains('[' + code + ']');
        return run;
    }

    private static DsePreflightTest.Run assertReady(DsePreflightTest.Run run)
    {
        assertThat(run.exitCode).as("exit code; output:\n%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.report.result).isEqualTo(NodeReport.READY);
        assertThat(run.codes(Finding.Severity.BLOCKING)).isEmpty();
        return run;
    }

    @Test
    public void theNodeAsItRanIsReadyOnceThriftIsOffAndItsFilesAreUnchanged() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Map<String, String> before = node.fingerprint();
        Set<String> scratchBefore = scratchDirectories();
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(node.fingerprint()).isEqualTo(before);
        // the scratch copies of the big sstables read are gone
        assertThat(scratchDirectories()).isEqualTo(scratchBefore);

        assertThat(run.out).startsWith("DSE 5.1 preflight inspection for the upgrade to HCD 2.0")
                           .contains("DSE release: DSE 5.1.51 (release 3.11.3.5151, installation 5.1.51)")
                           .contains("Peers in system.peers: 2")
                           .contains("storage_compatibility_mode to set: DSE_5_1");
        NodeReport report = run.report;
        assertThat(report.source).isEqualTo("DSE 5.1");
        assertThat(report.storageCompatibilityMode).isEqualTo("DSE_5_1");
        assertThat(report.node.hostId).isEqualTo(Dse51Fixtures.HOST_IDS.get(0).toString());
        assertThat(report.node.broadcastAddress).isEqualTo("127.0.51.11");
        assertThat(report.node.listenAddress).isEqualTo("127.0.51.1");
        assertThat(report.node.clusterName).isEqualTo("Test Cluster");
        assertThat(report.node.dataCenter).isEqualTo("Cassandra");
        assertThat(report.node.rack).isEqualTo("rack1");
        assertThat(report.node.releaseVersion).isEqualTo(Dse51Fixtures.RELEASE_VERSION);
        assertThat(report.node.dseVersion).isEqualTo(Dse51Fixtures.DSE_VERSION);
        assertThat(report.peers).extracting(p -> p.address).containsExactlyInAnyOrder("127.0.51.12", "127.0.51.13");
        assertThat(report.peers).allMatch(p -> Dse51Fixtures.DSE_VERSION.equals(p.dseVersion) && !p.upgraded);
        assertThat(report.peers).extracting(p -> p.hostId)
                                .containsExactlyInAnyOrder(Dse51Fixtures.HOST_IDS.get(1).toString(),
                                                           Dse51Fixtures.HOST_IDS.get(2).toString());
        assertThat(report.inputs).containsKey("jvm_options");

        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE 5.1.51 is accepted");
        // the node ran with allow_row_level_security true: the schema decides, the setting warns
        assertThat(run.messages("ROW_LEVEL_ACCESS"))
        .isEqualTo("authorization_options.allow_row_level_security is true in dse.yaml");
        Set<String> warnings = new HashSet<>(run.codes(Finding.Severity.WARNING));
        warnings.remove("LOW_DISK_SPACE"); // depends on the machine
        // DSE granted the proxy permissions on the roles it created to their creator
        assertThat(warnings).containsExactlyInAnyOrder("ROW_LEVEL_ACCESS", "SNITCH", "PENDING_HINTS", "PROXY_GRANT",
                                                       "AUTH_CONFIG_CHANGE");
        assertThat(run.findings("NO_PEERS")).isEmpty();
        assertThat(run.findings("NODESYNC")).isEmpty();
        assertThat(run.findings("INTERNODE_TLS")).isEmpty();
        assertThat(run.messages("SNITCH")).contains("target GossipingPropertyFileSnitch with dc=Cassandra, rack=rack1");
        // the hints file node 1 wrote for node 3
        assertThat(run.messages("PENDING_HINTS"))
        .contains(Dse51Fixtures.HOST_IDS.get(2) + " (127.0.51.13, DSE): 1 file(s)");
        assertThat(report.inputs.get("commitlog_segments_by_version")).isEqualTo(Map.of("6", 1));
        assertThat(run.messages("SSTABLES_ONLY")).startsWith("system.local, system.peers, system_schema and " +
                                                             "system_auth are read");
        // system and system_schema, which DSE 5.1 lists in its schema, are left out
        List<Object> keyspaceNames = new ArrayList<>((List<?>) schemaSummary(run, "keyspace_names"));
        assertThat(keyspaceNames).doesNotContain("system", "system_schema").contains("system_auth", "test_ks");
    }

    /** The scratch copies are deleted once the readers of their sstables are tidied: an inspection logs no ERROR. */
    @Test
    public void anInspectionLogsNoError() throws IOException
    {
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        root.addAppender(appender);
        try
        {
            assertReady(run(thriftOff()));
            LifecycleTransaction.waitForDeletions();
            assertThat(appender.list).filteredOn(e -> e.getLevel().isGreaterOrEqual(Level.ERROR))
                                     .extracting(ILoggingEvent::getFormattedMessage)
                                     .isEmpty();
        }
        finally
        {
            root.detachAppender(appender);
        }
    }

    @Test
    public void thriftAsInstalledBlocks() throws IOException
    {
        Dse51NodeFixture node = node(false, DseFixtures.dse51().systemSSTables(true));
        DsePreflightTest.Run run = assertBlocked(run(node), "THRIFT");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly("THRIFT");
        assertThat(run.messages("THRIFT")).isEqualTo("Thrift starts with DSE (start_rpc true in DSE's cassandra.yaml)");
        // as installed, dse.yaml leaves allow_row_level_security false
        assertThat(run.findings("ROW_LEVEL_ACCESS")).isEmpty();
    }

    @Test
    public void theJvmOptionOfThriftOverridesTheYaml() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.start_rpc=true");
        DsePreflightTest.Run run = assertBlocked(run(node), "THRIFT");
        assertThat(run.messages("THRIFT")).isEqualTo("Thrift starts with DSE (-Dcassandra.start_rpc=true in " +
                                                     node.conf.resolve("jvm.options") + ')');

        Dse51NodeFixture other = node();
        other.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.start_rpc=false");
        assertThat(assertReady(run(other)).findings("THRIFT")).isEmpty();
    }

    @Test
    public void theJvmOptionsHcd20RefusesBlock() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.force_3_0_protocol_version=true",
                    "-Denable-old-dse-state=true");
        DsePreflightTest.Run run = assertBlocked(run(node), "JVM_OPTIONS");
        assertThat(run.messages("JVM_OPTIONS"))
        .isEqualTo(node.conf.resolve("jvm.options") + " sets -Dcassandra.force_3_0_protocol_version=true and " +
                   "-Denable-old-dse-state=true");

        Dse51NodeFixture missing = thriftOff();
        Files.delete(missing.conf.resolve(NodeLayout.JVM_OPTIONS));
        DsePreflightTest.Run unreadable = assertBlocked(run(missing), "UNREADABLE_INPUT");
        assertThat(unreadable.messages("UNREADABLE_INPUT")).startsWith("cannot read jvm.options: ");
        assertThat(unreadable.findings("THRIFT")).isEmpty();
    }

    @Test
    public void theJvmOptionsAreReadAsTheStartScriptReadsThem() throws IOException
    {
        // an indented line is not an option of the start script, a line holds as many options as words, and only
        // true has an effect
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.JVM_OPTIONS, "  -Dcassandra.start_rpc=true",
                    "-Dcassandra.force_3_0_protocol_version=false -Denable-old-dse-state=false");
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(run.findings("THRIFT")).isEmpty();
        assertThat(run.findings("JVM_OPTIONS")).isEmpty();

        // the JVM options given on the command line
        Dse51NodeFixture other = thriftOff();
        Path elsewhere = other.root.resolve("jvm.options");
        Files.move(other.conf.resolve(NodeLayout.JVM_OPTIONS), elsewhere);
        Files.writeString(elsewhere, Files.readString(elsewhere) + "-Dcassandra.start_rpc=true\n");
        DsePreflightTest.Run given = assertBlocked(run(other, "--jvm-options", elsewhere.toString()), "THRIFT");
        assertThat(given.messages("THRIFT")).contains(elsewhere.toString());
        assertThat(given.report.inputs).contains(entry("jvm_options", elsewhere.toString()));
    }

    /** The flushed sstables, with the peers partition deletion of the node's own address, give the same identity. */
    @Test
    public void theFlushedSystemTablesGiveTheSameIdentity() throws IOException
    {
        Dse51NodeFixture node = node(true, DseFixtures.dse51().systemSSTables(false));
        node.replace(NodeLayout.CASSANDRA_YAML, "start_rpc: true", "start_rpc: false");
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(run.report.node.hostId).isEqualTo(Dse51Fixtures.HOST_IDS.get(0).toString());
        assertThat(run.report.node.dseVersion).isEqualTo(Dse51Fixtures.DSE_VERSION);
        assertThat(run.report.peers).extracting(p -> p.address).containsExactlyInAnyOrder("127.0.51.12", "127.0.51.13");
    }

    /** The node of the Search and Graph cluster: its workloads in system.local block. */
    @Test
    public void theWorkloadsOfASearchAndGraphNodeBlock() throws IOException
    {
        Dse51NodeFixture node = node(true, DseFixtures.dse51().searchGraphSystemSSTables(true));
        node.replace(NodeLayout.CASSANDRA_YAML, "start_rpc: true", "start_rpc: false");
        DsePreflightTest.Run run = assertBlocked(run(node), "NON_CORE_WORKLOAD");
        assertThat(run.report.node.hostId).isEqualTo(Dse51Fixtures.SEARCH_GRAPH_HOST_ID.toString());
        assertThat(run.messages("NON_CORE_WORKLOAD"))
        .startsWith("this node (system.local) records DSE workloads other than Cassandra: workloads [")
        .contains("graph true");
        assertThat(run.messages("NO_PEERS"))
        .isEqualTo("system.peers records no peer: this node is counted as a single node");
    }

    /**
     * DSE 5.1 from 5.1.24 is accepted, in DSE_5_1, and peers of another patch release of 5.1 warn; an earlier release
     * blocks, on the node and as a peer, read from its dse_version or else from its release. A release older than
     * 5.1.51, the one recommended before the upgrade, warns, on the node and as a peer.
     */
    @Test
    public void dse51BeforeTheFirstAcceptedReleaseBlocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.writeRows("system", "local", List.of("key"), List.of(),
                       row("local").with("release_version", "3.11.3.5124").with("dse_version", "5.1.24"));
        Files.writeString(node.dseHome.resolve("ds_version.txt"), "DSVersion=5.1.24\n");
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(run.messages("DSE_RELEASE"))
        .isEqualTo("DSE 5.1.24 is older than 5.1.51: updating to it or a later release of its line is recommended " +
                   "before the upgrade\n" +
                   "DSE 5.1.24 is accepted");
        assertThat(run.report.storageCompatibilityMode).isEqualTo("DSE_5_1");
        assertThat(run.out).contains("storage_compatibility_mode to set: DSE_5_1");
        assertThat(run.findings("MIXED_RELEASES")).extracting(f -> f.severity)
                                                  .containsExactly(Finding.Severity.WARNING);
        assertThat(run.messages("MIXED_RELEASES"))
        .isEqualTo("this node runs 3.11.3.5124, peers (system.peers) of other patch releases of the same DSE line: " +
                   "127.0.51.12 3.11.3.5151 (DSE 5.1.51), 127.0.51.13 3.11.3.5151 (DSE 5.1.51)");

        String why = "the nodetool scrub of earlier releases can reset the deletion time of tombstones";
        Dse51NodeFixture earlier = thriftOff();
        earlier.writeRows("system", "local", List.of("key"), List.of(),
                          row("local").with("release_version", "3.11.3.5123").with("dse_version", "5.1.23"));
        Files.writeString(earlier.dseHome.resolve("ds_version.txt"), "DSVersion=5.1.23\n");
        DsePreflightTest.Run blocked = assertBlocked(run(earlier), "DSE_RELEASE");
        assertThat(blocked.messages("DSE_RELEASE"))
        .isEqualTo("DSE 5.1.23 is before 5.1.24, the first release of its line the upgrade accepts: " + why);
        assertThat(blocked.report.storageCompatibilityMode).isNull();

        Dse51NodeFixture withPeers = thriftOff();
        withPeers.writeRows("system", "peers", List.of("peer"), List.of(),
                            row(InetAddress.getByName("127.0.51.14")).with("dse_version", "5.1.23"),
                            row(InetAddress.getByName("127.0.51.15")).with("release_version", "3.11.3.5123"),
                            row(InetAddress.getByName("127.0.51.16")).with("release_version", "3.11.3.5124"),
                            row(InetAddress.getByName("127.0.51.17")).with("release_version", "3.11.3.5150"));
        DsePreflightTest.Run peers = assertBlocked(run(withPeers), "MIXED_RELEASES");
        assertThat(peers.messages("MIXED_RELEASES"))
        .startsWith("peers (system.peers) of a release before the first of its line the upgrade accepts (5.1.24), " +
                    why + ": 127.0.51.14 (DSE 5.1.23), 127.0.51.15 3.11.3.5123\n" +
                    "this node runs 3.11.3.5151, peers (system.peers) of other patch releases of the same DSE line: ")
        .contains("127.0.51.16 3.11.3.5124").contains("127.0.51.17 3.11.3.5150");
        assertThat(peers.messages("PEER_RELEASE_OLD"))
        .startsWith("peers (system.peers) older than the release of their line recommended before the upgrade " +
                    "(5.1.51): ")
        .contains("127.0.51.16 3.11.3.5124").contains("127.0.51.17 3.11.3.5150");
        assertThat(peers.findings("DSE_RELEASE")).extracting(f -> f.severity).containsExactly(Finding.Severity.INFO);
    }

    /** Without dse_version, a DSE 5.1 node is named by its release. */
    @Test
    public void aDse51NodeWithoutItsDseVersionIsNamedByItsRelease() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        // a null value is a tombstone, newer than DSE's cell
        node.writeRows("system", "local", List.of("key"), List.of(), row("local").with("dse_version", null));
        DsePreflightTest.Run run = run(node);
        assertThat(run.report.node.dseVersion).isNull();
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE 5.1 (release 3.11.3.5151) is accepted");
        assertThat(run.report.storageCompatibilityMode).isEqualTo("DSE_5_1");
    }

    /** A release that is not DSE 5.1's blocks, DSE 5.0's here. */
    @Test
    public void aReleaseOtherThanDse51Blocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.writeRows("system", "local", List.of("key"), List.of(),
                       row("local").with("release_version", "3.0.15.5015").with("dse_version", "5.0.15"));
        DsePreflightTest.Run run = assertBlocked(run(node), "DSE_RELEASE");
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("system.local records the release 3.0.15.5015 and " +
                                                          "dse_version 5.0.15, not DSE 5.1");
        assertThat(run.report.storageCompatibilityMode).isNull();
        assertBlocked(run, "INSTALLED_RELEASE_MISMATCH");
    }

    @Test
    public void thePeersOfOtherReleasesAreReported() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        String release = FBUtilities.getReleaseVersionString();
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       row(InetAddress.getByName("127.0.51.12")).with("release_version", "3.11.3.5150")
                                                                .with("dse_version", "5.1.50"),
                       row(InetAddress.getByName("127.0.51.13")).with("release_version", "4.0.0.6926")
                                                                .with("dse_version", "6.9.26"),
                       row(InetAddress.getByName("127.0.51.14")).with("release_version", release),
                       // dse_version alone: another DSE 5.1 release, and one that cannot be told
                       row(InetAddress.getByName("127.0.51.15")).with("dse_version", "5.1.50"),
                       row(InetAddress.getByName("127.0.51.16")).with("data_center", "Cassandra"),
                       // a release that is not a version, beside a dse_version of DSE 5.1
                       row(InetAddress.getByName("127.0.51.21")).with("release_version", "not a version")
                                                                .with("dse_version", "5.1.51"),
                       row(InetAddress.getByName("127.0.51.17")).with("release_version", Dse51Fixtures.RELEASE_VERSION)
                                                                .with("workloads", Set.of("Search")),
                       // another line: DSE 5.0 by its dse_version alone; a synthetic pair, a release of DSE 5.1's
                       // form with DSE 5.0's dse_version, for the check of the dse_version; DSE 5.0's own release
                       row(InetAddress.getByName("127.0.51.18")).with("dse_version", "5.0.15"),
                       row(InetAddress.getByName("127.0.51.19")).with("release_version", "3.11.3.5015")
                                                                .with("dse_version", "5.0.15"),
                       row(InetAddress.getByName("127.0.51.20")).with("release_version", "3.0.15.5015")
                                                                .with("dse_version", "5.0.15"));
        DsePreflightTest.Run run = assertBlocked(run(node), "MIXED_RELEASES");
        assertThat(run.findings("MIXED_RELEASES")).extracting(f -> f.severity)
                                                  .containsExactlyInAnyOrder(Finding.Severity.BLOCKING,
                                                                             Finding.Severity.WARNING);
        assertThat(run.messages("MIXED_RELEASES"))
        .isEqualTo("this node runs 3.11.3.5151, peers (system.peers) of another DSE line: 127.0.51.18 (DSE 5.0.15), " +
                   "127.0.51.19 3.11.3.5015 (DSE 5.0.15)\n" +
                   "this node runs 3.11.3.5151, peers (system.peers) of other patch releases of the same DSE line: " +
                   "127.0.51.12 3.11.3.5150 (DSE 5.1.50), 127.0.51.15 (DSE 5.1.50)");
        assertThat(run.messages("PEER_RELEASE_UNKNOWN")).contains("127.0.51.16")
                                                        .contains("127.0.51.21 (release \"not a version\")");
        assertThat(run.findings("PEER_RELEASE_OLD")).extracting(f -> f.severity)
                                                    .containsExactly(Finding.Severity.WARNING);
        assertThat(run.messages("PEER_RELEASE_OLD")).contains("127.0.51.12 3.11.3.5150")
                                                    .contains("127.0.51.15 (DSE 5.1.50)");
        assertThat(run.messages("NON_CORE_WORKLOAD"))
        .isEqualTo("peer 127.0.51.17 (system.peers) records DSE workloads other than Cassandra: workloads [Search]");
        assertThat(run.messages("PEER_RELEASE"))
        .isEqualTo("peers recorded with a release that is neither DSE 5.1 nor HCD 2.0: 127.0.51.20 (release " +
                   "3.0.15.5015), 127.0.51.13 (release 4.0.0.6926)");
        assertThat(run.messages("UPGRADED_PEERS")).contains("127.0.51.14 (release " + release + ')');
        assertThat(run.report.peers).filteredOn(p -> p.upgraded)
                                    .extracting(p -> p.address)
                                    .containsExactly("127.0.51.14");
    }

    @Test
    public void everySSTableMustBeBigMeWithANumericGeneration() throws IOException
    {
        assertThat(NodeInspector.sstableProblem("me-29-big-Data.db", true)).isNull();
        assertThat(NodeInspector.sstableProblem("mc-3-big-Data.db", true)).isEqualTo(NodeInspector.OLDER_BIG);
        assertThat(NodeInspector.sstableProblem("nb-3-big-Data.db", true)).isEqualTo(NodeInspector.NEWER_BIG);
        assertThat(NodeInspector.sstableProblem("bb-3-bti-Data.db", true)).isEqualTo(NodeInspector.TRIE_FORMAT);
        assertThat(NodeInspector.sstableProblem("me-3gf0_0q1c_2l1jk2dt7w2ag7m4o9-big-Data.db", true))
        .isEqualTo(NodeInspector.NON_NUMERIC_ID);
        assertThat(NodeInspector.sstableProblem("Data.db", true)).isEqualTo(NodeInspector.UNKNOWN_NAME);
        // the names before Cassandra 2.2, which DSE 5.1 reads
        assertThat(NodeInspector.sstableProblem("ks-t-ka-12-Data.db", true)).isEqualTo(NodeInspector.OLDER_BIG);
        assertThat(NodeInspector.sstableProblem("ks-t-me-12-Data.db", true)).isEqualTo(NodeInspector.UNKNOWN_NAME);
        // DSE 6's rules are unchanged
        assertThat(NodeInspector.sstableProblem("me-29-big-Data.db", false)).isEqualTo(NodeInspector.BIG_FORMAT);
        assertThat(NodeInspector.sstableProblem("ks-t-ka-12-Data.db", false)).isEqualTo(NodeInspector.UNKNOWN_NAME);

        Dse51NodeFixture node = thriftOff();
        // a table this tool does not read: only its file names are checked
        String id = Dse51Fixtures.FIXTURE_TABLE_ID.toString().replace("-", "");
        Path table = Files.createDirectories(node.data.resolve("test_ks").resolve("t-" + id));
        Files.write(table.resolve("mc-800-big-Data.db"), new byte[0]);
        Map<String, String> before = node.fingerprint();
        DsePreflightTest.Run run = assertBlocked(run(node), "SSTABLE_FORMAT");
        assertThat(node.fingerprint()).isEqualTo(before);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("SSTABLE_FORMAT",
                                                                                 "SSTABLE_WITHOUT_TOC");
        assertThat(run.messages("SSTABLE_FORMAT"))
        .isEqualTo(NodeInspector.OLDER_BIG + ": test_ks.t: 1 (mc-800-big-Data.db)");
        assertThat(run.messages("SSTABLE_WITHOUT_TOC")).contains("mc-800-big-Data.db");

        // a name of Cassandra 2.1 and older, found on disk
        Files.delete(table.resolve("mc-800-big-Data.db"));
        Files.write(table.resolve("test_ks-t-ka-12-Data.db"), new byte[0]);
        assertThat(assertBlocked(run(node), "SSTABLE_FORMAT").messages("SSTABLE_FORMAT"))
        .startsWith(NodeInspector.OLDER_BIG + ": ");
    }

    @Test
    public void aSecondNativePortBlocks() throws IOException
    {
        Dse51NodeFixture node = clientEncryption();
        node.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        DsePreflightTest.Run run = assertBlocked(run(node), "NATIVE_PORTS");
        assertThat(run.messages("NATIVE_PORTS"))
        .isEqualTo("DSE's cassandra.yaml sets native_transport_port 9042 and native_transport_port_ssl 9142");

        Dse51NodeFixture quoted = clientEncryption();
        quoted.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: '9042'");
        assertThat(assertReady(run(quoted)).findings("NATIVE_PORTS")).isEmpty();

        // jvm.options unreadable: cassandra.yaml's port, and the file blocks once
        Dse51NodeFixture missing = clientEncryption();
        missing.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        Files.delete(missing.conf.resolve(NodeLayout.JVM_OPTIONS));
        DsePreflightTest.Run unreadable = assertBlocked(run(missing), "UNREADABLE_INPUT");
        assertThat(unreadable.findings("UNREADABLE_INPUT")).hasSize(1);
        assertThat(unreadable.messages("NATIVE_PORTS"))
        .isEqualTo("DSE's cassandra.yaml sets native_transport_port 9042 and native_transport_port_ssl 9142");
    }

    /** A quoted value with a sign or a leading zero blocks, as does a number that is no port. */
    @Test
    public void aNativePortSettingThatIsNoPlainPortBlocks() throws IOException
    {
        assertNativePorts("native_transport_port_ssl: '+9042'",
                          "DSE's cassandra.yaml sets native_transport_port_ssl '+9042', not a plain port number");
        assertNativePorts("native_transport_port_ssl: '09142'",
                          "DSE's cassandra.yaml sets native_transport_port_ssl '09142', not a plain port number");
        assertNativePorts("native_transport_port_ssl: ''",
                          "DSE's cassandra.yaml sets native_transport_port_ssl empty, not a plain port number");
        assertNativePorts("native_transport_port_ssl: 70000",
                          "DSE's cassandra.yaml sets native_transport_port_ssl 70000, which is not a port number");
        assertNativePorts("native_transport_port_ssl: -1",
                          "DSE's cassandra.yaml sets native_transport_port_ssl -1, which is not a port number");
        assertNativePorts("native_transport_port_ssl: 9042.5",
                          "DSE's cassandra.yaml sets native_transport_port_ssl 9042.5, which is not a port number");
        // no YAML number: the loader reads it as a string
        assertNativePorts("native_transport_port_ssl: 09042",
                          "DSE's cassandra.yaml sets native_transport_port_ssl '09042', not a plain port number");
        assertNativePorts("native_transport_port: '+9042'\nnative_transport_port_ssl: 9042",
                          "DSE's cassandra.yaml sets native_transport_port '+9042', not a plain port number");
    }

    private void assertNativePorts(String yaml, String message) throws IOException
    {
        Dse51NodeFixture node = clientEncryption();
        node.append(NodeLayout.CASSANDRA_YAML, yaml);
        assertThat(assertBlocked(run(node), "NATIVE_PORTS").messages("NATIVE_PORTS")).isEqualTo(message);
    }

    /** Without client encryption DSE opens only its main port, with the file's two ports equal, as it then requires. */
    @Test
    public void onePlainNativePortWithoutClientEncryption() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9042");
        assertThat(assertReady(run(node)).findings("NATIVE_PORTS")).isEmpty();
    }

    /**
     * Without client encryption DSE refuses to start when the file's two ports differ, whatever the JVM option, and HCD
     * 2.0 opens a second port, or refuses to start, when the JVM option's port differs from native_transport_port_ssl.
     */
    @Test
    public void differentPortsWithoutClientEncryptionBlock() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=9142");
        node.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        assertThat(assertBlocked(run(node), "NATIVE_PORTS").messages("NATIVE_PORTS"))
        .isEqualTo("DSE's cassandra.yaml sets native_transport_port_ssl 9142, different from native_transport_port " +
                   "9042, without client encryption, which DSE refuses at start");

        String refused = "DSE's cassandra.yaml sets native_transport_port_ssl 9142, different from " +
                         "native_transport_port 9042, without client encryption, which DSE refuses at start";
        Dse51NodeFixture noOption = thriftOff();
        noOption.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        assertThat(assertBlocked(run(noOption), "NATIVE_PORTS").messages("NATIVE_PORTS")).isEqualTo(refused);

        Dse51NodeFixture third = thriftOff();
        third.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=9242");
        third.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        assertThat(assertBlocked(run(third), "NATIVE_PORTS").messages("NATIVE_PORTS")).isEqualTo(refused);

        Dse51NodeFixture option = thriftOff();
        option.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=9142");
        option.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9042");
        assertThat(assertBlocked(run(option), "NATIVE_PORTS").messages("NATIVE_PORTS"))
        .isEqualTo("-Dcassandra.native_transport_port=9142 in " + option.conf.resolve("jvm.options") +
                   " sets the native port, and DSE's cassandra.yaml sets native_transport_port_ssl 9042");
    }

    /** -Dcassandra.native_transport_port of jvm.options is DSE's main native port, the last one of the name winning. */
    @Test
    public void theNativePortOfJvmOptionsIsTheMainPort() throws IOException
    {
        Dse51NodeFixture one = clientEncryption();
        one.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=9242",
                   "-Dcassandra.native_transport_port=9142");
        one.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        assertThat(assertReady(run(one)).findings("NATIVE_PORTS")).isEmpty();

        Dse51NodeFixture two = clientEncryption();
        two.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=9142");
        two.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9042");
        assertThat(assertBlocked(run(two), "NATIVE_PORTS").messages("NATIVE_PORTS"))
        .isEqualTo("-Dcassandra.native_transport_port=9142 in " + two.conf.resolve("jvm.options") +
                   " sets the native port, and DSE's cassandra.yaml sets native_transport_port_ssl 9042");

        Dse51NodeFixture three = clientEncryption();
        three.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=9142");
        three.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9242");
        assertThat(assertBlocked(run(three), "NATIVE_PORTS").messages("NATIVE_PORTS"))
        .isEqualTo("-Dcassandra.native_transport_port=9142 in " + three.conf.resolve("jvm.options") +
                   " sets the native port, and DSE's cassandra.yaml sets native_transport_port_ssl 9242");
    }

    @Test
    public void aNativePortOptionThatIsNoPortBlocks() throws IOException
    {
        Dse51NodeFixture malformed = thriftOff();
        malformed.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port=port");
        assertThat(assertBlocked(run(malformed), "NATIVE_PORTS").messages("NATIVE_PORTS"))
        .isEqualTo("-Dcassandra.native_transport_port=port in " + malformed.conf.resolve("jvm.options") +
                   " is not a port number");

        Dse51NodeFixture bare = thriftOff();
        bare.append(NodeLayout.JVM_OPTIONS, "-Dcassandra.native_transport_port");
        assertThat(assertBlocked(run(bare), "NATIVE_PORTS").messages("NATIVE_PORTS"))
        .isEqualTo("-Dcassandra.native_transport_port in " + bare.conf.resolve("jvm.options") +
                   " is not a port number");
    }

    /** The checks shared with DSE 6: authentication schemes, dse.yaml features, encryption, a DSE Search directory. */
    @Test
    public void theChecksSharedWithDse6Apply() throws IOException
    {
        Dse51NodeFixture ldap = thriftOff();
        ldap.replace(NodeLayout.DSE_YAML, "    default_scheme: internal", "    default_scheme: ldap");
        DsePreflightTest.Run run = assertBlocked(run(ldap), "AUTH_SCHEME");
        assertThat(run.messages("AUTH_SCHEME")).contains("authentication_options in dse.yaml uses the schemes [ldap]");

        Dse51NodeFixture solr = thriftOff();
        Path directory = Files.createDirectories(solr.root.resolve("solr"));
        solr.append(NodeLayout.JVM_OPTIONS, "-Ddse.solr.data.dir=" + directory);
        Files.createDirectories(solr.data.resolve("solr.data"));
        DsePreflightTest.Run search = assertBlocked(run(solr), "SOLR_DATA");
        assertThat(search.messages("SOLR_DATA"))
        .contains("the DSE Search data directory " + directory + " (-Ddse.solr.data.dir in " +
                  solr.conf.resolve("jvm.options") + ") exists")
        .contains("the DSE Search data directory " + solr.data.resolve("solr.data") + " exists");

        Dse51NodeFixture encrypted = thriftOff();
        encrypted.replace(NodeLayout.DSE_YAML, "system_info_encryption:\n    enabled: false",
                          "system_info_encryption:\n    enabled: true");
        encrypted.replace(NodeLayout.CASSANDRA_YAML, "transparent_data_encryption_options:\n    enabled: false",
                          "transparent_data_encryption_options:\n    enabled: true");
        encrypted.append(NodeLayout.DSE_YAML, "dsefs_options:", "    enabled: true");
        DsePreflightTest.Run tde = assertBlocked(run(encrypted), "TDE_TABLE");
        assertBlocked(tde, "TDE_COMMITLOG");
        assertBlocked(tde, "DSEFS");
    }

    /**
     * Without advanced_replication_directory, DSE 5.1's Advanced Replication directory is advrep next to its
     * cdc_raw_directory, which DSE 5.1 sets with cdc_enabled: false too, as on the node.
     */
    @Test
    public void theDefaultAdvancedReplicationDirectoryIsNextToTheCdcDirectoryWithCdcOff() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.replace(NodeLayout.CASSANDRA_YAML, "cdc_raw_directory: " + node.root.resolve("var/cdc_raw"),
                     "cdc_raw_directory: " + node.root.resolve("cdc/raw"));
        Path advrep = Files.createDirectories(node.root.resolve("cdc/advrep"));
        assertReady(run(node));
        Files.write(advrep.resolve("channel.log"), new byte[]{ 1 });
        assertThat(assertBlocked(run(node), "ADVANCED_REPLICATION").messages("ADVANCED_REPLICATION"))
        .isEqualTo("the DSE Advanced Replication directory " + advrep + " holds files");
    }

    @Test
    public void theIdentityOfTheNodeIsChecked() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.replace(NodeLayout.CASSANDRA_YAML, "endpoint_snitch: com.datastax.bdp.snitch.DseSimpleSnitch",
                     "endpoint_snitch: GossipingPropertyFileSnitch");
        node.replace(NodeLayout.CASSANDRA_YAML, "cluster_name: 'Test Cluster'", "cluster_name: 'Other Cluster'");
        node.append(NodeLayout.CASSANDRA_YAML, "num_tokens: 4");
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(run.messages("IDENTITY_MISMATCH"))
        .contains("cassandra-rackdc.properties says dc=dc1, rack=rack1 but system.local records Cassandra/rack1")
        .contains("DSE's cassandra.yaml says cluster_name Other Cluster but system.local records Test Cluster")
        .contains("DSE's cassandra.yaml says num_tokens 4 but system.local records 1 tokens");
        assertThat(run.findings("SNITCH")).isEmpty();

        Dse51NodeFixture ec2 = thriftOff();
        ec2.replace(NodeLayout.CASSANDRA_YAML, "endpoint_snitch: com.datastax.bdp.snitch.DseSimpleSnitch",
                    "endpoint_snitch: Ec2Snitch");
        assertThat(assertReady(run(ec2)).messages("EC2_NAMING")).startsWith("the snitch Ec2Snitch uses the legacy " +
                                                                            "EC2 names (dc=Cassandra, rack=rack1");
    }

    /** A header of a DSE 5.1 hints file, laid out as {@code HintsDescriptor} writes it, with its parameters. */
    private static byte[] hintsHeader(UUID hostId, long timestamp, Map<String, Object> parameters) throws IOException
    {
        byte[] json = JsonUtils.JSON_OBJECT_MAPPER.writeValueAsBytes(parameters);
        CRC32 crc = new CRC32();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes))
        {
            out.writeInt(Dse51Fixtures.HINTS_VERSION);
            FBUtilities.updateChecksumInt(crc, Dse51Fixtures.HINTS_VERSION);
            long[] values = { timestamp, hostId.getMostSignificantBits(), hostId.getLeastSignificantBits() };
            for (long value : values)
            {
                out.writeLong(value);
                FBUtilities.updateChecksumInt(crc, (int) (value & 0xFFFFFFFFL));
                FBUtilities.updateChecksumInt(crc, (int) (value >>> 32));
            }
            out.writeInt(json.length);
            FBUtilities.updateChecksumInt(crc, json.length);
            out.writeInt((int) crc.getValue());
            out.write(json);
            crc.update(json, 0, json.length);
            out.writeInt((int) crc.getValue());
        }
        return bytes.toByteArray();
    }

    @Test
    public void theHintsFilesAreChecked() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        UUID node3 = Dse51Fixtures.HOST_IDS.get(2);
        // an encryption section: only the names of the parameters are reported, never their values
        String iv = "00112233445566778899aabbccddeeff";
        Files.write(node.hints.resolve(node3 + "-1793958749100-1.hints"),
                    hintsHeader(node3, 1793958749100L, Map.of("encryption", Map.of("iv", iv))));
        Files.write(node.hints.resolve(node3 + "-1793958749200-2.hints"), new byte[0]);
        Files.write(node.hints.resolve(node3 + "-1793958749300-1.hints"), new byte[]{ 1, 2, 3 });
        UUID unknown = UUID.fromString("00000000-0000-4000-8000-000000000001");
        Files.write(node.hints.resolve(unknown + "-1793958749400-1.hints"), new byte[0]);
        DsePreflightTest.Run run = assertBlocked(run(node), "HINTS_COMPRESSION");
        assertThat(run.out + run.err).doesNotContain(iv);
        assertThat(run.messages("HINTS_COMPRESSION"))
        .isEqualTo("DSE hints files compressed or encrypted: " + node3 + "-1793958749100-1.hints (encryption)");
        // HCD 2.0's own files, left by an earlier run: DSE 5.1 never delivers them
        assertThat(assertBlocked(run, "NON_DSE_HINTS").messages("NON_DSE_HINTS"))
        .isEqualTo("hints files DSE did not write: " + node3 + "-1793958749200-2.hints");
        assertThat(run.messages("HINTS_UNREADABLE")).contains(node3 + "-1793958749300-1.hints (");
        assertThat(run.findings("HINTS_UNREADABLE")).extracting(f -> f.severity)
                                                    .containsExactly(Finding.Severity.WARNING);
        assertThat(run.messages("PENDING_HINTS"))
        .contains("DSE hints files for host ids neither in system.local nor in system.peers: " + unknown +
                  ": 1 file(s)");

        // HCD 2.0, as DSE 5.1, fails at its start on a descriptor whose checksum does not match
        byte[] header = hintsHeader(node3, 1793958749500L, Map.of());
        header[5] ^= 1; // the timestamp
        String failing = node3 + "-1793958749500-1.hints";
        Files.write(node.hints.resolve(failing), header);
        DsePreflightTest.Run checksum = assertBlocked(run(node), "HINTS_UNREADABLE");
        assertThat(checksum.findings("HINTS_UNREADABLE")).extracting(f -> f.message)
        .contains("DSE hints files whose descriptor fails its checksum, on which HCD 2.0 fails at its start: " +
                  failing + " (the checksum of its header does not match)");
    }

    @Test
    public void theCommitLogSegmentsAreChecked() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Files.write(node.commitLog.resolve("CommitLog-7-100.log"), new byte[0]);
        Files.write(node.commitLog.resolve("CommitLog-99999999999-1.log"), new byte[0]);
        DsePreflightTest.Run run = assertBlocked(run(node), "COMMITLOG_VERSION");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly("COMMITLOG_VERSION");
        assertThat(run.messages("COMMITLOG_VERSION"))
        .isEqualTo("commit log segments of versions other than DSE's 6 (version: count): {-1=1, 7=1}");
    }

    @Test
    public void theUpgradeMarkerIsReported() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Files.write(node.metadata.resolve(DseUpgradeMarker.FILE_NAME), new byte[0]);
        assertThat(assertReady(run(node)).messages("MIXED_PHASE_MARKER"))
        .isEqualTo("the upgrade marker " + node.metadata.resolve(DseUpgradeMarker.FILE_NAME) + " exists (empty)");
    }

    /**
     * A big sstable whose Summary.db cannot be loaded gets it deleted when it is opened in place: the scratch copy is
     * what is opened, so the node's files stay as they are, and the rows are read all the same. Without its TOC.txt
     * it blocks.
     */
    @Test
    public void aBigSSTableWithADamagedSummaryIsReadFromItsScratchCopy() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path local = node.data.resolve("system").resolve("local-7ad54392bcdd35a684174e047860b377");
        Files.write(local.resolve("me-29-big-Summary.db"), new byte[]{ 0, 0, 0, 1 });
        Files.delete(local.resolve("me-29-big-TOC.txt"));
        Map<String, String> before = node.fingerprint();
        DsePreflightTest.Run run = assertBlocked(run(node), "SSTABLE_WITHOUT_TOC");
        assertThat(node.fingerprint()).isEqualTo(before);
        assertThat(run.report.node.hostId).isEqualTo(Dse51Fixtures.HOST_IDS.get(0).toString());
        assertThat(run.messages("SSTABLE_WITHOUT_TOC")).contains("system.local: 1 (me-29-big-Data.db)");
    }

    @Test
    public void whatCannotBeReadIsReported() throws IOException
    {
        Dse51NodeFixture noLocal = thriftOff();
        new File(noLocal.data.resolve("system").resolve("local-7ad54392bcdd35a684174e047860b377")).deleteRecursive();
        // the release in ds_version.txt still makes it a DSE 5.1 node
        DsePreflightTest.Run run = assertBlocked(run(noLocal), "NOT_A_DSE_NODE");
        assertThat(run.messages("NOT_A_DSE_NODE")).startsWith("no row of system.local in ");

        // a trie sstable in system.local, which DSE 5.1 does not write, is not read
        Dse51NodeFixture trie = thriftOff();
        Path trieLocal = trie.data.resolve("system").resolve("local-7ad54392bcdd35a684174e047860b377");
        Files.write(trieLocal.resolve("bb-900-bti-Data.db"), new byte[0]);
        Map<String, String> before = trie.fingerprint();
        Set<String> scratchBefore = scratchDirectories();
        DsePreflightTest.Run refused = assertBlocked(run(trie), "UNREADABLE_INPUT");
        assertThat(trie.fingerprint()).isEqualTo(before);
        assertThat(scratchDirectories()).isEqualTo(scratchBefore);
        assertThat(refused.messages("UNREADABLE_INPUT"))
        .startsWith("cannot read system.local: ")
        .contains("bb-900-bti is in the bti format, which DSE 5.1 does not write");

        // a component that is a directory is neither copied nor linked, so the cleanup cannot reach into it
        Dse51NodeFixture directory = thriftOff();
        Path peers = directory.data.resolve("system").resolve("peers-37f71aca7dc2383ba70672528af04d4f");
        Path kept = Files.createDirectories(peers.resolve("me-99-big-Index.db")).resolve("kept");
        Files.write(peers.resolve("me-99-big-Data.db"), new byte[0]);
        Files.write(kept, new byte[]{ 1 });
        assertBlocked(run(directory), "UNREADABLE_INPUT");
        assertThat(kept).exists();
        assertThat(scratchDirectories()).isEqualTo(scratchBefore);

        // a cassandra.yaml that cannot be read: it blocks, and Thrift is not guessed
        Dse51NodeFixture badYaml = thriftOff();
        Files.writeString(badYaml.conf.resolve(NodeLayout.CASSANDRA_YAML), "start_rpc: [");
        DsePreflightTest.Run yaml = assertBlocked(run(badYaml), "UNREADABLE_INPUT");
        assertThat(yaml.messages("UNREADABLE_INPUT")).contains("cannot read " + NodeLayout.CASSANDRA_YAML);
        assertThat(yaml.findings("THRIFT")).isEmpty();
        // DSE 5.1 has no metadata directory: no default is assumed for it
        assertThat(yaml.messages("DEFAULTS_ASSUMED")).doesNotContain("metadata_directory");
        assertThat(refused.messages("SSTABLE_FORMAT")).contains(NodeInspector.TRIE_FORMAT);
    }

    /** Which inspection runs: the nodes files make a DSE 6 node, else the installed release or the sstables. */
    @Test
    public void theReleaseOfTheNodeChoosesTheInspection() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Files.delete(node.dseHome.resolve("ds_version.txt"));
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(run.report.source).isEqualTo("DSE 5.1");
        assertThat(run.messages("INSTALLED_RELEASE_UNKNOWN")).isEqualTo("no ds_version.txt in " + node.dseHome);

        // a DSE 6 system.local beside the big sstables its own upgrade left
        Path local = node.data.resolve("system").resolve("local-7ad54392bcdd35a684174e047860b377");
        Files.write(local.resolve("bb-900-bti-Data.db"), new byte[0]);
        assertThat(run(node).report.source).isEqualTo("DSE 6");
        Files.delete(local.resolve("bb-900-bti-Data.db"));

        // ds_version.txt names a DSE 6 release
        Files.writeString(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.8.65\n");
        assertThat(run(node).report.source).isEqualTo("DSE 6");

        // neither ds_version.txt nor a system.local sstable
        Files.delete(node.dseHome.resolve("ds_version.txt"));
        new File(local).deleteRecursive();
        assertThat(run(node).report.source).isEqualTo("DSE 6");

        Files.createDirectories(node.metadata.resolve("nodes"));
        Files.write(node.metadata.resolve("nodes").resolve("local"), new byte[0]);
        DsePreflightTest.Run dse6 = run(node);
        assertThat(dse6.report.source).isEqualTo("DSE 6");

        DsePreflightTest.Run misuse = run(node, "--jvm-options", node.conf.resolve("jvm.options").toString());
        assertThat(misuse.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(misuse.err).contains("--jvm-options applies to DSE 5.1 nodes only");
    }

    @Test
    public void theJvmOptionsDoNotApplyToThePaxosRollback() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        DsePreflightTest.Run run = DsePreflightTest.run(node.root.resolve("paxos.json"), "--paxos-rollback",
                                                        "--jvm-options", node.conf.resolve("jvm.options").toString());
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).contains("--jvm-options does not apply to --paxos-rollback");
    }

    /** The reports of DSE 5.1 nodes aggregate as DSE 6 ones do; a DSE 6 report beside them has another release. */
    @Test
    public void theReportsOfDse51NodesAggregate() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path reports = temporaryFolder.newFolder("reports").toPath();
        assertReady(DsePreflightTest.run(reports.resolve("node1.json"), node.args()));
        ClusterAggregate.AggregateReport aggregate = ClusterAggregate.aggregate(reports);
        // the two peers have no report
        assertThat(aggregate.findings).extracting(f -> f.code).containsExactly("MISSING_REPORT");

        DseNodeFixture dse6 = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        DsePreflightTest.run(reports.resolve("dse6.json"), dse6.args());
        List<Finding> mixed = new ArrayList<>(ClusterAggregate.aggregate(reports).findings);
        mixed.removeIf(f -> !f.code.equals("MIXED_RELEASES"));
        assertThat(mixed).hasSize(1);
        assertThat(mixed.get(0).severity).isEqualTo(Finding.Severity.BLOCKING);
        assertThat(mixed.get(0).message).startsWith("the nodes record release_version of different DSE lines: ")
                                        .contains("3.11.3.5151 on ");
    }

    /**
     * A flush of DSE 5.1 in progress, its transaction log listing a new sstable of system.peers: the sstable is not
     * read, in this JVM and through the launcher, in a JVM without the mode; the node's files stay as they are.
     */
    @Test
    public void aTransactionInProgressIsLeftOut() throws IOException
    {
        Assume.assumeTrue("needs /bin/sh", Files.isExecutable(Path.of("/bin/sh")));
        Dse51NodeFixture node = thriftOff();
        DseNodeFixture.SchemaRow other = row(InetAddress.getByName("127.0.51.12")).with("release_version",
                                                                                        "3.11.3.5150");
        // closed unfinished, the writer aborts its transaction
        try (SSTableTxnWriter ignored = node.startWriting("system", "peers", List.of("peer"), List.of(), other))
        {
            Path peers = node.data.resolve("system").resolve("peers-37f71aca7dc2383ba70672528af04d4f");
            try (Stream<Path> files = Files.list(peers))
            {
                assertThat(files.map(p -> p.getFileName().toString())).anyMatch(n -> n.endsWith(".log"));
            }
            Map<String, String> before = node.fingerprint();
            DsePreflightTest.Run run = assertReady(run(node));
            assertThat(run.report.findings).noneMatch(f -> List.of("MIXED_RELEASES", "TXN_LOG_UNREADABLE",
                                                                   "SSTABLE_WITHOUT_TOC").contains(f.code));

            Path json = temporaryFolder.getRoot().toPath().resolve("in-progress.json");
            List<String> command = new ArrayList<>(List.of("tools/bin/dsepreflight"));
            command.addAll(List.of(node.args("--json", json.toString())));
            ToolRunner.ToolResult tool = ToolRunner.invoke(command);
            assertThat(tool.getExitCode()).as("%s%s", tool.getStdout(), tool.getStderr())
                                          .isEqualTo(DsePreflight.EXIT_READY);
            NodeReport report = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json), NodeReport.class);
            assertThat(report.findings).noneMatch(f -> f.code.equals("MIXED_RELEASES"));
            assertThat(node.fingerprint()).isEqualTo(before);
        }
    }

    /**
     * An sstable whose serialization header names a non-frozen UDT column dropped on DSE 5.1 blocks: HCD 2.0 cannot
     * rewrite it in the DSE 5.1 mode. The header's type decides, whatever type the drop recorded last; a column of
     * that name added again is the table's. Once DSE 5.1 has rewritten the table, without the column, it doesn't block.
     */
    @Test
    public void anSSTableNamingADroppedNonFrozenUdtColumnBlocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path source = DseFixtures.dse51().tableDirectory(DseFixtures.dse51().userSSTables().resolve("test_ks"), "t");
        Path table = node.data.resolve("test_ks").resolve(source.getFileName().toString());
        Dse51NodeFixture.copyTree(source, table);
        List<String> columnsKey = List.of("table_name", "column_name");
        // as DSE 5.1 drops u addr and tp frozen<tuple<int, text>>: their column rows deleted, the drops recorded with
        // their types as a non-frozen tuple and a frozen one, which DSE 5.1 names in sstable headers without FrozenType
        node.deleteRows(SCHEMA, "columns", KEYSPACES_KEY, columnsKey,
                        row("test_ks", "t", "u"), row("test_ks", "t", "tp"));
        node.writeRows(SCHEMA, "dropped_columns", KEYSPACES_KEY, columnsKey,
                       row("test_ks", "t", "u").with("dropped_time", new Date()).with("type", "tuple<text, int>"),
                       row("test_ks", "t", "tp").with("dropped_time", new Date())
                                                .with("type", "frozen<tuple<int, text>>"));
        String message = "sstables whose serialization header names a dropped column of a type the DSE 5.1 mode does " +
                         "not write, a non-frozen UDT or a custom type, which HCD 2.0 cannot compact in that mode: " +
                         "test_ks.t: " + table.resolve("me-1-big-Data.db") + " (u)";
        assertThat(assertBlocked(run(node), "DROPPED_COLUMN_TYPE").messages("DROPPED_COLUMN_TYPE")).isEqualTo(message);
        // a header the tool may not read, unless the tests run as root
        Path statistics = table.resolve("me-1-big-Statistics.db");
        Files.setPosixFilePermissions(statistics, PosixFilePermissions.fromString("---------"));
        try
        {
            if (!Files.isReadable(statistics))
                assertThat(assertBlocked(run(node), "DROPPED_COLUMN_TYPE").messages("DROPPED_COLUMN_TYPE"))
                .startsWith(message.substring(0, message.length() - " (u)".length()) +
                            " (its serialization header cannot be read: AccessDeniedException: ");
        }
        finally
        {
            Files.setPosixFilePermissions(statistics, PosixFilePermissions.fromString("rw-r--r--"));
        }

        // as recorded by releases that write a dropped non-frozen UDT as a frozen tuple
        node.writeRows(SCHEMA, "dropped_columns", KEYSPACES_KEY, columnsKey,
                       row("test_ks", "t", "u").with("dropped_time", new Date())
                                               .with("type", "frozen<tuple<text, int>>"));
        assertThat(assertBlocked(run(node), "DROPPED_COLUMN_TYPE").messages("DROPPED_COLUMN_TYPE")).isEqualTo(message);
        // u added again as a blob, then dropped again: the drop records blob
        node.writeRows(SCHEMA, "dropped_columns", KEYSPACES_KEY, columnsKey,
                       row("test_ks", "t", "u").with("dropped_time", new Date()).with("type", "blob"));
        assertThat(assertBlocked(run(node), "DROPPED_COLUMN_TYPE").messages("DROPPED_COLUMN_TYPE")).isEqualTo(message);
        // u added again as it was
        writeColumn(node, "t", "u", "addr");
        assertThat(run(node).findings("DROPPED_COLUMN_TYPE")).isEmpty();

        // u dropped, and the table rewritten by DSE 5.1 without it (here an sstable of v only)
        node.deleteRows(SCHEMA, "columns", KEYSPACES_KEY, columnsKey, row("test_ks", "t", "u"));
        node.writeRows(m -> m.unbuild()
                             .removeRegularOrStaticColumn(ColumnIdentifier.getInterned("u", false))
                             .removeRegularOrStaticColumn(ColumnIdentifier.getInterned("tp", false))
                             .build(),
                       "test_ks", "t", List.of("id"), List.of("ck"), row(1, "rewritten").with("v", "x"));
        assertThat(assertBlocked(run(node), "DROPPED_COLUMN_TYPE").messages("DROPPED_COLUMN_TYPE")).isEqualTo(message);
        try (Stream<Path> files = Files.list(table))
        {
            for (Path file : files.collect(Collectors.toList()))
                if (file.getFileName().toString().startsWith("me-1-big-"))
                    Files.delete(file);
        }
        assertThat(run(node).findings("DROPPED_COLUMN_TYPE")).isEmpty();
    }

    /** A system.paxos sstable still encrypted by system_info_encryption blocks while the setting is off. */
    @Test
    public void systemInfoEncryptedSSTablesBlockWithTheSettingOff() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path source = DseFixtures.dse51().paxosSSTableDirectory();
        Path paxos = node.data.resolve("system").resolve(source.getFileName().toString());
        Dse51NodeFixture.copyTree(source, paxos);
        assertReady(run(node));

        encrypt(paxos.resolve("me-1-big-CompressionInfo.db"));
        DsePreflightTest.Run run = assertBlocked(run(node), "TDE_TABLE");
        assertThat(run.messages("TDE_TABLE"))
        .isEqualTo("sstables of the tables system_info_encryption encrypts, still encrypted or with a " +
                   "CompressionInfo.db that cannot be read, while the setting is off in dse.yaml: system.paxos: " +
                   paxos.resolve("me-1-big-CompressionInfo.db") + " (EncryptingLZ4Compressor)");

        // a table created before Cassandra 2.1 keeps its directory without an id
        Path withoutId = node.data.resolve("system").resolve("paxos");
        Files.move(paxos, withoutId);
        assertThat(assertBlocked(run(node), "TDE_TABLE").messages("TDE_TABLE"))
        .contains("system.paxos: " + withoutId.resolve("me-1-big-CompressionInfo.db") + " (EncryptingLZ4Compressor)");
    }

    /** Names a compressor of system_info_encryption at the start of a CompressionInfo.db, as DSE 5.1 writes it. */
    static void encrypt(Path compressionInfo) throws IOException
    {
        byte[] info = Files.readAllBytes(compressionInfo);
        int nameEnd = 2 + (((info[0] & 0xFF) << 8) | (info[1] & 0xFF));
        ByteArrayOutputStream encrypted = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(encrypted))
        {
            out.writeUTF("org.apache.cassandra.io.compress.EncryptingLZ4Compressor");
            out.write(info, nameEnd, info.length - nameEnd);
        }
        Files.write(compressionInfo, encrypted.toByteArray());
    }

    /**
     * Node 1's schema as DSE 5.1.51 left it: its two compact tables, its SASI index, its table restricted to rows, its
     * two views and the row of system_schema.tables a failed UNRESTRICT ROWS on a view left there, each blocking.
     */
    @Test
    public void theSchemaAsDseLeftItBlocks() throws IOException
    {
        Dse51NodeFixture node = schemaAsCaptured();
        Map<String, String> before = node.fingerprint();
        DsePreflightTest.Run run = assertBlocked(run(node), SchemaInspector.MATERIALIZED_VIEW);
        assertThat(node.fingerprint()).isEqualTo(before);
        assertThat(run.codes(Finding.Severity.BLOCKING))
        .containsExactlyInAnyOrder("COMPACT_STORAGE", "UNLOADABLE_CLASS", "ROW_LEVEL_ACCESS",
                                   SchemaInspector.MATERIALIZED_VIEW, "VIEW_TABLE_ROW");
        // DSE's own compact tables of the system keyspace are left out
        assertThat(run.messages("COMPACT_STORAGE"))
        .isEqualTo("tables with COMPACT STORAGE: test_ks.compact_dense (flags [dense]), test_ks.compact_static " +
                   "(flags [])");
        assertThat(run.messages("UNLOADABLE_CLASS")).startsWith("indexes of a class HCD 2.0 cannot load: " +
                                                                "test_ks.sasi_t.sasi_t_v (");
        assertThat(run.report.findings).filteredOn(f -> f.code.equals("ROW_LEVEL_ACCESS") &&
                                                        f.severity == Finding.Severity.BLOCKING)
                                       .extracting(f -> f.message)
                                       .containsExactly("tables restricted to rows by DSE row-level access control " +
                                                        "(DSE_RLACA): test_ks.rlac");
        assertThat(run.messages(SchemaInspector.MATERIALIZED_VIEW))
        .isEqualTo("materialized views: test_ks.rlac_by_v (base table test_ks.rlac), test_ks.wide_by_v (base table " +
                   "test_ks.wide)");
        assertThat(run.messages("VIEW_TABLE_ROW"))
        .isEqualTo("rows of system_schema.tables of a materialized view: test_ks.rlac_by_v (view test_ks.rlac_by_v)");
        // the row is not counted nor checked as a table
        assertThat(schemaSummary(run, "tables")).isEqualTo(userTableRows(node) - 1);
        assertThat(schemaSummary(run, "views")).isEqualTo(2);
        // DSE granted the proxy permissions on the roles it created to their creator
        assertThat(run.messages("PROXY_GRANT")).contains("role 'cassandra' on roles/reader: [PROXY.EXECUTE, " +
                                                         "PROXY.LOGIN]");
    }

    /**
     * A row of system_schema.tables with the id of a view, not its name, blocks too, and is still checked as a table:
     * rlac keeps its restriction to rows.
     */
    @Test
    public void aTableRowWithTheIdOfAViewBlocks() throws IOException
    {
        Dse51NodeFixture node = schemaAsCaptured();
        node.writeRows(SCHEMA, "views", KEYSPACES_KEY, List.of("view_name"),
                       row("test_ks", "rlac_by_id").with("id", Dse51Fixtures.RLAC_TABLE_ID)
                                                   .with("base_table_id", Dse51Fixtures.RLAC_TABLE_ID)
                                                   .with("base_table_name", "rlac"));
        DsePreflightTest.Run run = assertBlocked(run(node), "VIEW_TABLE_ROW");
        assertThat(run.messages("VIEW_TABLE_ROW"))
        .isEqualTo("rows of system_schema.tables of a materialized view: test_ks.rlac (view test_ks.rlac_by_id), " +
                   "test_ks.rlac_by_v (view test_ks.rlac_by_v)");
        assertBlocked(run, SchemaInspector.MATERIALIZED_VIEW);
        assertThat(run.report.findings).filteredOn(f -> f.code.equals("ROW_LEVEL_ACCESS") &&
                                                        f.severity == Finding.Severity.BLOCKING)
                                       .extracting(f -> f.message)
                                       .containsExactly("tables restricted to rows by DSE row-level access control " +
                                                        "(DSE_RLACA): test_ks.rlac");
        assertThat(schemaSummary(run, "tables")).isEqualTo(userTableRows(node) - 1);
    }

    /** The rows/ grants of system_auth.role_permissions block, which UNRESTRICT ROWS leaves. */
    @Test
    public void theRowGrantsBlock() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.writeRows("system_auth", "role_permissions", List.of("role"), List.of("resource"),
                       row("reader", "rows/EU/data/test_ks/rlac").with("permissions", Set.of("SELECT")));
        DsePreflightTest.Run run = assertBlocked(run(node), "ROW_LEVEL_ACCESS");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly("ROW_LEVEL_ACCESS");
        assertThat(run.report.findings).filteredOn(f -> f.code.equals("ROW_LEVEL_ACCESS") &&
                                                        f.severity == Finding.Severity.BLOCKING)
                                       .extracting(f -> f.message)
                                       .containsExactly("DSE row-level access control grants in " +
                                                        "system_auth.role_permissions: role 'reader' on " +
                                                        "rows/EU/data/test_ks/rlac: [SELECT]");
    }

    /**
     * The keyspaces of the DSE features of DSE 5.1: its Analytics and Search keyspaces, a graph (its three
     * keyspaces, the private one on LocalStrategy), a private graph keyspace on LocalStrategy alone, and the DSEFS
     * keyspace dse.yaml names; not two keyspaces of a graph without the third, nor three whose _pvt keyspace is of
     * another strategy, nor such a _pvt keyspace alone.
     */
    @Test
    public void theKeyspacesOfDse51FeaturesBlock() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.DSE_YAML, "dsefs_options:", "    keyspace_name: myfs");
        Map<String, String> local = Map.of("class", "org.apache.cassandra.locator.LocalStrategy");
        for (String keyspace : List.of("spark_system", "solr_admin", "dse_advrep", "myfs", "g", "g_system", "h",
                                       "h_system", "simple_pvt", "orders", "orders_system", "orders_pvt"))
            writeKeyspace(node, keyspace, SIMPLE_1);
        writeKeyspace(node, "g_pvt", local);
        writeKeyspace(node, "other_pvt", local);
        // no class: not LocalStrategy, and a keyspace HCD 2.0 cannot load
        writeKeyspace(node, "broken_pvt", Map.of("replication_factor", "1"));
        DsePreflightTest.Run run = assertBlocked(run(node), "NON_CORE_KEYSPACE");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("NON_CORE_KEYSPACE",
                                                                                   "GRAPH_KEYSPACE",
                                                                                   "UNLOADABLE_KEYSPACE");
        assertThat(run.messages("UNLOADABLE_KEYSPACE")).startsWith("keyspaces whose replication HCD 2.0 cannot " +
                                                                   "load: broken_pvt: ");
        assertThat(run.report.findings).filteredOn(f -> f.code.equals("NON_CORE_KEYSPACE"))
                                       .extracting(f -> f.message)
                                       .containsExactlyInAnyOrder("DSE Advanced Replication keyspaces: dse_advrep",
                                                                  "DSE Analytics and Search keyspaces: " +
                                                                  "solr_admin, spark_system",
                                                                  "DSE Analytics, DSEFS and CFS keyspaces: myfs");
        assertThat(run.messages("GRAPH_KEYSPACE"))
        .isEqualTo("DSE Graph keyspaces: g (with g_system and g_pvt), g_pvt (LocalStrategy), " +
                   "other_pvt (LocalStrategy)");
    }

    /** A search index, a custom index of a class HCD 2.0 cannot load, a SASI index; tables on removed classes. */
    @Test
    public void theIndexesAndTheCompactionsHcd20CannotLoadBlock() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.writeRows(SCHEMA, "indexes", KEYSPACES_KEY, List.of("table_name", "index_name"),
                       customIndex("search", "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex"),
                       customIndex("missing_index", "com.example.MissingIndex"),
                       customIndex("sasi", "org.apache.cassandra.index.sasi.SASIIndex"));
        writeTable(node, "dtcs", Map.of("class", "org.apache.cassandra.db.compaction.DateTieredCompactionStrategy"));
        writeTable(node, "tiered", Map.of("class", SchemaInspector.TIERED_COMPACTION_STRATEGY));
        DsePreflightTest.Run run = assertBlocked(run(node), "SEARCH_INDEX");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("SEARCH_INDEX", "UNLOADABLE_CLASS",
                                                                                   "TIERED_STORAGE");
        assertThat(run.messages("SEARCH_INDEX")).contains("test_ks.sasi_t.search (");
        assertThat(run.messages("UNLOADABLE_CLASS")).contains("test_ks.sasi_t.missing_index (")
                                                    .contains("test_ks.sasi_t.sasi (")
                                                    .contains("test_ks.dtcs: compaction class ");
        assertThat(run.messages("TIERED_STORAGE")).contains("test_ks.tiered");
    }

    /** DSE 5.1's in-memory tables and encrypted tables block, as on DSE 6. */
    @Test
    public void theInMemoryAndTheEncryptedTablesBlock() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        writeTable(node, "in_memory", Map.of("class", "org.apache.cassandra.db.compaction.MemoryOnlyStrategy"));
        writeTable(node, "secret", Map.of("class", "SizeTieredCompactionStrategy"));
        node.writeRows(SCHEMA, "tables", KEYSPACES_KEY, List.of("table_name"),
                       row("test_ks", "secret").with("compression",
                                                     Map.of("class", "org.apache.cassandra.io.compress." +
                                                                     "EncryptingLZ4Compressor",
                                                            "chunk_length_in_kb", "64")));
        DsePreflightTest.Run run = assertBlocked(run(node), "TDE_TABLE");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("TDE_TABLE", "UNLOADABLE_CLASS");
        assertThat(run.messages("TDE_TABLE")).contains("test_ks.secret (compression class org.apache.cassandra.io." +
                                                       "compress.EncryptingLZ4Compressor)");
        assertThat(run.messages("UNLOADABLE_CLASS")).contains("test_ks.in_memory: compaction class ");
    }

    /** An sstable of system_schema that cannot be read is no all-clear: the schema is unreadable, the node blocked. */
    @Test
    public void aDamagedSchemaSSTableBlocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path keyspaces = DseFixtures.dse51().tableDirectory(node.data.resolve(SCHEMA), "keyspaces");
        Path data;
        try (Stream<Path> files = Files.list(keyspaces))
        {
            data = files.filter(f -> f.getFileName().toString().endsWith("-big-Data.db")).findFirst().orElseThrow();
        }
        byte[] bytes = Files.readAllBytes(data);
        Files.write(data, Arrays.copyOf(bytes, bytes.length / 2));
        DsePreflightTest.Run run = assertBlocked(run(node), "UNREADABLE_SCHEMA");
        assertThat(run.messages("UNREADABLE_SCHEMA")).startsWith("cannot read system_schema.keyspaces (");
        assertThat(run.report.inputs).doesNotContainKey("schema");
    }

    /** DSE 5.1's geospatial and date range types load; a type DSE 5.1 does not read blocks, a vector as well. */
    @Test
    public void theColumnTypesAreChecked() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        for (String type : List.of("PointType", "LineStringType", "PolygonType", "DateRangeType"))
            writeColumn(node, "t", type.toLowerCase(), "'org.apache.cassandra.db.marshal." + type + '\'');
        assertReady(run(node));

        String custom = LegacyTimeUUIDType.class.getName();
        writeColumn(node, "t", "custom", '\'' + custom + '\'');
        writeColumn(node, "t", "v", "vector<float, 2>");
        DsePreflightTest.Run run = assertBlocked(run(node), SchemaInspector.COLUMN_TYPE);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.COLUMN_TYPE);
        assertThat(run.messages(SchemaInspector.COLUMN_TYPE))
        .isEqualTo("columns of a type DSE 5.1 does not read: test_ks.t.custom (" + custom + "), test_ks.t.v (" +
                   Dse51ColumnTypes.unreadable(VectorType.getInstance(FloatType.instance, 2)) + ')');
        assertThat(run.findings(SchemaInspector.VECTOR_COLUMN)).isEmpty();

        // a type HCD 2.0 does not have makes the table one it cannot load
        writeColumn(node, "t", "bad", "'org.apache.cassandra.db.marshal.NoSuchType'");
        assertThat(assertBlocked(run(node), "UNLOADABLE_TABLE").messages("UNLOADABLE_TABLE"))
        .startsWith("tables HCD 2.0 cannot load: test_ks.t: ");
    }

    /** The LOCAL_QUORUM of system_auth is checked against the data centers of system.local and system.peers. */
    @Test
    public void theReplicationOfSystemAuthIsChecked() throws IOException
    {
        // the node as it ran, in one data center of three nodes
        Dse51NodeFixture node = thriftOff();
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // a peer in a second data center, where system_auth has no replica
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       row(InetAddress.getByName("127.0.51.14")).with("data_center", "DC2")
                                                                .with("rack", "rack1")
                                                                .with("host_id", UUID.randomUUID())
                                                                .with("release_version", Dse51Fixtures.RELEASE_VERSION)
                                                                .with("dse_version", Dse51Fixtures.DSE_VERSION));
        DsePreflightTest.Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).contains("DC2");
    }
}
