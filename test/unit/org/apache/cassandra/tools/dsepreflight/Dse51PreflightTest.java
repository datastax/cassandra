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
import java.util.ArrayList;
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
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.TimeUUID;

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
public class Dse51PreflightTest
{
    private static final String SCRATCH_PREFIX = "dsepreflight-";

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

    private Dse51NodeFixture node() throws IOException
    {
        return Dse51NodeFixture.create(temporaryFolder.newFolder().toPath());
    }

    private Dse51NodeFixture node(boolean running, Path systemTables) throws IOException
    {
        return Dse51NodeFixture.create(temporaryFolder.newFolder().toPath(), running, systemTables);
    }

    /** The node as it ran, with Thrift turned off in its cassandra.yaml. */
    private Dse51NodeFixture thriftOff() throws IOException
    {
        Dse51NodeFixture node = node();
        node.replace(NodeLayout.CASSANDRA_YAML, "start_rpc: true", "start_rpc: false");
        return node;
    }

    /** The scratch directories of the big sstable reads in the temporary directory. */
    private static Set<String> scratchDirectories() throws IOException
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
        assertThat(warnings).containsExactlyInAnyOrder("ROW_LEVEL_ACCESS", "SNITCH", "PENDING_HINTS",
                                                       "AUTH_CONFIG_CHANGE");
        assertThat(run.findings("NO_PEERS")).isEmpty();
        assertThat(run.findings("NODESYNC")).isEmpty();
        assertThat(run.findings("INTERNODE_TLS")).isEmpty();
        assertThat(run.messages("SNITCH")).contains("target GossipingPropertyFileSnitch with dc=Cassandra, rack=rack1");
        // the hints file node 1 wrote for node 3
        assertThat(run.messages("PENDING_HINTS"))
        .contains(Dse51Fixtures.HOST_IDS.get(2) + " (127.0.51.13, DSE): 1 file(s)");
        assertThat(report.inputs.get("commitlog_segments_by_version")).isEqualTo(Map.of("6", 1));
        assertThat(run.messages("SSTABLES_ONLY")).startsWith("system.local and system.peers are read");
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

    @Test
    public void anotherReleaseBlocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        node.writeRows("system", "local", List.of("key"), List.of(),
                       row("local").with("release_version", "3.11.3.5150").with("dse_version", "5.1.50"));
        DsePreflightTest.Run run = assertBlocked(run(node), "DSE_RELEASE");
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("system.local records the release 3.11.3.5150 and " +
                                                          "dse_version 5.1.50, not DSE 5.1.51");
        assertThat(run.report.storageCompatibilityMode).isNull();
        assertBlocked(run, "INSTALLED_RELEASE_MISMATCH");

        assertThat(NodeInspector.isDse51551("3.11.3.5151", "5.1.51")).isTrue();
        assertThat(NodeInspector.isDse51551(null, "5.1.51")).isTrue();
        assertThat(NodeInspector.isDse51551("3.11.3.5151", null)).isTrue();
        assertThat(NodeInspector.isDse51551(null, null)).isFalse();
        assertThat(NodeInspector.isDse51551("3.11.3.5151", "5.1.50")).isFalse();
        assertThat(NodeInspector.isDse51551("4.0.0.6926", "6.9.26")).isFalse();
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
                       row(InetAddress.getByName("127.0.51.17")).with("release_version", Dse51Fixtures.RELEASE_VERSION)
                                                                .with("workloads", Set.of("Search")));
        DsePreflightTest.Run run = assertBlocked(run(node), "MIXED_RELEASES");
        assertThat(run.messages("MIXED_RELEASES"))
        .isEqualTo("this node runs 3.11.3.5151, peers (system.peers) 127.0.51.12 3.11.3.5150 (DSE 5.1.50), " +
                   "127.0.51.15 (DSE 5.1.50)");
        assertThat(run.messages("PEER_RELEASE_UNKNOWN")).endsWith(": 127.0.51.16");
        assertThat(run.messages("NON_CORE_WORKLOAD"))
        .isEqualTo("peer 127.0.51.17 (system.peers) records DSE workloads other than Cassandra: workloads [Search]");
        assertThat(run.messages("PEER_RELEASE"))
        .isEqualTo("peers recorded with a release that is neither DSE 5.1 nor HCD 2.0: 127.0.51.13 (release " +
                   "4.0.0.6926)");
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
        Path table = node.data.resolve("system_auth").resolve("role_permissions-3afbe79f219431a7add7f5ab90d8ec9c");
        Files.write(table.resolve("mc-800-big-Data.db"), new byte[0]);
        Map<String, String> before = node.fingerprint();
        DsePreflightTest.Run run = assertBlocked(run(node), "SSTABLE_FORMAT");
        assertThat(node.fingerprint()).isEqualTo(before);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("SSTABLE_FORMAT",
                                                                                 "SSTABLE_WITHOUT_TOC");
        assertThat(run.messages("SSTABLE_FORMAT"))
        .isEqualTo(NodeInspector.OLDER_BIG + ": system_auth.role_permissions: 1 (mc-800-big-Data.db)");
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
        Dse51NodeFixture node = thriftOff();
        node.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9142");
        DsePreflightTest.Run run = assertBlocked(run(node), "NATIVE_PORTS");
        assertThat(run.messages("NATIVE_PORTS"))
        .isEqualTo("DSE's cassandra.yaml sets native_transport_port 9042 and native_transport_port_ssl 9142");

        Dse51NodeFixture same = thriftOff();
        same.append(NodeLayout.CASSANDRA_YAML, "native_transport_port_ssl: 9042");
        assertThat(assertReady(run(same)).findings("NATIVE_PORTS")).isEmpty();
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
        assertThat(run.messages("PENDING_HINTS"))
        .contains("DSE hints files for host ids neither in system.local nor in system.peers: " + unknown +
                  ": 1 file(s)");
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
        assertThat(ClusterAggregate.aggregate(reports).findings).extracting(f -> f.code).contains("MIXED_RELEASES");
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

    /**
     * An encrypted system.paxos sstable a committed rewrite replaced, still on disk next to its plain replacement, is
     * not checked.
     */
    @Test
    public void anEncryptedSSTableACommittedRewriteReplacedIsLeftOut() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path source = DseFixtures.dse51().paxosSSTableDirectory();
        Path paxos = node.data.resolve("system").resolve(source.getFileName().toString());
        Dse51NodeFixture.copyTree(source, paxos);
        List<Path> replaced;
        try (Stream<Path> files = Files.list(paxos))
        {
            replaced = files.filter(f -> f.getFileName().toString().startsWith("me-1-big-")).collect(Collectors.toList());
        }
        for (Path file : replaced)
            Files.copy(file, paxos.resolve(file.getFileName().toString().replace("me-1-big-", "me-2-big-")));
        encrypt(paxos.resolve("me-1-big-CompressionInfo.db"));
        assertBlocked(run(node), "TDE_TABLE");

        long updateTime = 0;
        for (Path file : replaced)
            updateTime = Math.max(updateTime, Files.getLastModifiedTime(file).toMillis());
        // a committed rewrite as DSE 5.1 logs it: the update time of the remove record is its sstable's newest file
        List<String> records = List.of(logRecord("ADD", paxos.resolve("me-2-big").toString(), 0, replaced.size()),
                                       logRecord("REMOVE", paxos.resolve("me-1-big").toString(), updateTime,
                                                 replaced.size()),
                                       "COMMIT:[,0,0][2613697770]");
        Files.write(paxos.resolve("me_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log"), records);
        DsePreflightTest.Run run = assertReady(run(node));
        assertThat(run.findings("TDE_TABLE")).isEmpty();
        assertThat(run.findings("TXN_LOG_INVALID")).isEmpty();
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();
    }

    /** A record of a transaction log, with its checksum. */
    private static String logRecord(String type, String path, long updateTime, int numFiles)
    {
        CRC32 crc = new CRC32();
        crc.update(path.getBytes(StandardCharsets.UTF_8));
        crc.update(type.getBytes(StandardCharsets.UTF_8));
        FBUtilities.updateChecksumInt(crc, (int) updateTime);
        FBUtilities.updateChecksumInt(crc, (int) (updateTime >>> 32));
        FBUtilities.updateChecksumInt(crc, numFiles);
        return type + ":[" + path + ',' + updateTime + ',' + numFiles + "][" + (crc.getValue() & Long.MAX_VALUE) + ']';
    }

    /** Names a compressor of system_info_encryption at the start of a CompressionInfo.db, as DSE 5.1 writes it. */
    private static void encrypt(Path compressionInfo) throws IOException
    {
        byte[] info = Files.readAllBytes(compressionInfo);
        int nameEnd = 2 + (((info[0] & 0xFF) << 8) | (info[1] & 0xFF));
        ByteArrayOutputStream encrypted = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(encrypted))
        {
            out.writeUTF("EncryptingLZ4Compressor");
            out.write(info, nameEnd, info.length - nameEnd);
        }
        Files.write(compressionInfo, encrypted.toByteArray());
    }

    /**
     * A transaction log whose records fail verification blocks, one that cannot be read warns; the sstables of their
     * table directory are not checked for a TOC.txt.
     */
    @Test
    public void aTransactionLogThatFailsVerificationBlocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        Path table = node.data.resolve("system_auth").resolve("role_permissions-3afbe79f219431a7add7f5ab90d8ec9c");
        String log = "me_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log";
        Files.write(table.resolve(log), "not a record\nanother invalid record\n".getBytes(StandardCharsets.UTF_8));
        Files.write(table.resolve("me-800-big-Data.db"), new byte[0]);
        DsePreflightTest.Run run = assertBlocked(run(node), "TXN_LOG_INVALID");
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly("TXN_LOG_INVALID");
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();
        assertThat(run.messages("TXN_LOG_INVALID")).contains(table + " (" + log + ": Failed to parse [not a record]");

        // a log of an operation this build does not know, next to a compatible sstable without TOC.txt
        Dse51NodeFixture unknown = thriftOff();
        Path unknownTable = unknown.data.resolve("system_auth")
                                       .resolve("role_permissions-3afbe79f219431a7add7f5ab90d8ec9c");
        Files.write(unknownTable.resolve("me_txn_dsenodesync_" + TimeUUID.Generator.nextTimeUUID() + ".log"),
                    "ADD:[x,0,1][2]\n".getBytes(StandardCharsets.UTF_8));
        Files.write(unknownTable.resolve("me-800-big-Data.db"), new byte[0]);
        DsePreflightTest.Run unknownRun = assertReady(run(unknown));
        assertThat(unknownRun.messages("TXN_LOG_UNREADABLE")).contains(unknownTable.toString());
        assertThat(unknownRun.findings("SSTABLE_WITHOUT_TOC")).isEmpty();
    }
}
