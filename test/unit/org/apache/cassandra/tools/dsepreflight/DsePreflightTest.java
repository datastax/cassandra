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
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.hints.HintsDescriptorBytes;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.row;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.section;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The preflight inspection run through its command line ({@link DsePreflight#run}) on a DSE 6.8.65 node laid out from
 * the fixtures ({@link DseNodeFixture}): the node as DSE left it is ready to upgrade, and each forbidden feature added to
 * a copy of it makes the tool exit with a blocking finding naming it. The JSON report written with {@code --json} is
 * what the assertions read.
 */
public class DsePreflightTest
{
    private static final List<String> KEYSPACES_KEY = List.of("keyspace_name");
    private static final List<String> TABLES_KEY = List.of("table_name");
    private static final List<String> COLUMNS_KEY = List.of("table_name", "column_name");
    private static final List<String> INDEXES_KEY = List.of("table_name", "index_name");
    private static final List<String> FUNCTIONS_KEY = List.of("function_name", "argument_types");
    private static final List<String> ROLE_KEY = List.of("role");
    private static final List<String> RESOURCE_KEY = List.of("resource");
    private static final String SIMPLE_STRATEGY = "org.apache.cassandra.locator.SimpleStrategy";
    private static final String NETWORK_TOPOLOGY_STRATEGY = "org.apache.cassandra.locator.NetworkTopologyStrategy";
    /**
     * Why the nodes counted are a lower bound, when nodes/local is missing, a nodes file cannot be read, or nodes/peers is
     * being rewritten.
     */
    private static final String NODES_FILES_NOT_READ = "nodes/local is missing, or nodes/local or nodes/peers could not be read, or nodes/peers " +
                                                       "was being rewritten by DSE, and the data centers of the nodes are not all known";
    /** The UNREADABLE_INPUT of a nodes/peers.old left in the nodes directory. */
    private static final String PEERS_OLD_LEFT = "cannot read nodes/peers: a nodes/peers.old is left, which DSE puts back in place of nodes/peers " +
                                                 "at its next start (DSE is rewriting the file, or was interrupted while it did), so the peers of " +
                                                 "this node are not known; the releases and workloads of the peers cannot be checked";
    /** What every KEYSPACE_REPLICATION message says after what HCD 2.0 does with the keyspace. */
    private static final String KEYSPACE_REPLICATION_NOT_BLOCKING = ", so this does not stop the upgrade";
    /** What a KEYSPACE_REPLICATION message says after SimpleStrategy over several data centers, before the keyspace. */
    private static final String NO_REPLICA_OF_PART = ", so a data center of the nodes may hold no replica of part of ";
    /** The start of the PENDING_HINTS info when nodes/local or nodes/peers could not be read or trusted. */
    private static final String HINTS_NOT_CHECKED = "DSE hints files for host ids not checked against nodes/local and nodes/peers, which could " +
                                                    "not both be read and trusted: ";
    /** The end of the PENDING_HINTS info when nodes/local or nodes/peers could not be read or trusted. */
    private static final String HINTS_NOT_CHECKED_END = "; some may be pending for live DSE peers: this tool checks them once it reads both";
    /** What HCD 2.0 does with system_traces, as KEYSPACE_REPLICATION says it. */
    private static final String TRACES_USE = "HCD 2.0 writes the traces of queries to system_traces at ANY (and, once repairs are allowed again " +
                                             "after the upgrade, those of repairs, which it reads back at ONE)";
    /** What HCD 2.0 does with system_distributed, as KEYSPACE_REPLICATION says it. */
    private static final String DISTRIBUTED_USE = "HCD 2.0 writes the repair history to system_distributed at ANY, " +
                                                  "once repairs are allowed again after the upgrade";
    /** How a KEYSPACE_REPLICATION message ends outside the mixed phase. */
    private static final String KEYSPACE_REPLICATION_RECOMMENDED = "; replicas in every data center, 3 (or as many as its nodes if fewer) recommended, " +
                                                                   "keep it available in each";
    /** Why SYSTEM_AUTH_REPLICATION matters, in each of its messages. */
    private static final String AUTH_REPLICATION_READ = "; an upgraded node reads DSE's access controls from system_auth at LOCAL_QUORUM (HCD " +
                                                        "2.0's default auth_read_consistency_level) when it starts and refuses to start " +
                                                        "when it cannot";
    /** How a blocking SYSTEM_AUTH_REPLICATION message ends, the data centers of every node known. */
    private static final String AUTH_REPLICATION_BLOCKING = AUTH_REPLICATION_READ + ", so every data center of nodes/local and nodes/peers " +
                                                            "needs replicas of system_auth (with several data centers, NetworkTopologyStrategy " +
                                                            "listing each), no more in a data center than its nodes can make a LOCAL_QUORUM " +
                                                            "of, or an upgraded node there cannot start, even with every node up";
    /**
     * How a warning SYSTEM_AUTH_REPLICATION message ends when a data center has too few replicas, outside the mixed
     * phase.
     */
    private static final String AUTH_REPLICATION_SHORT = AUTH_REPLICATION_READ + "; more replicas (3, or up to the nodes of the data center) let " +
                                                         "the upgrade go on while a node is down";
    /**
     * How a warning SYSTEM_AUTH_REPLICATION message ends when a data center has too many replicas, outside the mixed
     * phase.
     */
    private static final String AUTH_REPLICATION_ABOVE = AUTH_REPLICATION_READ + "; as many replicas as the nodes of the data center let the " +
                                                         "upgrade go on while a node is down";
    /** What the problems and shortfalls of EverywhereStrategy say of its replicas. */
    private static final String EVERYWHERE = "(EverywhereStrategy: LOCAL_QUORUM counts the replicas of the whole ring)";
    /** The message of TDE_TABLE for system_info_encryption enabled in dse.yaml. */
    private static final String SYSTEM_INFO_ENCRYPTION_MESSAGE = "system_info_encryption.enabled is true in dse.yaml";
    /**
     * An id of the project's plan an operator cannot look up, which no text of the tool may hold: a decision
     * ("decision" or "decisions" and a number with optional letters), a collection answer or question (A or Q and two
     * or three digits, an answer with an optional dotted part), a proposed runbook change (R and digits, or R- and a
     * letter) or a local run (L and two digits).
     */
    private static final Pattern PLAN_DECISION_ID = Pattern.compile("(?i:\\bdecisions? [0-9]+[a-z]*\\b)|\\b(A[0-9]{2,3}(\\.[0-9]+)?|Q[0-9]{2,3}|R[0-9]+|R-[a-z]|L[0-9]{2})\\b");
    /** An absolute path, as the texts quote the node's directories and files: a slash at the start of a word. */
    private static final Pattern MACHINE_PATH = Pattern.compile("(?<=^|[\\s(\"'=:])(/[^/\\s\"',;:()\\[\\]]+)+/?");
    /** This machine's host name as the tool records it, as a whole name; null when the tool records none or "unknown". */
    private static final Pattern HOST_NAME = hostNamePattern(DsePreflight.hostname());

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    /** The directory of the table lab.wide of the fixtures. */
    private static final String WIDE = "wide-a6472ef0b80b11f1acb39d12a1a4d70a";

    @BeforeClass
    public static void initialise()
    {
        // the sstables the tests add next to DSE's are written in DSE 6's trie version, as an upgraded node writes them
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "bb"))
        {
            DatabaseDescriptor.clientInitialization();
            assertThat(BtiFormat.getInstance().getLatestVersion().version).isEqualTo("bb");
        }
    }

    /** One run of the tool. */
    static final class Run
    {
        final int exitCode;
        final String out;
        final String err;
        final NodeReport report;

        Run(int exitCode, String out, String err, NodeReport report)
        {
            this.exitCode = exitCode;
            this.out = out;
            this.err = err;
            this.report = report;
        }

        Set<String> codes(Finding.Severity severity)
        {
            return report.findings.stream().filter(f -> f.severity == severity).map(f -> f.code).collect(Collectors.toSet());
        }

        List<Finding> findings(String code)
        {
            return report.findings.stream().filter(f -> f.code.equals(code)).collect(Collectors.toList());
        }

        String messages(String code)
        {
            return findings(code).stream().map(f -> f.message).collect(Collectors.joining("\n"));
        }
    }

    private static Run run(Path json, String... args) throws IOException
    {
        List<String> all = new ArrayList<>(Arrays.asList(args));
        all.add("--json");
        all.add(json.toString());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(out, true, StandardCharsets.UTF_8);
             PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(all.toArray(new String[0]), outStream, errStream);
        }
        byte[] bytes = Files.exists(json) ? Files.readAllBytes(json) : null;
        if (bytes != null)
            assertNoPlanDecisionIds(new String(bytes, StandardCharsets.UTF_8));
        NodeReport report = bytes == null ? null : JsonUtils.JSON_OBJECT_MAPPER.readValue(bytes, NodeReport.class);
        Run run = new Run(exitCode, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8), report);
        assertNoPlanDecisionIds(run);
        return run;
    }

    private Run run(DseNodeFixture node, String... extra) throws IOException
    {
        return run(temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json"), node.args(extra));
    }

    private DseNodeFixture node() throws IOException
    {
        return DseNodeFixture.create(temporaryFolder.newFolder().toPath());
    }

    private static Run assertBlocked(Run run, String code)
    {
        assertThat(run.exitCode).as("exit code; output:\n%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.result).isEqualTo(NodeReport.BLOCKED);
        assertThat(run.codes(Finding.Severity.BLOCKING)).as("blocking findings; output:\n%s", run.out).contains(code);
        assertThat(run.out).contains("Result: BLOCKED").contains('[' + code + ']');
        return run;
    }

    private static Run assertReady(Run run)
    {
        assertThat(run.exitCode).as("exit code; output:\n%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.report.result).isEqualTo(NodeReport.READY);
        assertThat(run.codes(Finding.Severity.BLOCKING)).isEmpty();
        return run;
    }

    /** The texts the tool prints never hold an id of the project's plan. */
    private static void assertNoPlanDecisionIds(Run run)
    {
        assertNoPlanDecisionIds(run.out, run.err);
        if (run.report == null)
            return;
        for (Finding finding : run.report.findings)
            assertNoPlanDecisionIds(finding.message);
    }

    private static Pattern hostNamePattern(String hostname)
    {
        if (hostname.isBlank() || "unknown".equals(hostname))
            return null;
        return Pattern.compile("(?<![\\w.-])" + Pattern.quote(hostname) + "(?![\\w.-])");
    }

    /**
     * What a run of the tool printed or wrote (its output, its error output, its JSON) holds no id of the plan; the
     * paths and this machine's host name, which the texts quote and which are not the tool's words, are left out.
     */
    private static void assertNoPlanDecisionIds(String... texts)
    {
        for (String text : texts)
        {
            String own = MACHINE_PATH.matcher(text).replaceAll("<path>");
            if (HOST_NAME != null)
                own = HOST_NAME.matcher(own).replaceAll("<host>");
            assertThat(own).doesNotContainPattern(PLAN_DECISION_ID);
        }
    }

    @Test
    public void noTextOfTheToolHoldsAPlanDecisionId() throws IOException
    {
        // the string literals of the tool's sources, comments left out: the texts of findings no test reaches included;
        // each literal on its own, so an id split across two literals of one text would escape (the runs above see it),
        // and a char literal holding a quote ('"') pairs with the next quote of its line (harmless: it only adds text)
        Pattern literal = Pattern.compile("\"(?:[^\"\\\\]|\\\\.)*\"");
        List<String> found = new ArrayList<>();
        int literals = 0;
        Path tool = Path.of("tools", "dsepreflight", "src", "org", "apache", "cassandra", "tools", "dsepreflight");
        try (Stream<Path> sources = Files.list(tool))
        {
            for (Path source : sources.filter(p -> p.toString().endsWith(".java")).sorted().collect(Collectors.toList()))
            {
                List<String> lines = Files.readAllLines(source, StandardCharsets.UTF_8);
                for (int i = 0; i < lines.size(); i++)
                {
                    String line = lines.get(i).trim();
                    if (line.startsWith("*") || line.startsWith("/*") || line.startsWith("//"))
                        continue;
                    Matcher matcher = literal.matcher(line);
                    while (matcher.find())
                    {
                        literals++;
                        if (PLAN_DECISION_ID.matcher(matcher.group()).find())
                            found.add(source.getFileName() + ":" + (i + 1) + ": " + matcher.group());
                    }
                }
            }
        }
        assertThat(literals).isGreaterThan(500);
        assertThat(found).isEmpty();
    }

    // ---- the nodes as DSE left them ----

    @Test
    public void theDse6865FixtureNodeIsReadyAndLeftUntouched() throws IOException
    {
        DseNodeFixture node = node();
        Map<String, String> before = node.fingerprint();
        Path json = temporaryFolder.getRoot().toPath().resolve("fixture-report.json");
        Run run = assertReady(run(json, node.args()));
        assertThat(node.fingerprint()).as("the tool wrote to the node's files").isEqualTo(before);
        JsonNode tree = JsonUtils.JSON_OBJECT_MAPPER.readTree(Files.readAllBytes(json));
        assertThat(tree.has("upgrade_path") || tree.has("live")).isFalse();
        assertThat(tree.get("storage_compatibility_mode").asText()).isEqualTo("DSE_6_8");
        assertThat(tree.get("findings")).allMatch(finding -> !finding.has("remedy"));
        assertThat(tree.get("node").has("storage_port") && tree.get("node").has("ssl_storage_port") &&
                   tree.get("node").has("internode_encryption")).isTrue();

        NodeReport report = run.report;
        assertThat(report.tool).isEqualTo(NodeReport.TOOL);
        assertThat(tree.get("format_version").asInt()).isEqualTo(2);
        assertThat(report.node.releaseVersion).isEqualTo(DseVersion.DSE_6_8_65.releaseVersion);
        assertThat(report.node.dseVersion).isEqualTo("6.8.65");
        assertThat(report.node.installedDseVersion).isEqualTo("6.8.65-4a7b9eb");
        assertThat(report.node.clusterName).isEqualTo("dse-lab");
        assertThat(report.node.dataCenter).isEqualTo("dc1");
        assertThat(report.node.hostId).isNotNull();
        assertThat(report.peers).hasSize(2).allMatch(p -> !p.upgraded && DseVersion.DSE_6_8_65.releaseVersion.equals(p.releaseVersion));
        assertThat(report.storageCompatibilityMode).isEqualTo("DSE_6_8");
        assertThat(report.node.storagePort).isEqualTo("7000");
        assertThat(report.node.sslStoragePort).isEqualTo("7001");
        assertThat(report.node.internodeEncryption).isEqualTo("none");
        // LOW_DISK_SPACE depends on the file system of the temporary directory, so it is not asserted either way
        assertThat(run.codes(Finding.Severity.WARNING)).contains("AUTH_CONFIG_CHANGE")
                                                       .doesNotContain("NODESYNC", "SNITCH", "IDENTITY_MISMATCH", "PENDING_HINTS");
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE 6.8.65 is accepted");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("PROXY_GRANT")
                                                       .doesNotContain("LONE_WRITE_GRANT", "DSE_ONLY_PERMISSION", "DSE_ONLY_RESOURCE", "DELEGATION",
                                                                       "NO_ROLE_PERMISSIONS", "TRIGGER");
        assertThat(report.accessControls.authorizationEnabled).isTrue();
        assertThat(report.accessControls.rolePermissionsRows).isEqualTo(25);
        assertThat(run.messages("PROXY_GRANT")).contains("role 'cassandra' on roles/dseadmin: [PROXY.EXECUTE, PROXY.LOGIN]");
        assertThat(run.messages("AUTH_REPLICA")).contains("read from this node's replica (25 rows)");
        @SuppressWarnings("unchecked")
        Map<String, Object> schema = (Map<String, Object>) report.inputs.get("schema");
        assertThat((Integer) schema.get("keyspaces")).isGreaterThan(10);
        // the fixture node's view is dropped, its rows of system_schema.columns left behind are not read
        assertThat(schema).containsEntry("views", 0).doesNotContainKey("role_permissions_rows");
        // the lab cluster the schema was taken from replicates system_auth in its one data center, on its three nodes
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat((List<String>) schema.get("keyspace_names")).contains("lab", "solr_admin", "dse_leases", "dse_system", "system_auth");
        assertThat(run.out).contains("Result: READY").contains("storage_compatibility_mode to set: DSE_6_8")
                           .contains("DSE release: DSE 6.8.65 (release 4.0.0.6865, installation 6.8.65-4a7b9eb)");
    }

    @Test
    public void aPeerAlreadyUpgradedIsReportedNotRefused() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        Run run = assertReady(run(node));
        assertThat(run.report.node.broadcastAddress).isEqualTo("192.168.57.12");
        assertThat(run.report.peers).anyMatch(p -> p.upgraded && "192.168.57.13".equals(p.address) && "5.0.7.0-SNAPSHOT".equals(p.releaseVersion));
        assertThat(run.messages("UPGRADED_PEERS")).contains("192.168.57.13 (release 5.0.7.0-SNAPSHOT)");
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("MIXED_RELEASES");
    }

    @Test
    public void aDse6926NodePinsSaiVersionCa() throws IOException
    {
        Path nodes = Files.createDirectories(temporaryFolder.newFolder().toPath().resolve("nodes"));
        Files.copy(DseFixtures.nodesLocal(DseVersion.DSE_6_9_26), nodes.resolve("local"));
        Files.copy(DseFixtures.nodesPeers(DseVersion.DSE_6_9_26), nodes.resolve("peers"));
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), nodes);
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        // the schema fixture (from the 6.8.65 lab node) replicates system_auth in dc1; the 6.9.26 nodes files put both nodes in Cassandra
        writeAuthReplication(node, networkTopologyStrategy("Cassandra", "2"));
        Run run = assertReady(run(node));
        assertThat(run.report.node.releaseVersion).isEqualTo(DseVersion.DSE_6_9_26.releaseVersion);
        assertThat(run.report.storageCompatibilityMode).isEqualTo("DSE_6_9");
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE 6.9.26 is accepted");
        // that node ran in another cluster, which the configuration of the 6.8.65 node does not describe
        assertThat(run.messages("IDENTITY_MISMATCH")).contains("Test Cluster");
    }

    @Test
    public void theKeyspacesDse6926CreatesAreNoTrace() throws IOException
    {
        DseNodeFixture node = node();
        Pattern keyspace = Pattern.compile("CREATE KEYSPACE (\\w+) WITH replication = \\{'class': '(\\w+)'([^}]*)\\}");
        Matcher matcher = keyspace.matcher(new String(Files.readAllBytes(DseFixtures.describeSchema(DseVersion.DSE_6_9_26)), StandardCharsets.UTF_8));
        List<DseNodeFixture.SchemaRow> rows = new ArrayList<>();
        Pattern option = Pattern.compile("'(\\w+)': '([^']*)'");
        while (matcher.find())
        {
            Map<String, String> replication = new LinkedHashMap<>();
            replication.put("class", "org.apache.cassandra.locator." + matcher.group(2));
            Matcher options = option.matcher(matcher.group(3));
            while (options.find())
                replication.put(options.group(1), options.group(2));
            rows.add(row(matcher.group(1)).with("durable_writes", true).with("replication", replication));
        }
        assertThat(rows).extracting(r -> r.partitionKey[0]).contains("solr_admin", "dse_leases", "dse_system_local", "dse_insights", "system_backups");
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), rows.toArray(new DseNodeFixture.SchemaRow[0]));
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), row("preflight_sentinel").with("durable_writes", true).with("replication", simpleStrategy()));
        // DSE's default replication of system_auth, SimpleStrategy with one replica, is a warning in the data center of
        // 3 nodes
        Run run = assertReady(run(node));
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '1'}: " +
                                                                      "dc1 has 1 replica and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_SHORT);
        @SuppressWarnings("unchecked")
        List<String> names = (List<String>) ((Map<String, Object>) run.report.inputs.get("schema")).get("keyspace_names");
        assertThat(names).contains("preflight_sentinel").containsAll(rows.stream().map(r -> (String) r.partitionKey[0]).collect(Collectors.toList()));
    }

    // ---- workloads ----

    @Test
    public void aSearchWorkloadOfThisNodeBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editLocal(local -> local.put("workloads", List.of("Search", "Cassandra")));
        Run run = assertBlocked(run(node), "NON_CORE_WORKLOAD");
        assertThat(run.messages("NON_CORE_WORKLOAD")).contains("this node (nodes/local)").contains("workloads [Search, Cassandra]");
    }

    @Test
    public void aGraphPeerBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(0).put("graph", true));
        Run run = assertBlocked(run(node), "NON_CORE_WORKLOAD");
        assertThat(run.messages("NON_CORE_WORKLOAD")).contains("(nodes/peers)").contains("graph true");
    }

    @Test
    public void theUnknownWorkloadIsNoTrace() throws IOException
    {
        DseNodeFixture node = node();
        node.editLocal(local -> {
            local.put("workloads", List.of("Unknown"));
            local.put("workload", "Unknown");
        });
        node.editPeers(peers -> peers.forEach(peer -> peer.put("workloads", List.of("Unknown"))));
        Run run = assertReady(run(node));
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("NON_CORE_WORKLOAD");
    }

    // ---- DSE Search, Graph, Analytics, DSEFS, Advanced Replication ----

    @Test
    public void aSearchIndexBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       row("lab", "wide", "wide_solr").with("kind", "CUSTOM")
                                                      .with("options", Map.of("class_name", "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex", "target", "v")));
        Run run = assertBlocked(run(node), "SEARCH_INDEX");
        assertThat(run.messages("SEARCH_INDEX")).contains("lab.wide.wide_solr (com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex)");
        assertThat(run.findings("UNLOADABLE_CLASS")).isEmpty();
    }

    @Test
    public void aSolrDataDirectoryBlocks() throws IOException
    {
        DseNodeFixture node = node();
        Files.createDirectories(node.data.resolve("solr.data").resolve("lab.wide"));
        Path relocated = Files.createDirectories(node.root.resolve("solr-elsewhere"));
        node.editYaml("dse.yaml", yaml -> yaml.put("solr_data_dir", relocated.toString()));
        Run run = assertBlocked(run(node), "SOLR_DATA");
        assertThat(run.messages("SOLR_DATA")).contains(node.data.resolve("solr.data").toString()).contains(relocated + " (solr_data_dir in dse.yaml)");
    }

    @Test
    public void aGraphKeyspaceBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("people").with("durable_writes", true).with("replication", simpleStrategy()).with("graph_engine", "Core"));
        node.writeRows("system_schema", "vertices", KEYSPACES_KEY, List.of("table_name", "label_name"), row("classic_graph", "person", "person"));
        Run run = assertBlocked(run(node), "GRAPH_KEYSPACE");
        assertThat(run.messages("GRAPH_KEYSPACE")).contains("people (graph_engine Core)").contains("classic_graph (rows in system_schema.vertices or system_schema.edges)");
    }

    @Test
    public void analyticsDsefsAndAdvancedReplicationKeyspacesBlockEvenEmpty() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> section(yaml, "dsefs_options").put("keyspace_name", "files"));
        List<DseNodeFixture.SchemaRow> rows = new ArrayList<>();
        for (String keyspace : List.of("dse_analytics", "HiveMetaStore", "dsefs", "cfs", "cfs_archive", "dse_advrep", "files"))
            rows.add(row(keyspace).with("durable_writes", true).with("replication", simpleStrategy()));
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), rows.toArray(new DseNodeFixture.SchemaRow[0]));
        Run run = assertBlocked(run(node), "NON_CORE_KEYSPACE");
        assertThat(run.messages("NON_CORE_KEYSPACE")).contains("DSE Analytics, DSEFS and CFS keyspaces: HiveMetaStore, cfs, cfs_archive, dse_analytics, dsefs, files")
                                                     .contains("DSE Advanced Replication keyspaces: dse_advrep");
    }

    @Test
    public void advancedReplicationAndDsefsSettingsBlock() throws IOException
    {
        DseNodeFixture node = node();
        Path advrep = Files.createDirectories(node.root.resolve("advrep"));
        Files.write(advrep.resolve("channel.log"), new byte[]{ 1 });
        node.editYaml("dse.yaml", yaml -> {
            Map<String, Object> options = section(yaml, "advanced_replication_options");
            options.put("enabled", true);
            options.put("advanced_replication_directory", advrep.toString());
            section(yaml, "dsefs_options").put("enabled", true);
        });
        Run run = assertBlocked(run(node), "ADVANCED_REPLICATION");
        assertThat(run.findings("ADVANCED_REPLICATION")).hasSize(2);
        assertThat(run.codes(Finding.Severity.BLOCKING)).contains("DSEFS");
    }

    // ---- classes, types and table options ----

    @Test
    public void tieredStorageBlocks() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "tiered", Map.of("class", SchemaInspector.TIERED_COMPACTION_STRATEGY, "tiering_strategy", "TimeWindowStorageStrategy"),
                 lz4(), Set.of("compound"), Map.of());
        node.editYaml("dse.yaml", yaml -> section(yaml, "tiered_storage_options").put("strategy1", Map.of("tiers", List.of(Map.of("paths", List.of("/mnt1"))))));
        Run run = assertBlocked(run(node), "TIERED_STORAGE");
        assertThat(run.messages("TIERED_STORAGE")).contains("lab.tiered (compaction class " + SchemaInspector.TIERED_COMPACTION_STRATEGY + ')')
                                                  .contains("tiered_storage_options [strategy1]");
    }

    @Test
    public void classesHcd20DoesNotHaveBlock() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "custom_compaction", Map.of("class", "com.example.NoSuchCompactionStrategy"), lz4(), Set.of("compound"), Map.of());
        addTable(node, "lab", "custom_compression", stcs(), Map.of("class", "com.example.NoSuchCompressor", "chunk_length_in_kb", "64"), Set.of("compound"), Map.of());
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       row("lab", "wide", "wide_custom").with("kind", "CUSTOM").with("options", Map.of("class_name", "com.example.NoSuchIndex", "target", "v")));
        Run run = assertBlocked(run(node), "UNLOADABLE_CLASS");
        assertThat(run.messages("UNLOADABLE_CLASS")).contains("lab.custom_compaction: compaction class com.example.NoSuchCompactionStrategy")
                                                    .contains("lab.custom_compression: compression")
                                                    .contains("lab.wide.wide_custom (com.example.NoSuchIndex)");
    }

    /**
     * A non-finite {@code min_compress_ratio}, which older releases accepted and stored: the schema load of HCD 2.0
     * keeps it ({@link CompressionParams#fromStoredMap}), so the tool does not flag the table, although the parse of a
     * new definition refuses it.
     */
    @Test
    public void aStoredNonFiniteMinCompressRatioDoesNotBlock() throws IOException
    {
        DseNodeFixture node = node();
        for (String ratio : new String[]{ "NaN", "Infinity" })
        {
            Map<String, String> compression = Map.of("class", "org.apache.cassandra.io.compress.LZ4Compressor", "chunk_length_in_kb", "64",
                                                     "min_compress_ratio", ratio);
            addTable(node, "lab", "ratio_" + ratio.toLowerCase(), stcs(), compression, Set.of("compound"), Map.of());
            assertThatThrownBy(() -> CompressionParams.fromMap(compression)).isInstanceOf(ConfigurationException.class)
                                                                            .hasMessage("Invalid value for min_compress_ratio: " + ratio);
        }
        assertReady(run(node));
    }

    @Test
    public void aColumnTypeHcd20DoesNotHaveBlocks() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "places", stcs(), lz4(), Set.of("compound"), Map.of("location", "'com.example.marshal.NoSuchType'"));
        Run run = assertBlocked(run(node), "UNLOADABLE_TABLE");
        assertThat(run.messages("UNLOADABLE_TABLE")).contains("lab.places").contains("com.example.marshal.NoSuchType");
    }

    // ---- vector columns ----

    /**
     * How the message of {@code VECTOR_COLUMN} starts, before the table. The schema rows of these tests are shaped as
     * DSE 6.9 writes them: the type of a vector column in its CQL form ({@code vector<float, 3>}), a vector SAI index
     * with its {@code similarity_function} option; the release of the node does not change the check.
     */
    private static final String VECTOR_MESSAGE = "ANN workloads and tables with VECTOR columns are not supported by the " +
                                                 "in-place upgrade from DSE 6.9 to HCD 2.0: the table ";

    @Test
    public void aVectorColumnBlocksWithOneFindingPerTable() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "items", stcs(), lz4(), Set.of("compound"),
                 Map.of("embedding", "vector<float, 3>", "other", "vector<float, 2>", "plain", "list<float>"));
        addTable(node, "lab", "notes", stcs(), lz4(), Set.of("compound"), Map.of("summary", "vector<float, 8>"));
        addTable(node, "lab", "plain", stcs(), lz4(), Set.of("compound"), Map.of("n", "list<float>"));
        // a system keyspace and DSE core's own keyspaces are left out
        addTable(node, "system_traces", "vectors", stcs(), lz4(), Set.of("compound"), Map.of("e", "vector<float, 2>"));
        addTable(node, "dse_perf", "vectors", stcs(), lz4(), Set.of("compound"), Map.of("e", "vector<float, 2>"));
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.VECTOR_COLUMN);
        assertThat(run.findings(SchemaInspector.VECTOR_COLUMN)).extracting(f -> f.message)
            .containsExactly(VECTOR_MESSAGE + "lab.items has the vector columns embedding (vector<float, 3>), other " +
                             "(vector<float, 2>)",
                             VECTOR_MESSAGE + "lab.notes has the vector column summary (vector<float, 8>)");
        assertThat(run.out).contains("[VECTOR_COLUMN]");
    }

    @Test
    public void aVectorNestedInAnyTypeOfAnyColumnBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "types", KEYSPACES_KEY, List.of("type_name"),
                       row("lab", "holder").with("field_names", List.of("name", "e")).with("field_types", List.of("text", "vector<float, 4>")),
                       row("lab", "flat").with("field_names", List.of("name")).with("field_types", List.of("text")));
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                       withTableOptions(row("lab", "nested"), stcs(), lz4()).with("flags", Set.of("compound")));
        node.writeRows("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY,
                       column("lab", "nested", "pk", "partition_key", 0, "frozen<tuple<int, vector<float, 2>>>"),
                       column("lab", "nested", "ck", "clustering", 0, "frozen<list<vector<float, 2>>>").with("clustering_order", "desc"),
                       column("lab", "nested", "s", "static", -1, "frozen<map<vector<float, 2>, text>>"),
                       column("lab", "nested", "m", "regular", -1, "map<text, vector<float, 2>>"),
                       column("lab", "nested", "u", "regular", -1, "frozen<holder>"),
                       column("lab", "nested", "w", "regular", -1, "holder"),
                       column("lab", "nested", "f", "regular", -1, "frozen<flat>"),
                       column("lab", "nested", "v", "regular", -1, "text"));
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.VECTOR_COLUMN);
        assertThat(run.messages(SchemaInspector.VECTOR_COLUMN))
            .isEqualTo(VECTOR_MESSAGE + "lab.nested has the vector columns ck (frozen<list<vector<float, 2>>>), m " +
                       "(map<text, vector<float, 2>>), pk (frozen<tuple<int, vector<float, 2>>>), s " +
                       "(frozen<map<vector<float, 2>, text>>), u (frozen<holder>), w (holder)");
    }

    @Test
    public void theIndexesOfAVectorColumnAreNamed() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "docs", stcs(), lz4(), Set.of("compound"), Map.of("embedding", "vector<float, 3>"));
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       row("lab", "docs", "docs_ann").with("kind", "CUSTOM")
                                                     .with("options", Map.of("class_name", "org.apache.cassandra.index.sai.StorageAttachedIndex",
                                                                             "target", "embedding", "similarity_function", "COSINE")),
                       row("lab", "docs", "docs_short").with("kind", "CUSTOM")
                                                       .with("options", Map.of("class_name", "StorageAttachedIndex", "target", "embedding")),
                       row("lab", "docs", "docs_v").with("kind", "CUSTOM")
                                                   .with("options", Map.of("class_name", "org.apache.cassandra.index.sai.StorageAttachedIndex",
                                                                           "target", "v")));
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.VECTOR_COLUMN);
        assertThat(run.messages(SchemaInspector.VECTOR_COLUMN))
            .isEqualTo(VECTOR_MESSAGE + "lab.docs has the vector column embedding (vector<float, 3>); the indexes on " +
                       "it: lab.docs.docs_ann (org.apache.cassandra.index.sai.StorageAttachedIndex, similarity_function " +
                       "COSINE), lab.docs.docs_short (StorageAttachedIndex)");
    }

    @Test
    public void quotedNamesMapTargetsUnparsedTargetsAndUnloadableTables() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                       withTableOptions(row("lab", "quoted"), stcs(), lz4()).with("flags", Set.of("compound")));
        node.writeRows("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY,
                       column("lab", "quoted", "pk", "partition_key", 0, "int"),
                       column("lab", "quoted", "Emb", "regular", -1, "vector<float, 2>"),
                       column("lab", "quoted", "m", "regular", -1, "map<text, vector<float, 2>>"),
                       column("lab", "quoted", "v", "regular", -1, "text"));
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       row("lab", "quoted", "by_emb").with("kind", "CUSTOM")
                                                     .with("options", Map.of("class_name", "org.apache.cassandra.index.sai.StorageAttachedIndex",
                                                                             "target", "\"Emb\"", "similarity_function", "dot_product")),
                       row("lab", "quoted", "by_m").with("kind", "COMPOSITES").with("options", Map.of("target", "values(m)")),
                       row("lab", "quoted", "by_v").with("kind", "COMPOSITES").with("options", Map.of("target", "v")),
                       row("lab", "quoted", "gone").with("kind", "CUSTOM")
                                                   .with("options", Map.of("class_name", "org.apache.cassandra.index.sai.StorageAttachedIndex",
                                                                           "target", "no_such_column")));
        // a table HCD 2.0 cannot load is UNLOADABLE_TABLE's only, its vector column not checked
        addTable(node, "lab", "broken", stcs(), lz4(), Set.of("compound"),
                 Map.of("e", "vector<float, 2>", "location", "'com.example.marshal.NoSuchType'"));
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder(SchemaInspector.VECTOR_COLUMN, "UNLOADABLE_TABLE");
        assertThat(run.messages(SchemaInspector.VECTOR_COLUMN))
            .isEqualTo(VECTOR_MESSAGE + "lab.quoted has the vector columns Emb (vector<float, 2>), m (map<text, " +
                       "vector<float, 2>>); the indexes on them: lab.quoted.by_emb " +
                       "(org.apache.cassandra.index.sai.StorageAttachedIndex, similarity_function dot_product), " +
                       "lab.quoted.by_m (kind COMPOSITES); its indexes whose target does not parse: lab.quoted.gone " +
                       "(target no_such_column)");
        assertThat(run.messages("UNLOADABLE_TABLE")).contains("lab.broken");
    }

    @Test
    public void droppedVectorColumnsAreNamedOrWarned() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "both", stcs(), lz4(), Set.of("compound"), Map.of("embedding", "vector<float, 3>"));
        addTable(node, "lab", "was", stcs(), lz4(), Set.of("compound"), Map.of());
        node.writeRows("system_schema", "dropped_columns", KEYSPACES_KEY, COLUMNS_KEY,
                       row("lab", "both", "old").with("dropped_time", new Date(1)).with("kind", "regular")
                                                .with("type", "vector<float, 2>"),
                       row("lab", "was", "e").with("dropped_time", new Date(1)).with("kind", "regular")
                                             .with("type", "frozen<list<vector<float, 2>>>"),
                       row("lab", "was", "n").with("dropped_time", new Date(1)).with("kind", "regular")
                                             .with("type", "list<float>"));
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
    }

    @Test
    public void aVectorColumnInTheMixedPhaseAsksToUpgradeNoFurtherNode() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        addTable(node, "lab", "items", stcs(), lz4(), Set.of("compound"), Map.of("embedding", "vector<float, 3>"));
        addTable(node, "lab", "was", stcs(), lz4(), Set.of("compound"), Map.of());
        node.writeRows("system_schema", "dropped_columns", KEYSPACES_KEY, COLUMNS_KEY,
                       row("lab", "was", "e").with("dropped_time", new Date(1)).with("kind", "regular")
                                             .with("type", "vector<float, 2>"),
                       row("lab", "was", "f").with("dropped_time", new Date(1)).with("kind", "regular")
                                             .with("type", "vector<float, 4>"));
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
    }

    @Test
    public void aSchemaWithoutVectorsHasNoVectorFinding() throws IOException
    {
        // DSE 6.8's schema of the fixtures, then tables, a user type and an SAI index of DSE 6.9 without a vector
        DseNodeFixture node = node();
        Run fixtures = assertReady(run(node));
        assertThat(fixtures.findings(SchemaInspector.VECTOR_COLUMN)).isEmpty();
        node.writeRows("system_schema", "types", KEYSPACES_KEY, List.of("type_name"),
                       row("lab", "point").with("field_names", List.of("x", "y")).with("field_types", List.of("float", "float")));
        addTable(node, "lab", "floats", stcs(), lz4(), Set.of("compound"),
                 Map.of("l", "list<float>", "t", "frozen<tuple<float, float>>", "p", "frozen<point>"));
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       row("lab", "floats", "floats_v").with("kind", "CUSTOM")
                                                       .with("options", Map.of("class_name", "org.apache.cassandra.index.sai.StorageAttachedIndex",
                                                                               "target", "v")));
        Run run = assertReady(run(node));
        assertThat(run.findings(SchemaInspector.VECTOR_COLUMN)).isEmpty();
    }

    @Test
    public void encryptedTablesBlock() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "secret", stcs(), Map.of("class", "org.apache.cassandra.io.compress.Encryptor", "cipher_algorithm", "AES/ECB/PKCS5Padding"),
                 Set.of("compound"), Map.of());
        node.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        Run run = assertBlocked(run(node), "TDE_TABLE");
        assertThat(run.findings("TDE_TABLE")).hasSize(2);
        assertThat(run.messages("TDE_TABLE")).contains("lab.secret (compression class org.apache.cassandra.io.compress.Encryptor)")
                                             .contains("system_info_encryption.enabled is true");
        assertThat(run.messages("TDE_TABLE")).contains("encrypted (TDE) tables: lab.secret (compression class org.apache.cassandra.io.compress.Encryptor); " +
                                                       "the upgrade applies to clusters without encrypted tables")
                                             .contains(SYSTEM_INFO_ENCRYPTION_MESSAGE);
    }

    /**
     * The tables system_info_encryption encrypts, encrypted in the schema: with the setting on, only the finding of the
     * setting names them, next to the finding of a user table; with it off in dse.yaml and DSE not restarted since, or
     * with dse.yaml unreadable, a finding of their own points to the restart and the rewrite, and the finding of the
     * other encrypted tables, with its ALTER TABLE, leaves them out.
     */
    @Test
    public void tablesEncryptedBySystemInfoEncryption() throws IOException
    {
        String encryptingClass = " (compression class org.apache.cassandra.io.compress.EncryptingLZ4Compressor)";
        String userTableMessage = "encrypted (TDE) tables: lab.secret" + encryptingClass + "; the upgrade applies to clusters without " +
                                  "encrypted tables";
        String offMessage = "tables that system_info_encryption of dse.yaml encrypted, whose schema still names an encrypting compression " +
                            "although dse.yaml does not enable it here, or could not be read: system.batches" + encryptingClass +
                            ", system.paxos" + encryptingClass + ", system_backups.backup_configurations" + encryptingClass +
                            ", system_backups.backup_stores" + encryptingClass + "; DSE sets their compression back to LZ4Compressor at " +
                            "its first start with the setting off (not done yet on this node, or, for system_backups, another node " +
                            "started with it on since then; or system_schema not flushed since), and their sstables stay encrypted " +
                            "until they are rewritten";

        // the setting on: its own finding only for the four tables, and the ALTER TABLE finding for a user table
        DseNodeFixture on = systemInfoEncryptedNode();
        on.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        Run onRun = assertBlocked(run(on), "TDE_TABLE");
        assertThat(onRun.codes(Finding.Severity.BLOCKING)).containsExactly("TDE_TABLE");
        assertThat(onRun.findings("TDE_TABLE")).extracting(f -> f.message).containsExactlyInAnyOrder(SYSTEM_INFO_ENCRYPTION_MESSAGE, userTableMessage);

        // the setting off: a finding of their own, and the ALTER TABLE finding for the user table only
        DseNodeFixture off = systemInfoEncryptedNode();
        Run offRun = assertBlocked(run(off), "TDE_TABLE");
        assertThat(offRun.codes(Finding.Severity.BLOCKING)).containsExactly("TDE_TABLE");
        assertThat(offRun.findings("TDE_TABLE")).extracting(f -> f.message).containsExactlyInAnyOrder(offMessage, userTableMessage);
        // the parameters of the encrypting compression are not printed
        assertThat(offRun.out).doesNotContain("/etc/dse/conf/system/system_table_keytab").doesNotContain("LocalFileSystemKeyProviderFactory");

        // dse.yaml unreadable: the same finding, next to UNREADABLE_INPUT
        DseNodeFixture unread = systemInfoEncryptedNode();
        Files.write(unread.conf.resolve("dse.yaml"), "system_info_encryption: [\n".getBytes(StandardCharsets.UTF_8));
        Run unreadRun = assertBlocked(run(unread), "UNREADABLE_INPUT");
        assertThat(unreadRun.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("TDE_TABLE", "UNREADABLE_INPUT");
        assertThat(unreadRun.findings("TDE_TABLE")).extracting(f -> f.message).containsExactlyInAnyOrder(offMessage, userTableMessage);
    }

    /**
     * A node whose schema records the four tables system_info_encryption encrypts with DSE's encrypting compression and
     * its parameters (their table rows written again, their columns as the fixture has them), and the user table
     * lab.secret encrypted the same way.
     */
    private DseNodeFixture systemInfoEncryptedNode() throws IOException
    {
        Map<String, String> encrypting = Map.of("chunk_length_in_kb", "64",
                                                "class", "org.apache.cassandra.io.compress.EncryptingLZ4Compressor",
                                                "cipher_algorithm", "AES",
                                                "key_provider", "com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory",
                                                "secret_key_file", "/etc/dse/conf/system/system_table_keytab",
                                                "secret_key_strength", "128");
        DseNodeFixture node = node();
        for (String table : List.of("system.batches", "system.paxos", "system_backups.backup_configurations", "system_backups.backup_stores"))
        {
            int dot = table.indexOf('.');
            node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                           withTableOptions(row(table.substring(0, dot), table.substring(dot + 1)), stcs(), encrypting).with("flags", Set.of("compound")));
        }
        addTable(node, "lab", "secret", stcs(), encrypting, Set.of("compound"), Map.of());
        return node;
    }

    @Test
    public void compactStorageAndLegacyAuthTablesBlock() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "thrift_era", stcs(), lz4(), Set.of("dense"), Map.of());
        addTable(node, "system_auth", "users", stcs(), lz4(), Set.of("compound"), Map.of());
        Run run = assertBlocked(run(node), "COMPACT_STORAGE");
        assertThat(run.messages("COMPACT_STORAGE")).contains("lab.thrift_era (flags [dense])");
        assertThat(run.messages("LEGACY_AUTH_TABLES")).contains("system_auth.users");
    }

    @Test
    public void javascriptFunctionsBlockWhateverTheCase() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "functions", KEYSPACES_KEY, FUNCTIONS_KEY,
                       function("lab", "plus_one", "JavaScript"), function("lab", "minus_one", "javascript"), function("lab", "java_ok", "java"));
        Run run = assertBlocked(run(node), "JAVASCRIPT_UDF");
        assertThat(run.messages("JAVASCRIPT_UDF")).contains("lab.plus_one(int)").contains("lab.minus_one(int)").doesNotContain("java_ok");
    }

    private static final String VIEW_MESSAGE_END = "; the in-place upgrade to HCD 2.0 does not support materialized " +
                                                   "views, and an upgraded node refuses to start while its schema " +
                                                   "holds one";

    @Test
    public void aMaterializedViewBlocks() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), true);
        Run run = assertBlocked(run(node), SchemaInspector.MATERIALIZED_VIEW);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.MATERIALIZED_VIEW);
        @SuppressWarnings("unchecked")
        Map<String, Object> schema = (Map<String, Object>) run.report.inputs.get("schema");
        assertThat(schema).containsEntry("views", 1);
    }

    @Test
    public void aMaterializedViewInTheMixedPhaseAsksToUpgradeNoFurtherNode() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(),
                                                    DseFixtures.nodesDirectoryMixed(), true);
        Run run = assertBlocked(run(node), SchemaInspector.MATERIALIZED_VIEW);
    }

    @Test
    public void everyMaterializedViewIsListedOnceWhateverItsOptionsOrColumns() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), true);
        // views HCD 2.0 could not load, on tiered storage, encrypted: listed under MATERIALIZED_VIEW only
        Map<String, String> tiered = Map.of("class", SchemaInspector.TIERED_COMPACTION_STRATEGY);
        Map<String, String> encrypted = Map.of("class", "org.apache.cassandra.io.compress.Encryptor",
                                               "cipher_algorithm", "AES/ECB/PKCS5Padding");
        node.writeRows("system_schema", "views", KEYSPACES_KEY, List.of("view_name"),
                       view("lab", "no_columns", "wide"), view("lab", "orphan", "gone"),
                       view("lab", "tiered", "wide").with("compaction", tiered),
                       view("lab", "secret", "wide").with("compression", encrypted),
                       view("system_distributed", "not_a_trace", "view_build_status"));
        node.writeRows("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY,
                       column("lab", "orphan", "pk", "partition_key", 0, "int"),
                       column("lab", "orphan", "v", "clustering", 0, "text"));
        Run run = assertBlocked(run(node), SchemaInspector.MATERIALIZED_VIEW);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.MATERIALIZED_VIEW);
        assertThat(run.messages(SchemaInspector.MATERIALIZED_VIEW))
            .isEqualTo("materialized views: lab.no_columns (base table lab.wide), lab.orphan (base table lab.gone), " +
                       "lab.secret (base table lab.wide), lab.tiered (base table lab.wide), " +
                       "lab.wide_by_v (base table lab.wide)" + VIEW_MESSAGE_END);
    }

    @Test
    public void aViewRowWithoutItsBaseTableIsListedWithAQuestionMark() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), true);
        node.writeRows("system_schema", "views", KEYSPACES_KEY, List.of("view_name"),
                       withTableOptions(row("lab", "partial"), stcs(), lz4()));
        Run run = assertBlocked(run(node), SchemaInspector.MATERIALIZED_VIEW);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.MATERIALIZED_VIEW);
        assertThat(run.messages(SchemaInspector.MATERIALIZED_VIEW))
            .isEqualTo("materialized views: lab.partial (base table lab.?), lab.wide_by_v (base table lab.wide)" +
                       VIEW_MESSAGE_END);
    }

    /**
     * An sstable of a table system_info_encryption encrypts that still names an encrypting compressor, or whose
     * CompressionInfo.db cannot be read, blocks while the setting is off.
     */
    @Test
    public void systemInfoEncryptedSSTablesBlockWithTheSettingOff() throws IOException
    {
        DseNodeFixture node = node();
        Path paxos = sstableOf(node, "system", "paxos", TableId.forSystemTable("system", "paxos"), "bb-1-bti",
                               "org.apache.cassandra.io.compress.LZ4Compressor");
        assertReady(run(node));

        Path compressionInfo = paxos.resolve("bb-1-bti-CompressionInfo.db");
        writeCompressionInfo(compressionInfo, ENCRYPTING_LZ4);
        Run run = assertBlocked(run(node), "TDE_TABLE");
        assertThat(run.messages("TDE_TABLE"))
        .isEqualTo("sstables of the tables system_info_encryption encrypts, still encrypted or with a " +
                   "CompressionInfo.db that cannot be read, while the setting is off in dse.yaml: system.paxos: " +
                   compressionInfo + " (EncryptingLZ4Compressor)");

        // a table created before Cassandra 2.1 keeps its directory without an id
        Path withoutId = Files.move(paxos, node.data.resolve("system").resolve("paxos"));
        assertThat(assertBlocked(run(node), "TDE_TABLE").messages("TDE_TABLE"))
        .contains("system.paxos: " + withoutId.resolve("bb-1-bti-CompressionInfo.db") + " (EncryptingLZ4Compressor)");

        // the other tables of the setting, another encrypting class, and a CompressionInfo.db cut short
        DseNodeFixture others = node();
        Path batches = sstableOf(others, "system", "batches", TableId.forSystemTable("system", "batches"), "bb-2-bti",
                                 "org.apache.cassandra.io.compress.EncryptingSnappyCompressor");
        Path stores = sstableOf(others, "system_backups", "backup_stores", TableId.generate(), "bb-3-bti",
                                ENCRYPTING_LZ4);
        Path configurations = sstableOf(others, "system_backups", "backup_configurations", TableId.generate(),
                                        "bb-4-bti", "org.apache.cassandra.io.compress.LZ4Compressor");
        Files.write(configurations.resolve("bb-4-bti-CompressionInfo.db"), new byte[]{ 0, 40, 'o' });
        assertThat(assertBlocked(run(others), "TDE_TABLE").messages("TDE_TABLE"))
        .contains("system.batches: " + batches.resolve("bb-2-bti-CompressionInfo.db") + " (EncryptingSnappyCompressor)")
        .contains("system_backups.backup_stores: " + stores.resolve("bb-3-bti-CompressionInfo.db") +
                  " (EncryptingLZ4Compressor)")
        .contains("system_backups.backup_configurations: " + configurations.resolve("bb-4-bti-CompressionInfo.db") +
                  " (cannot be read: EOFException)");

        // the transaction log of the directory cannot be used: every sstable is read, which the entry says; one
        // without a TOC.txt, maybe still being written, is named by the log's entry only
        writeLog(stores, "bb_txn_dsenodesync_" + TimeUUID.Generator.nextTimeUUID() + ".log", "ADD:[x,0,1][2]\n");
        Files.write(stores.resolve("bb-5-bti-Data.db"), new byte[0]);
        Files.write(stores.resolve("bb-5-bti-CompressionInfo.db"), new byte[]{ 0, 40, 'o' });
        Run fallback = assertBlocked(run(others), "TDE_TABLE");
        assertThat(fallback.messages("TDE_TABLE"))
        .contains(stores.resolve("bb-3-bti-CompressionInfo.db") +
                  " (EncryptingLZ4Compressor, listed without the transaction logs)")
        .doesNotContain("bb-5-bti");
        assertThat(fallback.messages("TXN_LOG_UNREADABLE")).endsWith("; without a TOC.txt: bb-5-bti-Data.db)");

        // dse.yaml cannot be read
        Files.write(others.conf.resolve(NodeLayout.DSE_YAML), "[not a map".getBytes(StandardCharsets.UTF_8));
        assertThat(assertBlocked(run(others), "TDE_TABLE").messages("TDE_TABLE"))
        .contains("while dse.yaml cannot be read: ");

        // the setting on has its own finding only
        DseNodeFixture enabled = node();
        sstableOf(enabled, "system", "paxos", TableId.forSystemTable("system", "paxos"), "bb-1-bti", ENCRYPTING_LZ4);
        enabled.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        assertThat(assertBlocked(run(enabled), "TDE_TABLE").messages("TDE_TABLE"))
        .isEqualTo("system_info_encryption.enabled is true in dse.yaml");
    }

    /** An encrypted sstable that a committed rewrite replaced, which DSE deletes in the background, is left out. */
    @Test
    public void anEncryptedSSTableACommittedRewriteReplacedIsLeftOut() throws IOException
    {
        DseNodeFixture node = node();
        Path paxos = sstableOf(node, "system", "paxos", TableId.forSystemTable("system", "paxos"), "bb-1-bti",
                               ENCRYPTING_LZ4);
        sstableOf(node, "system", "paxos", TableId.forSystemTable("system", "paxos"), "bb-2-bti",
                  "org.apache.cassandra.io.compress.LZ4Compressor");
        assertBlocked(run(node), "TDE_TABLE");

        long updateTime = 0;
        try (Stream<Path> files = Files.list(paxos))
        {
            for (Path file : files.filter(f -> f.getFileName().toString().startsWith("bb-1-bti-"))
                                  .collect(Collectors.toList()))
                updateTime = Math.max(updateTime, Files.getLastModifiedTime(file).toMillis());
        }
        // the update time of a remove record is the newest time of its sstable's files
        List<String> records = List.of(logRecord("ADD", paxos.resolve("bb-2-bti-").toUri().toString(), 0, 3),
                                       logRecord("REMOVE", paxos.resolve("bb-1-bti-").toUri().toString(), updateTime,
                                                 3),
                                       logRecord("COMMIT", "", 0, 0));
        Files.write(paxos.resolve("bb_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log"), records);
        Run run = assertReady(run(node));
        assertThat(run.findings("TDE_TABLE")).isEmpty();
        assertThat(run.findings("TXN_LOG_INVALID")).isEmpty();
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();
    }

    private static final String ENCRYPTING_LZ4 = "org.apache.cassandra.io.compress.EncryptingLZ4Compressor";

    /**
     * Writes the Data.db, TOC.txt and CompressionInfo.db (with only the compressor) of a {@code bb} sstable of a
     * table, in its directory {@code <table>-<id>}; returns the directory.
     */
    private static Path sstableOf(DseNodeFixture node, String keyspace, String table, TableId id, String sstable,
                                  String compressor) throws IOException
    {
        Path directory = Files.createDirectories(node.data.resolve(keyspace).resolve(table + '-' + id.toHexString()));
        Files.write(directory.resolve(sstable + "-Data.db"), new byte[0]);
        Files.write(directory.resolve(sstable + "-TOC.txt"), new byte[0]);
        writeCompressionInfo(directory.resolve(sstable + "-CompressionInfo.db"), compressor);
        return directory;
    }

    private static void writeLog(Path table, String name, String content) throws IOException
    {
        Files.write(table.resolve(name), content.getBytes(StandardCharsets.UTF_8));
    }

    /** A transaction log record, with its checksum as {@code LogRecord} computes it. */
    static String logRecord(String type, String path, long updateTime, int numFiles)
    {
        CRC32 crc = new CRC32();
        crc.update(path.getBytes(StandardCharsets.UTF_8));
        crc.update(type.getBytes(StandardCharsets.UTF_8));
        FBUtilities.updateChecksumInt(crc, (int) updateTime);
        FBUtilities.updateChecksumInt(crc, (int) (updateTime >>> 32));
        FBUtilities.updateChecksumInt(crc, numFiles);
        return type + ":[" + path + ',' + updateTime + ',' + numFiles + "][" + (crc.getValue() & Long.MAX_VALUE) + ']';
    }

    /** A {@code CompressionInfo.db} that holds only the compressor's class name, as its first field. */
    private static void writeCompressionInfo(Path file, String compressor) throws IOException
    {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes))
        {
            out.writeUTF(compressor);
        }
        Files.write(file, bytes.toByteArray());
    }

    // ---- access controls and authentication ----

    @Test
    public void rowLevelAccessControlInDseYamlBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> section(yaml, "authorization_options").put("allow_row_level_security", true));
        Run run = assertBlocked(run(node), "ROW_LEVEL_ACCESS");
        assertThat(run.messages("ROW_LEVEL_ACCESS")).startsWith("authorization_options.allow_row_level_security is true in dse.yaml");
    }

    @Test
    public void restrictAndRowLevelAccessControlBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_auth", "role_permissions", ROLE_KEY, RESOURCE_KEY,
                       row("analyst", "data/lab/wide").with("restricted", Set.of("SELECT")),
                       row("analyst", "rows/tenant1/data/lab/wide").with("permissions", Set.of("SELECT")));
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                       row("lab", "wide").with("extensions", Map.of("DSE_RLACA", ByteBufferUtil.bytes("pk"), "other", ByteBufferUtil.bytes("x"))));
        node.editYaml("dse.yaml", yaml -> section(yaml, "authorization_options").put("allow_row_level_security", true));
        Run run = assertBlocked(run(node), "RESTRICT");
        assertThat(run.messages("RESTRICT")).contains("role 'analyst' on data/lab/wide: [SELECT]");
        assertThat(run.findings("ROW_LEVEL_ACCESS")).hasSize(3);
        assertThat(run.messages("ROW_LEVEL_ACCESS")).contains("role 'analyst' on rows/tenant1/data/lab/wide: [SELECT]")
                                                    .contains("(DSE_RLACA): lab.wide")
                                                    .contains("allow_row_level_security is true");
        assertThat(run.messages("TABLE_EXTENSIONS")).contains("lab.wide: [other]");
    }

    @Test
    public void ldapKerberosAndLdapRolesBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> {
            Map<String, Object> authentication = section(yaml, "authentication_options");
            authentication.put("default_scheme", "ldap");
            authentication.put("other_schemes", List.of("internal", "kerberos"));
            section(yaml, "role_management_options").put("mode", "ldap");
        });
        Run run = assertBlocked(run(node), "AUTH_SCHEME");
        assertThat(run.messages("AUTH_SCHEME")).contains("[kerberos, ldap]").contains("role_management_options.mode is ldap");
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("AUTH_CONFIG_CHANGE");
    }

    @Test
    public void loneWriteGrantsDsePermissionsAndDelegationsWarn() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_auth", "role_permissions", ROLE_KEY, RESOURCE_KEY,
                       row("app", "data/lab/wide").with("permissions", Set.of("UPDATE", "SELECT")),
                       row("app", "data/lab").with("permissions", Set.of("SELECT", "BACKUP")).with("grantables", Set.of("SELECT")),
                       row("app", "search/lab/wide").with("permissions", Set.of("SEARCH.UPDATE")),
                       row("writer", "data/lab/wide").with("permissions", Set.of("UPDATE", "TRUNCATE")),
                       row("bell\u0007role", "data/lab/wide").with("permissions", Set.of("TRUNCATE")));
        Run run = assertReady(run(node));
        assertThat(run.messages("LONE_WRITE_GRANT")).startsWith("DSE UPDATE or TRUNCATE granted alone: ")
                                                    .contains("role 'app' on data/lab/wide: [UPDATE]").doesNotContain("writer")
                                                    .contains("role 'bell\\u0007role' on data/lab/wide: [TRUNCATE]");
        assertThat(run.messages("DSE_ONLY_PERMISSION")).contains("role 'app' on data/lab: [BACKUP]");
        assertThat(run.messages("DSE_ONLY_RESOURCE")).contains("role 'app' on search/lab/wide: [SEARCH.UPDATE]");
        assertThat(run.messages("DELEGATION")).contains("role 'app' on data/lab: [SELECT]");
    }

    // ---- releases ----

    @Test
    public void aDseReleaseOtherThan68Or69Blocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editLocal(local -> {
            local.put("release_version", "4.0.0.678");
            local.put("dse_version", "6.7.8");
        });
        node.editPeers(peers -> peers.forEach(peer -> peer.put("release_version", "4.0.0.678")));
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.7.8-0123abc\n".getBytes(StandardCharsets.UTF_8));
        Run run = assertBlocked(run(node), "DSE_RELEASE");
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE 6.7.8 (release 4.0.0.678) is not DSE 6.8 or 6.9");
        assertThat(run.report.storageCompatibilityMode).isNull();
    }

    @Test
    public void aNodeThatDoesNotRunDse6Blocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editLocal(local -> local.put("release_version", "5.0.7.0"));
        Run run = assertBlocked(run(node), "DSE_RELEASE");
        assertThat(run.messages("DSE_RELEASE")).contains("not a DSE 6 release");
    }

    @Test
    public void mixedDseReleasesBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> {
            peers.get(0).put("release_version", "4.0.0.6926");
            peers.get(0).put("dse_version", "6.9.26");
        });
        Run run = assertBlocked(run(node), "MIXED_RELEASES");
        assertThat(run.messages("MIXED_RELEASES")).contains("4.0.0.6926 (DSE 6.9.26)");
    }

    @Test
    public void anInstalledReleaseOtherThanTheRunningOneBlocks() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        Run run = assertBlocked(run(node), "INSTALLED_RELEASE_MISMATCH");
        assertThat(run.messages("INSTALLED_RELEASE_MISMATCH")).endsWith(" but nodes/local records DSE 6.8.65");
    }

    // ---- files on disk ----

    @Test
    public void sstablesDse6DoesNotWriteBlock() throws IOException
    {
        DseNodeFixture node = node();
        Path table = Files.createDirectories(node.data.resolve("lab").resolve(WIDE));
        String uuid = new UUIDBasedSSTableId(TimeUUID.Generator.nextTimeUUID()).toString();
        for (String name : List.of("mc-1-big-Data.db", "ca-2-bti-Data.db", "bb-" + uuid + "-bti-Data.db", "lab-wide-ka-4-Data.db", "bb-5-bti-Data.db"))
            Files.write(table.resolve(name), new byte[0]);
        Run run = assertBlocked(run(node), "SSTABLE_FORMAT");
        String messages = run.messages("SSTABLE_FORMAT");
        assertThat(run.findings("SSTABLE_FORMAT")).hasSize(4);
        assertThat(messages).contains(NodeInspector.BIG_FORMAT + ": lab.wide: 1 (mc-1-big-Data.db)")
                            .contains(NodeInspector.NEWER_TRIE + ": lab.wide: 1 (ca-2-bti-Data.db)")
                            .contains(NodeInspector.NON_NUMERIC_ID)
                            .contains(NodeInspector.UNKNOWN_NAME + ": lab.wide: 1 (lab-wide-ka-4-Data.db)")
                            .doesNotContain("bb-5-bti");
    }

    @Test
    public void pendingHintsAndForeignCommitLogSegmentsWarn() throws IOException
    {
        DseNodeFixture node = node();
        Path dseHints = DseFixtures.hintsFile(DseVersion.DSE_6_8_65);
        Files.copy(dseHints, node.hints.resolve(dseHints.getFileName()));
        Files.write(node.hints.resolve(UUID.randomUUID() + "-1790335633208-v1.hints"), new byte[0]);
        Files.write(node.hints.resolve(UUID.randomUUID() + "-1790335633208-2.hints"), new byte[0]);
        DseFixtures.unpackCommitLogSegment(DseVersion.DSE_6_8_65, node.commitLog);
        Files.write(node.commitLog.resolve("CommitLog-7-1790335633208.log"), new byte[0]);
        Run run = assertReady(run(node));
        assertThat(run.messages("PENDING_HINTS")).contains("ed39c7b2-7f97-4a0a-91fc-71398afe1d12 (192.168.57.13, DSE): 1 file(s)")
                                                 .contains("for host ids neither in nodes/local nor in nodes/peers");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("NON_DSE_HINTS").doesNotContain("HINTS_UNREADABLE");
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("HINTS_COMPRESSION");
        assertThat(run.messages("COMMITLOG_VERSION")).contains("{7=1}");
    }

    /**
     * A hints path that is a file, or that the tool may not look at, warns as a hints directory that cannot be listed;
     * only a path known not to exist is a note.
     */
    @Test
    public void aHintsPathThatCannotBeListedWarns() throws IOException
    {
        DseNodeFixture node = node();
        Path missing = node.root.resolve("no-hints");
        assertThat(assertReady(run(node, "--hints-dir", missing.toString())).messages("HINTS"))
        .isEqualTo("no hints directory at " + missing);

        Path file = Files.write(node.root.resolve("hints-file"), new byte[0]);
        Run fileRun = assertReady(run(node, "--hints-dir", file.toString()));
        assertThat(fileRun.findings("HINTS")).isEmpty();
        assertThat(fileRun.messages("PENDING_HINTS")).startsWith("cannot list the hints directory " + file + ": ");

        Path locked = Files.createDirectories(node.root.resolve("locked"));
        Path hints = Files.createDirectories(locked.resolve("hints"));
        Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("-w-------"));
        try
        {
            Assume.assumeFalse("the directory is still readable (the tests run as root)", Files.isReadable(hints));
            Run lockedRun = assertReady(run(node, "--hints-dir", hints.toString()));
            assertThat(lockedRun.findings("HINTS")).isEmpty();
            assertThat(lockedRun.messages("PENDING_HINTS"))
            .startsWith("cannot list the hints directory " + hints + ": ");
        }
        finally
        {
            Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    public void moreWarningsAndNotesCarryTheirValues() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> {
            section(yaml, "audit_logging_options").put("enabled", true);
            yaml.put("config_encryption_active", true);
        });
        node.editYaml("cassandra.yaml", yaml -> {
            yaml.put("authenticator", "com.example.NoSuchAuthenticator");
            yaml.remove("commitlog_directory");
        });
        node.editPeers(peers -> peers.get(0).remove("release_version"));
        Path noHints = node.root.resolve("no-hints");
        Path noCommitLog = node.root.resolve("no-commitlog");
        Run run = run(node, "--hints-dir", noHints.toString(), "--commitlog-dir", noCommitLog.toString());
        assertThat(run.messages("AUDIT_LOGGING")).isEqualTo("audit_logging_options.enabled is true in dse.yaml");
        assertThat(run.messages("CONFIG_ENCRYPTION")).isEqualTo("config_encryption_active is true in dse.yaml");
        assertThat(run.messages("UNSUPPORTED_AUTH_CLASS"))
        .isEqualTo("the authenticator com.example.NoSuchAuthenticator is not in HCD 2.0");
        String peer = run.report.peers.stream().filter(p -> p.releaseVersion == null).findFirst().get().address;
        assertThat(run.messages("PEER_RELEASE_UNKNOWN"))
        .isEqualTo("peers whose release nodes/peers does not record or that is not a version: " + peer);
        assertThat(run.messages("HINTS")).isEqualTo("no hints directory at " + noHints);
        assertThat(run.messages("COMMITLOG")).isEqualTo("no commit log directory at " + noCommitLog);
        assertThat(run.codes(Finding.Severity.INFO)).doesNotContain("DEFAULTS_ASSUMED");

        DseNodeFixture defaults = node();
        defaults.editYaml("cassandra.yaml", yaml -> yaml.remove("commitlog_directory"));
        assertThat(run(defaults).messages("DEFAULTS_ASSUMED"))
        .isEqualTo("DSE's cassandra.yaml does not set these directories, DSE's defaults are assumed: " +
                   "commitlog_directory: /var/lib/cassandra/commitlog");
    }

    @Test
    public void theInstalledReleaseThatCannotBeReadWarns() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(node.dseHome.resolve("ds_version.txt"), "nothing\n".getBytes(StandardCharsets.UTF_8));
        assertThat(assertReady(run(node)).messages("INSTALLED_RELEASE_UNKNOWN"))
        .isEqualTo("cannot read ds_version.txt: " + node.dseHome.resolve("ds_version.txt") + " has no DSVersion= line");
        Files.delete(node.dseHome.resolve("ds_version.txt"));
        assertThat(assertReady(run(node)).messages("INSTALLED_RELEASE_UNKNOWN"))
        .isEqualTo("no ds_version.txt in " + node.dseHome);
    }

    @Test
    public void noDseInstallationWarns() throws IOException
    {
        boolean installed = false;
        for (Path home : NodeLayout.DSE_HOMES)
            installed |= Files.exists(home);
        Assume.assumeFalse("this machine has a DSE installation", installed);
        DseNodeFixture node = node();
        Run run = run(temporaryFolder.getRoot().toPath().resolve("no-home.json"),
                      "--conf-dir", node.conf.toString(), "--dse-yaml", node.conf.resolve("dse.yaml").toString());
        assertThat(run.messages("INSTALLED_RELEASE_UNKNOWN"))
        .isEqualTo("no DSE installation found (" + NodeLayout.DSE_HOMES.get(0) + ", " + NodeLayout.DSE_HOMES.get(1) +
                   ", DSE_HOME)");
    }

    @Test
    public void aNodeWithoutItsDseVersionIsNamedByItsRelease() throws IOException
    {
        DseNodeFixture node = node();
        node.editLocal(local -> local.remove("dse_version"));
        Run run = assertReady(run(node));
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE release 4.0.0.6865 is accepted");
        assertThat(run.out).contains("DSE release: (release 4.0.0.6865, installation 6.8.65-4a7b9eb)");

        node.editLocal(local -> local.put("release_version", "4.0.0.678"));
        assertThat(assertBlocked(run(node), "DSE_RELEASE").messages("DSE_RELEASE"))
        .isEqualTo("(release 4.0.0.678) is not DSE 6.8 or 6.9");
    }

    @Test
    public void internodeEncryptionIsRecordedTrimmed() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml",
                      yaml -> section(yaml, "server_encryption_options").put("internode_encryption", " all "));
        assertThat(run(node).report.node.internodeEncryption).isEqualTo("all");
    }

    @Test
    public void nodesyncNotDisabledInTheYamlWarns() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.remove("nodesync"));
        Run run = assertReady(run(node));
        assertThat(run.messages("NODESYNC")).isEqualTo("DSE's cassandra.yaml does not set nodesync.enabled");
    }

    @Test
    public void aKeyspaceDseDroppedIsNoTrace() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), row("dse_analytics").with("durable_writes", true).with("replication", simpleStrategy()));
        assertBlocked(run(node), "NON_CORE_KEYSPACE");
        node.deletePartitions("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), "dse_analytics");
        assertReady(run(node));
    }

    @Test
    public void filesTheToolCannotReadBlock() throws IOException
    {
        DseNodeFixture node = node();
        Files.delete(node.metadata.resolve("nodes").resolve("local"));
        Files.delete(node.conf.resolve("dse.yaml"));
        Run run = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(run.messages("UNREADABLE_INPUT")).contains("cannot read dse.yaml");
        // DseAuthorizer without dse.yaml: whether DSE checks permissions is not known
        assertThat(run.report.accessControls.authorizationEnabled).isNull();

        DseNodeFixture noSchema = node();
        try (Stream<Path> paths = Files.walk(noSchema.data.resolve("system_schema")))
        {
            for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList()))
                Files.delete(path);
        }
        Run schemaRun = assertBlocked(run(noSchema), "UNREADABLE_SCHEMA");
        assertThat(schemaRun.messages("UNREADABLE_SCHEMA")).contains("no data directory holds system_schema.keyspaces");
    }

    /** A result other than READY never exits 0. */
    @Test
    public void anUnknownResultExitsAsBlocked()
    {
        NodeReport report = new NodeReport();
        report.result = null;
        assertThat(DsePreflight.exitCode(report)).isEqualTo(DsePreflight.EXIT_BLOCKED);
        report.result = "OK";
        assertThat(DsePreflight.exitCode(report)).isEqualTo(DsePreflight.EXIT_BLOCKED);
        report.result = NodeReport.BLOCKED;
        assertThat(DsePreflight.exitCode(report)).isEqualTo(DsePreflight.EXIT_BLOCKED);
        report.result = NodeReport.READY;
        assertThat(DsePreflight.exitCode(report)).isEqualTo(DsePreflight.EXIT_READY);
    }

    /**
     * The launcher run as the operator ran it, with CASSANDRA_HOME, CASSANDRA_CONF, CASSANDRA_INCLUDE, CLASSPATH and
     * JAVA_OPTS of another installation exported: it runs with the jars and configuration of its own.
     */
    @Test
    public void theLauncherRunsWithItsOwnInstallation() throws IOException
    {
        Assume.assumeTrue("needs /bin/sh", Files.isExecutable(Path.of("/bin/sh")));
        DseNodeFixture node = node();
        Map<String, String> environment = Map.of("CASSANDRA_HOME", node.root.toString(),
                                                 "CASSANDRA_CONF", node.root.toString(),
                                                 "CASSANDRA_INCLUDE", node.root.resolve("cassandra.in.sh").toString(),
                                                 "CLASSPATH", node.root.toString(),
                                                 "JAVA_OPTS", "-Dexample=1");
        Path json = temporaryFolder.getRoot().toPath().resolve("launcher.json");
        List<String> command = new ArrayList<>(List.of("tools/bin/dsepreflight"));
        command.addAll(List.of(node.args("--json", json.toString())));
        ToolRunner.ToolResult ready = ToolRunner.invoke(environment, command);
        assertThat(ready.getExitCode()).as("%s%s", ready.getStdout(), ready.getStderr())
                                       .isEqualTo(DsePreflight.EXIT_READY);
        NodeReport report = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json), NodeReport.class);
        assertThat(report.result).isEqualTo(NodeReport.READY);
    }

    // ---- more blocking findings, one modified copy each ----

    @Test
    public void aReplicationHcd20DoesNotHaveBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("custom_replication").with("durable_writes", true).with("replication", Map.of("class", "com.example.NoSuchStrategy", "dc1", "3")));
        Run run = assertBlocked(run(node), "UNLOADABLE_KEYSPACE");
        assertThat(run.messages("UNLOADABLE_KEYSPACE")).contains("custom_replication: ").contains("com.example.NoSuchStrategy");
    }

    @Test
    public void systemAuthOnASingleNodeIsReadyWithOneReplica() throws IOException
    {
        // a single-node installation on DSE's default replication of system_auth, SimpleStrategy with one replica
        DseNodeFixture node = node();
        node.editPeers(List::clear);
        writeAuthReplication(node, simpleStrategy());
        Run run = assertReady(run(node));
        assertThat(run.report.peers).isEmpty();
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // NetworkTopologyStrategy with one replica in the one data center of one node
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // more replicas than the one node can make a LOCAL_QUORUM of: the upgraded node can never start
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        Run simple = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(simple.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', " +
                                                                         "'replication_factor': '3'}: dc1 has 3 replicas and only 1 node, so " +
                                                                         "LOCAL_QUORUM needs 2 replicas up there, more than its nodes" +
                                                                         AUTH_REPLICATION_BLOCKING);
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2"));
        Run two = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(two.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '2'}: " +
                                                                      "dc1 has 2 replicas and only 1 node, so LOCAL_QUORUM needs 2 replicas up there, " +
                                                                      "more than its nodes" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthOnSimpleStrategyWithOneReplicaInADataCenterOfThreeNodesWarns() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, simpleStrategy());
        Run run = assertReady(run(node));
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).hasSize(1);
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '1'}: " +
                                                                      "dc1 has 1 replica and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_SHORT);

        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "2"));
        Run two = assertReady(run(node));
        assertThat(two.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '2'}: " +
                                                                      "dc1 has 2 replicas and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_SHORT);

        // with as many replicas as nodes, an upgraded node starts while another node is down
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        Run three = assertReady(run(node));
        assertThat(three.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // 5 replicas over 3 nodes make LOCAL_QUORUM need every node: the factor is not carried over above the nodes
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "5"));
        Run five = assertReady(run(node));
        assertThat(five.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '5'}: " +
                                                                       "dc1 has 5 replicas and only 3 nodes, so LOCAL_QUORUM needs 3 replicas up there: " +
                                                                       "an upgraded node there cannot start while another node of dc1 is down" +
                                                                       AUTH_REPLICATION_ABOVE);

        // with the nodes of the data center not all known, the check is by hand
        node.editPeers(peers -> peers.forEach(peer -> peer.remove("data_center")));
        Run notKnown = assertReady(run(node));
        assertThat(notKnown.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(notKnown.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data centers of 2 nodes are not known from nodes/local and nodes/peers, so the " +
                                                                           "replication of system_auth, {'class': 'SimpleStrategy', 'replication_factor': " +
                                                                           "'5'}, was checked against the nodes whose data center is known only");
    }

    @Test
    public void systemAuthOnSimpleStrategyWithNoReplicaBlocks() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        Run none = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(none.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '0'}: " +
                                                                       "its replication_factor is 0" + AUTH_REPLICATION_BLOCKING);

        // a negative factor is no number of replicas
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "-1"));
        Run negative = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(negative.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', " +
                                                                           "'replication_factor': '-1'}: its replication_factor is '-1', not a " +
                                                                           "number of replicas" + AUTH_REPLICATION_BLOCKING);

        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY));
        Run missing = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(missing.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy'}: it has no " +
                                                                          "replication_factor" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthOnSimpleStrategyWithSeveralDataCentersBlocksWithEachDataCenter() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(1).put("data_center", "dc2"));
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '3'}: " +
                                                                      "SimpleStrategy does not place replicas in each data center, and nodes/local and " +
                                                                      "nodes/peers name 2 (dc1, dc2), so LOCAL_QUORUM cannot be met in each" +
                                                                      AUTH_REPLICATION_BLOCKING);

        // DSE's default blocks too
        writeAuthReplication(node, simpleStrategy());
        Run byDefault = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(byDefault.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', " +
                                                                            "'replication_factor': '1'}: SimpleStrategy does not place replicas in " +
                                                                            "each data center, and nodes/local and nodes/peers name 2 (dc1, dc2), so " +
                                                                            "LOCAL_QUORUM cannot be met in each" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthWithNoReplicationClassOrAnotherOneBlocks() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, Map.of());
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is not known: it has no replication class" +
                                                                      AUTH_REPLICATION_BLOCKING);

        // a class HCD 2.0 does not have (removed in Cassandra 4.0), which UNLOADABLE_KEYSPACE reports too
        writeAuthReplication(node, Map.of("class", "org.apache.cassandra.locator.OldNetworkTopologyStrategy"));
        Run other = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(other.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'OldNetworkTopologyStrategy'}: " +
                                                                        "its class is OldNetworkTopologyStrategy (none of NetworkTopologyStrategy, " +
                                                                        "SimpleStrategy and EverywhereStrategy)" + AUTH_REPLICATION_BLOCKING);
        assertThat(other.messages("UNLOADABLE_KEYSPACE")).contains("system_auth: ").contains("OldNetworkTopologyStrategy");
    }

    @Test
    public void systemAuthOnEverywhereStrategyByTheQuorumOfTheRing() throws IOException
    {
        // DSE's EverywhereStrategy, which HCD 2.0 has: in one data center, every node holds a replica
        DseNodeFixture node = node();
        writeAuthReplication(node, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run one = assertReady(run(node));
        assertThat(one.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // over several data centers the LOCAL_QUORUM of the 3 replicas of the ring is 2, which the data center of 1
        // node lacks
        node.editPeers(peers -> peers.get(1).put("data_center", "dc2"));
        Run several = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(several.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: dc2 holds 1 " +
                                                                          "of the 3 replicas of the ring " + EVERYWHERE + ", so LOCAL_QUORUM needs 2 " +
                                                                          "replicas up there, more than its nodes" + AUTH_REPLICATION_BLOCKING);

        // the two data centers of 3 nodes: 4 replicas up of the 6 of the ring, in each
        DseNodeFixture twoDataCenters = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCenters(1));
        Files.write(twoDataCenters.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        writeAuthReplication(twoDataCenters, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run six = assertBlocked(run(twoDataCenters), "SYSTEM_AUTH_REPLICATION");
        String sixOfTheRing = "dc1 holds 3 of the 6 replicas of the ring " + EVERYWHERE + ", so LOCAL_QUORUM needs 4 replicas up there, more than " +
                              "its nodes; dc2 holds 3 of the 6 replicas of the ring " + EVERYWHERE + ", so LOCAL_QUORUM needs 4 replicas up " +
                              "there, more than its nodes";
        assertThat(six.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: " + sixOfTheRing +
                                                                      AUTH_REPLICATION_BLOCKING);

        // with a node of no data center, the two data centers known still cannot both meet the quorum of the ring
        addPeer(twoDataCenters, 199, false);
        Run uncounted = assertBlocked(run(twoDataCenters), "SYSTEM_AUTH_REPLICATION");
        assertThat(uncounted.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: " +
                                                                            "with EverywhereStrategy, LOCAL_QUORUM counts the replicas of the whole " +
                                                                            "ring, which only a data center of more than half of the nodes meets, and " +
                                                                            "nodes/local and nodes/peers name 2 (dc1, dc2), so LOCAL_QUORUM cannot be " +
                                                                            "met in each" + AUTH_REPLICATION_BLOCKING);

        // the data centers of the peers not known: only this node's data center known, so the class only
        DseNodeFixture noPeers = node();
        noPeers.editPeers(peers -> peers.forEach(peer -> peer.remove("data_center")));
        writeAuthReplication(noPeers, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run withoutPeers = run(noPeers);
        assertThat(withoutPeers.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(withoutPeers.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(withoutPeers.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data centers of 2 nodes are not known from nodes/local and nodes/peers, " +
                                                                               "so the replication of system_auth, {'class': 'EverywhereStrategy'}, was " +
                                                                               "checked for its class only, not for the replicas of each data center");

        // the mixed phase of the two-data-center cluster: blocking, with the remedy to upgrade no further node
        DseNodeFixture mixed = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCentersMixed(1));
        Files.write(mixed.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        writeAuthReplication(mixed, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run mixedRun = assertBlocked(run(mixed), "SYSTEM_AUTH_REPLICATION");
        assertThat(mixedRun.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: " +
                                                                           sixOfTheRing + AUTH_REPLICATION_BLOCKING);

        // dc1 of 3 nodes and dc2 of 1: LOCAL_QUORUM of the ring of 4 is 3, which dc2 lacks and which needs every node of dc1
        DseNodeFixture fourNodes = node();
        addPeer(fourNodes, 199, true);
        fourNodes.editPeers(peers -> peers.get(1).put("data_center", "dc2"));
        writeAuthReplication(fourNodes, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run besides = assertBlocked(run(fourNodes), "SYSTEM_AUTH_REPLICATION");
        assertThat(besides.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: dc2 holds 1 " +
                                                                          "of the 4 replicas of the ring " + EVERYWHERE + ", so LOCAL_QUORUM needs 3 " +
                                                                          "replicas up there, more than its nodes" + AUTH_REPLICATION_BLOCKING +
                                                                          "; besides, dc1 holds 3 of the 4 replicas of the ring " + EVERYWHERE + ", so " +
                                                                          "LOCAL_QUORUM needs 3 replicas up there: an upgraded node there cannot start " +
                                                                          "while another node of dc1 is down");

        // with a data center of more than 3 nodes, the ALTER does not keep the replica on each of its nodes: dc1 of 4 nodes, dc2 of 1
        addPeer(fourNodes, 198, true);
        Run fiveNodes = assertBlocked(run(fourNodes), "SYSTEM_AUTH_REPLICATION");
        assertThat(fiveNodes.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: dc2 holds " +
                                                                            "1 of the 5 replicas of the ring " + EVERYWHERE + ", so LOCAL_QUORUM needs 3 " +
                                                                            "replicas up there, more than its nodes" + AUTH_REPLICATION_BLOCKING);

        // in one data center known, with a node of no data center: the class only, and the check by hand says how it
        // counts
        DseNodeFixture oneKnown = node();
        addPeer(oneKnown, 199, false);
        writeAuthReplication(oneKnown, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run classOnly = run(oneKnown);
        assertThat(classOnly.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(classOnly.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(classOnly.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so " +
                                                                            "the replication of system_auth, {'class': 'EverywhereStrategy'}, was " +
                                                                            "checked for its class only, not for the replicas of each data center");
    }

    @Test
    public void systemAuthOnNetworkTopologyStrategyWithThreeReplicasIsReady() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run run = assertReady(run(node));
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.report.peers).hasSize(2).allMatch(p -> "dc1".equals(p.dataCenter));
    }

    @Test
    public void systemAuthWithFewerReplicasThanThreeInADataCenterOfThreeNodesWarns() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        Run run = assertReady(run(node));
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '1'}: " +
                                                                      "dc1 has 1 replica and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_SHORT);

        writeAuthReplication(node, networkTopologyStrategy("dc1", "2"));
        Run two = assertReady(run(node));
        assertThat(two.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '2'}: " +
                                                                      "dc1 has 2 replicas and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_SHORT);
    }

    @Test
    public void systemAuthWithNoReplicaOrNoNumberInADataCenterBlocks() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "0"));
        Run none = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(none.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '0'}: " +
                                                                       "dc1 has 0 replicas and 3 nodes" +
                                                                       AUTH_REPLICATION_BLOCKING);

        writeAuthReplication(node, networkTopologyStrategy("dc1", "three"));
        Run noNumber = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(noNumber.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                           "'dc1': 'three'}: dc1 is listed with 'three', not a number of replicas" +
                                                                           AUTH_REPLICATION_BLOCKING);

        // a data center this node does not know of, with no replica, is no problem; with no number, it is left out of
        // the ALTER KEYSPACE
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "old", "0"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "old", "x"));
        Run unknownNoNumber = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(unknownNoNumber.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': " +
                                                                                  "'NetworkTopologyStrategy', 'dc1': '3', 'old': 'x'}: old is " +
                                                                                  "listed with 'x', not a number of replicas" + AUTH_REPLICATION_BLOCKING);

        // a negative number is no number of replicas
        writeAuthReplication(node, networkTopologyStrategy("dc1", "-1"));
        Run negative = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(negative.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': " +
                                                                           "'-1'}: dc1 is listed with '-1', not a number of replicas" +
                                                                           AUTH_REPLICATION_BLOCKING);

        // replication_factor is no data center
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "replication_factor", "3"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
    }

    @Test
    public void systemAuthInADataCenterOfTwoNodesByItsQuorum() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.remove(1));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2"));
        Run run = assertReady(run(node));
        assertThat(run.report.peers).hasSize(1);
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // with 2 nodes, LOCAL_QUORUM needs both whatever the replicas: one replica is no warning
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        writeAuthReplication(node, simpleStrategy());
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        // 3 replicas have the LOCAL_QUORUM of 2, which the 2 nodes meet
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // 4 replicas have the LOCAL_QUORUM of 3, which the 2 nodes never meet
        writeAuthReplication(node, networkTopologyStrategy("dc1", "4"));
        Run four = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(four.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '4'}: " +
                                                                       "dc1 has 4 replicas and only 2 nodes, so LOCAL_QUORUM needs 3 replicas up there, " +
                                                                       "more than its nodes" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthWithADataCenterOfTheTwoDataCenterClusterNotListedBlocks() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCenters(1));
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.report.peers).hasSize(DseFixtures.TWO_DC_NODES - 1);
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '3'}: " +
                                                                      "dc2 (3 nodes) is not listed" + AUTH_REPLICATION_BLOCKING);

        // a shortfall where something else blocks is named after it, since the ALTER raises that data center too
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        Run both = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(both.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '1'}: " +
                                                                       "dc2 (3 nodes) is not listed" + AUTH_REPLICATION_BLOCKING + "; besides, dc1 has " +
                                                                       "1 replica and 3 nodes: an upgraded node there cannot start while another node " +
                                                                       "of dc1 is down");

        // too few replicas in one data center and too many in the other: both said
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1", "dc2", "4"));
        Run fewerAndAbove = assertReady(run(node));
        assertThat(fewerAndAbove.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                                "'dc1': '1', 'dc2': '4'}: dc1 has 1 replica and 3 nodes: an upgraded " +
                                                                                "node there cannot start while another node of dc1 is down; dc2 has 4 " +
                                                                                "replicas and only 3 nodes, so LOCAL_QUORUM needs 3 replicas up there: an " +
                                                                                "upgraded node there cannot start while another node of dc2 is down" +
                                                                                AUTH_REPLICATION_READ + "; more replicas (3 where a data center has " +
                                                                                "fewer), and as many as its nodes where it has more replicas than nodes, let " +
                                                                                "the upgrade go on while a node is down");

        // a shortfall in the other data center is a warning once nothing blocks
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "1"));
        Run shortfall = assertReady(run(node));
        assertThat(shortfall.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                            "'dc1': '3', 'dc2': '1'}: dc2 has 1 replica and 3 nodes: an upgraded node " +
                                                                            "there cannot start while another node of dc2 is down" + AUTH_REPLICATION_SHORT);

        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        Run ready = assertReady(run(node));
        assertThat(ready.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
    }

    @Test
    public void systemAuthInADataCenterOfOneNodeNeedsOneReplica() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(1).put("data_center", "dc2"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                      "'dc1': '3'}: dc2 (1 node) is not listed" + AUTH_REPLICATION_BLOCKING);

        // every data center listed, one replica in the data center of one node: no finding, no warning
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "1"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1", "dc2", "1"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
    }

    @Test
    public void systemAuthWithMoreReplicasThanNodesWarnsOrBlocksByItsQuorum() throws IOException
    {
        // 4 or 5 replicas over 3 nodes make LOCAL_QUORUM need every node: a warning
        DseNodeFixture node = node();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "5"));
        Run five = assertReady(run(node));
        assertThat(five.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '5'}: " +
                                                                       "dc1 has 5 replicas and only 3 nodes, so LOCAL_QUORUM needs 3 replicas up there: an " +
                                                                       "upgraded node there cannot start while another node of dc1 is down" +
                                                                       AUTH_REPLICATION_ABOVE);
        writeAuthReplication(node, networkTopologyStrategy("dc1", "4"));
        Run four = assertReady(run(node));
        assertThat(four.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(four.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '4'}: " +
                                                                       "dc1 has 4 replicas and only 3 nodes, so LOCAL_QUORUM needs 3 replicas up there: an " +
                                                                       "upgraded node there cannot start while another node of dc1 is down" +
                                                                       AUTH_REPLICATION_ABOVE);
        // 6 replicas over 3 nodes make LOCAL_QUORUM need 4: blocking
        writeAuthReplication(node, networkTopologyStrategy("dc1", "6"));
        Run six = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(six.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '6'}: " +
                                                                      "dc1 has 6 replicas and only 3 nodes, so LOCAL_QUORUM needs 4 replicas up there, " +
                                                                      "more than its nodes" + AUTH_REPLICATION_BLOCKING);

        // 3 replicas in a data center of one node need 2 replicas up there, which it never has
        node.editPeers(peers -> peers.get(1).put("data_center", "o'dc"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2", "o'dc", "3"));
        Run one = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(one.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '2', " +
                                                                      "'o''dc': '3'}: o'dc has 3 replicas and only 1 node, so LOCAL_QUORUM needs 2 " +
                                                                      "replicas up there, more than its nodes" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthInADataCenterOfFourNodesByItsQuorum() throws IOException
    {
        DseNodeFixture node = node();
        addPeer(node, 199, true);
        // 5 replicas over 4 nodes have the LOCAL_QUORUM of 3: one node can be down
        writeAuthReplication(node, networkTopologyStrategy("dc1", "5"));
        Run five = assertReady(run(node));
        assertThat(five.report.peers).hasSize(3);
        assertThat(five.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        // 6 replicas have the LOCAL_QUORUM of 4, every node
        writeAuthReplication(node, networkTopologyStrategy("dc1", "6"));
        Run six = assertReady(run(node));
        assertThat(six.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '6'}: " +
                                                                      "dc1 has 6 replicas and only 4 nodes, so LOCAL_QUORUM needs 4 replicas up there: an " +
                                                                      "upgraded node there cannot start while another node of dc1 is down" +
                                                                      AUTH_REPLICATION_ABOVE);
        // 8 replicas have the LOCAL_QUORUM of 5, more than the nodes
        writeAuthReplication(node, networkTopologyStrategy("dc1", "8"));
        Run eight = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(eight.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '8'}: " +
                                                                        "dc1 has 8 replicas and only 4 nodes, so LOCAL_QUORUM needs 5 replicas up there, " +
                                                                        "more than its nodes" + AUTH_REPLICATION_BLOCKING);
        // 2 replicas: too few, a warning
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2"));
        assertThat(assertReady(run(node)).messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': " +
                                                                                         "'NetworkTopologyStrategy', 'dc1': '2'}: dc1 has 2 replicas " +
                                                                                         "and 4 nodes: an upgraded node there cannot start while " +
                                                                                         "another node of dc1 is down" + AUTH_REPLICATION_SHORT);
    }

    @Test
    public void theOptionalRemedyOfSystemAuthNamesADataCenterOfTwoNodes() throws IOException
    {
        // dc1 of 3 nodes, dc2 of 2 nodes
        DseNodeFixture node = node();
        addPeer(node, 198, true);
        addPeer(node, 199, true);
        node.editPeers(peers -> peers.subList(2, 4).forEach(peer -> peer.put("data_center", "dc2")));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1", "dc2", "1"));
        Run run = assertReady(run(node));
        assertThat(run.report.peers).hasSize(4);
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '1', " +
                                                                      "'dc2': '1'}: dc1 has 1 replica and 3 nodes: an upgraded node there cannot start " +
                                                                      "while another node of dc1 is down" + AUTH_REPLICATION_SHORT);
    }

    @Test
    public void theRemedyOfSystemAuthLeavesOutTheDataCentersOfNoNode() throws IOException
    {
        DseNodeFixture node = node();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "0", "old", "3"));
        Run unknown = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(unknown.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                          "'dc1': '0', 'old': '3'}: dc1 has 0 replicas and 3 nodes" + AUTH_REPLICATION_BLOCKING);

        // and so does the remedy of the warning
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1", "old", "3"));
        Run shortfall = assertReady(run(node));
        assertThat(shortfall.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': " +
                                                                            "'NetworkTopologyStrategy', 'dc1': '1', 'old': '3'}: dc1 has 1 replica " +
                                                                            "and 3 nodes: an upgraded node there cannot start while another node " +
                                                                            "of dc1 is down" + AUTH_REPLICATION_SHORT);
    }

    @Test
    public void systemAuthWithNoDataCenterKnownIsCheckedForItsClassOnly() throws IOException
    {
        DseNodeFixture node = node();
        node.editLocal(local -> local.remove("data_center"));
        node.editPeers(peers -> peers.forEach(peer -> peer.remove("data_center")));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("no data center is known from nodes/local and nodes/peers, so the replication " +
                                                                      "of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '1'}, was checked " +
                                                                      "for its class only, not for the replicas of each data center");

        // SimpleStrategy may be the replication of a single data center: checked by hand too
        writeAuthReplication(node, simpleStrategy());
        Run simple = run(node);
        assertThat(simple.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(simple.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(simple.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("no data center is known from nodes/local and nodes/peers, so the replication " +
                                                                         "of system_auth, {'class': 'SimpleStrategy', 'replication_factor': '1'}, was " +
                                                                         "checked for its class only, not for the replicas of each data center");

        writeAuthReplication(node, networkTopologyStrategy());
        Run nowhere = run(node);
        assertThat(nowhere.codes(Finding.Severity.BLOCKING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(nowhere.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy'}: it " +
                                                                          "lists no data center with a replica" + AUTH_REPLICATION_READ + ", so every " +
                                                                          "data center of the cluster (nodetool status names them) needs replicas of " +
                                                                          "system_auth (with several data centers, NetworkTopologyStrategy listing " +
                                                                          "each), no more in a data center than its nodes can make a LOCAL_QUORUM of, " +
                                                                          "or an upgraded node there cannot start, even with every node up");
    }

    @Test
    public void systemAuthWithANodeOfNoDataCenterIsCheckedAgainstTheOthers() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(1).remove("data_center"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2"));
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                      "replication of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '2'}, " +
                                                                      "was checked against the nodes whose data center is known only");

        writeAuthReplication(node, networkTopologyStrategy("dc1", "0", "dc2", "3"));
        Run problem = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(problem.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                          "'dc1': '0', 'dc2': '3'}: dc1 has 0 replicas and 2 nodes" + AUTH_REPLICATION_BLOCKING);

        // a data center listed with no number that no node counted is in is named, and makes the replication one of several data centers
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "x"));
        Run unnumbered = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(unnumbered.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': " +
                                                                             "'NetworkTopologyStrategy', 'dc1': '3', 'dc2': 'x'}: dc2 is listed " +
                                                                             "with 'x', not a number of replicas" + AUTH_REPLICATION_BLOCKING);

        // SimpleStrategy over the two data centers known still blocks, whatever the data center of the other node
        node.editPeers(peers -> peers.get(0).put("data_center", "dc2"));
        writeAuthReplication(node, simpleStrategy());
        Run simple = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(simple.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', " +
                                                                         "'replication_factor': '1'}: SimpleStrategy does not place replicas in " +
                                                                         "each data center, and nodes/local and nodes/peers name 2 (dc1, dc2), so " +
                                                                         "LOCAL_QUORUM cannot be met in each" + AUTH_REPLICATION_BLOCKING);
        node.editPeers(peers -> peers.get(0).put("data_center", "dc1"));

        // a data center listed that no node counted is in is raised to 3 replicas too, the unknown node perhaps in it
        writeAuthReplication(node, networkTopologyStrategy("dc1", "0", "dc2", "1"));
        assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");

        // with only this node counted, a replication listing another data center alone names both, and the other keyspaces
        node.editPeers(peers -> peers.forEach(peer -> peer.remove("data_center")));
        writeAuthReplication(node, networkTopologyStrategy("dc2", "3"));
        Run other = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(other.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                        "'dc2': '3'}: dc1 (1 node) is not listed" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthWithAShortfallAmongTheNodesCountedIsNamedInTheCheckByHand() throws IOException
    {
        // 3 nodes of dc1 counted, a fourth of no data center: one replica is too few whatever that node's data center
        DseNodeFixture node = node();
        addPeer(node, 199, false);
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                      "replication of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '1'}, " +
                                                                      "was checked against the nodes whose data center is known only; dc1 has 1 " +
                                                                      "replica and at least 3 nodes: an upgraded node there cannot start while " +
                                                                      "another node of dc1 is down" + AUTH_REPLICATION_READ);

        // the nodes counted a lower bound, more replicas than them are no shortfall: the node of no data center may be
        // in dc1
        writeAuthReplication(node, networkTopologyStrategy("dc1", "5"));
        Run above = run(node);
        assertThat(above.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(above.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(above.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                        "replication of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '5'}, " +
                                                                        "was checked against the nodes whose data center is known only");
    }

    @Test
    public void systemAuthWithMoreReplicasThanThreeIsKeptWhereTheDataCenterHasTheNodes() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCenters(1));
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        // two of the three nodes of dc2 moved to dc1: dc1 has 5 nodes, dc2 one
        node.editPeers(peers -> peers.stream().filter(peer -> "dc2".equals(peer.get("data_center"))).limit(2).forEach(peer -> peer.put("data_center", "dc1")));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "5"));
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                      "'dc1': '5'}: dc2 (1 node) is not listed" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void systemAuthWithAReplicationThatCannotBeReadIsLeftToUnloadableKeyspace() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("system_auth").with("durable_writes", true).with("replication", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 9 })));
        Run run = assertBlocked(run(node), "UNLOADABLE_KEYSPACE");
        assertThat(run.messages("UNLOADABLE_KEYSPACE")).contains("system_auth: ");
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("INSPECTION_ERROR");
    }

    @Test
    public void systemAuthReplicationIsNotCappedByTheNodesCountedWhenSomeAreNotKnown() throws IOException
    {
        // dc1 has this node and the peer of no data center, perhaps: 3 replicas there are no problem
        DseNodeFixture node = node();
        node.editPeers(peers -> {
            peers.get(0).put("data_center", "dc2");
            peers.get(1).remove("data_center");
        });
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "1"));
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        // no quorum problem nor shortfall: the nodes counted are a lower bound
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                      "replication of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '3', " +
                                                                      "'dc2': '1'}, was checked against the nodes whose data center is known only");

        // with a problem, the replicas listed are kept as they are, above the nodes counted and above 3
        writeAuthReplication(node, networkTopologyStrategy("dc1", "5"));
        Run problem = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(problem.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                          "'dc1': '5'}: dc2 (1 node) is not listed" + AUTH_REPLICATION_BLOCKING);

        // so is a data center listed above 3 that no node counted is in
        writeAuthReplication(node, networkTopologyStrategy("dc1", "5", "old", "4"));
        assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
    }

    @Test
    public void systemAuthReplicationWithNodesFilesThatCannotBeReadIsAWarning() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(node.metadata.resolve("nodes").resolve("peers"), new byte[]{ (byte) 0xc1, 0, 1, 2 });
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        String hostId = UUID.randomUUID().toString();
        Files.write(node.hints.resolve(hostId + "-1790335633208-v1.hints"), new byte[0]);
        Run run = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(run.messages("UNREADABLE_INPUT")).startsWith("cannot read nodes/peers: cannot decode ")
                                                    .endsWith("; the releases and workloads of the peers cannot be checked");
        // a DSE hints file for a host id of no known node is only said, nodes/peers not being read
        assertThat(run.findings("PENDING_HINTS")).hasSize(1);
        assertThat(run.findings("PENDING_HINTS").get(0).severity).isEqualTo(Finding.Severity.INFO);
        assertThat(run.messages("PENDING_HINTS")).isEqualTo(HINTS_NOT_CHECKED + hostId + ": 1 file(s)" + HINTS_NOT_CHECKED_END);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo(NODES_FILES_NOT_READ + ", so the replication of system_auth, {'class': " +
                                                                      "'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'}, was checked against the " +
                                                                      "nodes whose data center is known only");

        // with a file for this node too, a target known: both said
        Files.write(node.hints.resolve(run.report.node.hostId + "-1790335633208-v1.hints"), new byte[0]);

        // nodes/local missing too: no data center is known
        Files.delete(node.metadata.resolve("nodes").resolve("local"));
        Run noLocal = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(noLocal.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(noLocal.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(noLocal.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo(NODES_FILES_NOT_READ + ", so the replication of system_auth, " +
                                                                          "{'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3'}, was checked for " +
                                                                          "its class only, not for the replicas of each data center");
    }

    @Test
    public void systemAuthReplicationWithNodesLocalMissingIsAWarning() throws IOException
    {
        // nodes/local missing, nodes/peers read: the two peers of dc1 are counted, as a lower bound
        DseNodeFixture noLocalNode = node();
        Files.delete(noLocalNode.metadata.resolve("nodes").resolve("local"));
        writeAuthReplication(noLocalNode, networkTopologyStrategy("dc1", "3"));
        Run noLocal = assertBlocked(run(noLocalNode), "NOT_A_DSE_NODE");
        assertThat(noLocal.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(noLocal.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(noLocal.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo(NODES_FILES_NOT_READ + ", so the replication of system_auth, " +
                                                                          "{'class': 'NetworkTopologyStrategy', 'dc1': '3'}, was checked against the nodes " +
                                                                          "whose data center is known only");
    }

    @Test
    public void aSingleNodeWithoutNodesPeersIsASingleNode() throws IOException
    {
        // a single DSE 6.9.26 node that never had a peer wrote no nodes/peers: nodes/local alone is a single node, said by
        // an info, as a lost file would count this node alone wrongly
        DseNodeFixture node = node();
        Path nodes = node.metadata.resolve("nodes");
        Files.delete(nodes.resolve("peers"));
        writeAuthReplication(node, simpleStrategy());
        writeDseDefaultReplications(node);
        Run run = assertReady(run(node));
        assertThat(run.report.peers).isEmpty();
        assertThat(run.out).contains("Peers in nodes/peers: none (no nodes/peers file, see NO_PEERS_FILE)");
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.findings("KEYSPACE_REPLICATION")).isEmpty();
        assertThat(run.findings("NO_PEERS_FILE")).hasSize(1);
        assertThat(run.findings("NO_PEERS_FILE").get(0).severity).isEqualTo(Finding.Severity.INFO);
        assertThat(run.messages("NO_PEERS_FILE")).isEqualTo("no nodes/peers in " + nodes + ": taken for a node that never had a peer (a single DSE " +
                                                            "6.9.26 node writes none), so the replication checks count this node alone and no " +
                                                            "other node's release, workloads or upgrade state is checked; if nodetool status " +
                                                            "lists other nodes, the file is lost: apply no remedy of SYSTEM_AUTH_REPLICATION " +
                                                            "or KEYSPACE_REPLICATION and report to the upgrade owner");
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("NO_PEERS_FILE", "SYSTEM_AUTH_REPLICATION", "KEYSPACE_REPLICATION");

        // the node's data center counts one node: 3 replicas there are more than it can make a LOCAL_QUORUM of
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run three = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(three.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '3'}: " +
                                                                        "dc1 has 3 replicas and only 1 node, so LOCAL_QUORUM needs 2 replicas up there, " +
                                                                        "more than its nodes" + AUTH_REPLICATION_BLOCKING);
        // the same caveat on a keyspace of which no node holds a replica, whose remedy would drop the data center listed
        writeAuthReplication(node, simpleStrategy());
        writeKeyspaceReplication(node, "system_distributed", networkTopologyStrategy("dc2", "3"));
        Run lost = assertReady(run(node));
        // hints for other nodes on a node with no nodes/peers suggest that the file was lost
        Files.write(node.hints.resolve(UUID.randomUUID() + "-1790335633208-v1.hints"), new byte[0]);
        assertThat(assertReady(run(node)).messages("PENDING_HINTS")).endsWith("; with nodes/peers missing, hints for other nodes suggest that the " +
                                                                              "file was lost: see NO_PEERS_FILE");
        writeKeyspaceReplication(node, "system_distributed", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));

        // DSE's own empty nodes/peers map: no peer, and no such caveat
        Files.copy(DseFixtures.nodesPeersEmpty(), nodes.resolve("peers"));
        Run empty = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(empty.findings("NO_PEERS_FILE")).isEmpty();
        assertThat(empty.messages("PENDING_HINTS")).contains("neither in nodes/local nor in nodes/peers").doesNotContain("with nodes/peers missing");

        // nodes/local missing too: no node is counted, so nothing is said of this one
        Files.delete(nodes.resolve("peers"));
        Files.delete(nodes.resolve("local"));
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        Run neither = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(neither.findings("NO_PEERS_FILE")).isEmpty();
        assertThat(neither.codes(Finding.Severity.BLOCKING)).contains("SYSTEM_AUTH_REPLICATION");
    }

    @Test
    public void nodesPeersBeingRewrittenByDseBlocks() throws IOException
    {
        // DSE rewriting nodes/peers, or interrupted while it did: peers.old holds the peers, which the tool does not take for none
        DseNodeFixture node = node();
        Path nodes = node.metadata.resolve("nodes");
        Files.move(nodes.resolve("peers"), nodes.resolve("peers.old"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run run = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(run.messages("UNREADABLE_INPUT")).isEqualTo(PEERS_OLD_LEFT);
        // not a single node: the nodes counted are a lower bound, so 3 replicas in dc1 are no problem
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION", "NOT_A_DSE_NODE");
        // the peers of peers.old are not used either, and the other keyspaces are not checked, one data center known
        assertThat(run.report.peers).isEmpty();
        assertThat(run.findings("KEYSPACE_REPLICATION")).isEmpty();
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo(NODES_FILES_NOT_READ + ", so the replication of system_auth, {'class': " +
                                                                      "'NetworkTopologyStrategy', 'dc1': '3'}, was checked against the nodes whose " +
                                                                      "data center is known only");
        // a replication that gives no node a replica is said, its remedy unable to tell the mixed phase either
        writeKeyspaceReplication(node, "dse_security", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        Finding security = keyspaceReplication(assertBlocked(run(node), "UNREADABLE_INPUT"), "dse_security");
        assertThat(security.message).isEqualTo("the replication of dse_security is {'class': 'SimpleStrategy', 'replication_factor': '0'}: its " +
                                               "replication_factor is 0, so no node holds a replica of dse_security; " + NODES_FILES_NOT_READ +
                                               ", so it was checked against the nodes whose data center is known only; HCD 2.0 does not read " +
                                               "or write dse_security, which only DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING +
                                               KEYSPACE_REPLICATION_RECOMMENDED);
        node.deletePartitions("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), "dse_security");
        // a replication that blocks: its remedy says that it applies only outside the mixed phase, which the tool cannot tell
        writeAuthReplication(node, networkTopologyStrategy("dc1", "0"));
        assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));

        // peers.txn alone: DSE writing the file for the first time, or interrupted while it did, which nothing recovers
        Files.move(nodes.resolve("peers.old"), nodes.resolve("peers.txn"));
        Run txn = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(txn.messages("UNREADABLE_INPUT")).isEqualTo("cannot read nodes/peers: it is missing and a nodes/peers.txn is left (DSE is " +
                                                               "writing the file for the first time, or was interrupted while it did), so the " +
                                                               "peers of this node are not known; the releases and workloads of the peers cannot " +
                                                               "be checked");
        assertThat(txn.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(txn.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo(run.messages("SYSTEM_AUTH_REPLICATION"));

        // nodes/peers there with a peers.txn left beside it: DSE puts nothing back, so the peers are read, and counted exactly
        Files.copy(nodes.resolve("peers.txn"), nodes.resolve("peers"));
        Run txnLeft = assertReady(run(node));
        assertThat(txnLeft.findings("UNREADABLE_INPUT")).isEmpty();
        assertThat(txnLeft.report.peers).hasSize(2);
        assertThat(txnLeft.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // nodes/peers there with a peers.old left beside it: DSE, and the import of HCD 2.0, put peers.old back at the next start
        Files.copy(nodes.resolve("peers"), nodes.resolve("peers.old"));
        Run oldLeft = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(oldLeft.messages("UNREADABLE_INPUT")).isEqualTo(PEERS_OLD_LEFT);
        // the peers of nodes/peers, which DSE replaces at its next start, are not used: no peer, no check of their releases
        assertThat(oldLeft.report.peers).isEmpty();

        // peers recorded as upgraded, or of another release, in a nodes/peers that peers.old will replace: no mixed phase, no
        // mixed releases; and a DSE hints file for a host id of no known node is only said, the peers not being known
        String hostId = UUID.randomUUID().toString();
        Files.write(node.hints.resolve(hostId + "-1790335633208-v1.hints"), new byte[0]);
        node.editPeers(peers -> {
            peers.get(0).put("release_version", "5.0.7.0-SNAPSHOT");
            peers.get(1).put("release_version", "4.0.0.6926");
        });
        Run stale = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(stale.report.peers).isEmpty();
        assertThat(stale.findings("UPGRADED_PEERS")).isEmpty();
        assertThat(stale.findings("MIXED_RELEASES")).isEmpty();
        assertThat(stale.findings("PENDING_HINTS")).hasSize(1);
        assertThat(stale.findings("PENDING_HINTS").get(0).severity).isEqualTo(Finding.Severity.INFO);
        assertThat(stale.messages("PENDING_HINTS")).isEqualTo(HINTS_NOT_CHECKED + hostId + ": 1 file(s)" + HINTS_NOT_CHECKED_END);
        // the same nodes/peers, trusted once peers.old is gone, gives both
        Files.delete(nodes.resolve("peers.old"));
        Run trusted = run(node);
        assertThat(trusted.report.peers).hasSize(2);
        assertThat(trusted.findings("UPGRADED_PEERS")).isNotEmpty();
        assertThat(trusted.findings("MIXED_RELEASES")).isNotEmpty();
        assertThat(trusted.findings("PENDING_HINTS")).hasSize(1);
        assertThat(trusted.findings("PENDING_HINTS").get(0).severity).isEqualTo(Finding.Severity.WARNING);
        assertThat(trusted.messages("PENDING_HINTS")).startsWith("DSE hints files for host ids neither in nodes/local nor in nodes/peers: " +
                                                                 hostId + ": 1 file(s)");
    }

    @Test
    public void peersFileProblemAndPeersReadFailure() throws IOException
    {
        // as looked at on disk: a missing file, and a file looked at twice, unchanged
        Path folder = temporaryFolder.newFolder().toPath();
        NodeInspector.PeersFileState absent = NodeInspector.PeersFileState.of(folder.resolve("peers"));
        assertThat(absent.exists).isFalse();
        assertThat(absent.error).isNull();
        Path file = Files.write(folder.resolve("peers"), new byte[]{ 1, 2, 3 });
        NodeInspector.PeersFileState present = NodeInspector.PeersFileState.of(file);
        assertThat(present.exists).isTrue();
        assertThat(present.error).isNull();
        assertThat(present.size).isEqualTo(3);
        assertThat(present.sameAs(NodeInspector.PeersFileState.of(file))).isTrue();

        NodeInspector.PeersFileState there = new NodeInspector.PeersFileState(true, 7L, 100, 1000, null);
        NodeInspector.PeersFileState missing = new NodeInspector.PeersFileState(false, null, 0, 0, null);
        String changed = "cannot read nodes/peers: it changed while it was read (DSE wrote or rewrote it), so the peers of this node are not known; the " +
                         "releases and workloads of the peers cannot be checked";
        // appeared, disappeared, or rewritten in place: another file (moved away and back between the two looks), another
        // size, another modification time
        List<NodeInspector.PeersFileState> others = List.of(new NodeInspector.PeersFileState(true, 8L, 100, 1000, null),
                                                            new NodeInspector.PeersFileState(true, 7L, 120, 1000, null),
                                                            new NodeInspector.PeersFileState(true, 7L, 100, 2000, null));
        List<NodeInspector.PeersFileState[]> pairs = new ArrayList<>();
        pairs.add(new NodeInspector.PeersFileState[]{ missing, there });
        pairs.add(new NodeInspector.PeersFileState[]{ there, missing });
        others.forEach(other -> pairs.add(new NodeInspector.PeersFileState[]{ there, other }));
        for (NodeInspector.PeersFileState[] states : pairs)
        {
            Finding finding = NodeInspector.peersFileProblem(states[0], states[1], false, false);
            assertThat(finding).isNotNull();
            assertThat(finding.code).isEqualTo("UNREADABLE_INPUT");
            assertThat(finding.severity).isEqualTo(Finding.Severity.BLOCKING);
            assertThat(finding.message).isEqualTo(changed);
        }
        // attributes that cannot be read are no missing file
        Finding error = NodeInspector.peersFileProblem(there, new NodeInspector.PeersFileState(true, null, 0, 0, "java.io.IOException: denied"),
                                                       false, false);
        assertThat(error.code).isEqualTo("UNREADABLE_INPUT");
        assertThat(error.severity).isEqualTo(Finding.Severity.BLOCKING);
        assertThat(error.message).isEqualTo("cannot read nodes/peers: its attributes cannot be read (java.io.IOException: denied), so the peers of " +
                                            "this node are not known; the releases and workloads of the peers cannot be checked");
        // the error of the first look wins
        Finding first = NodeInspector.peersFileProblem(new NodeInspector.PeersFileState(true, null, 0, 0, "java.io.IOException: first"),
                                                       new NodeInspector.PeersFileState(true, null, 0, 0, "java.io.IOException: second"), false, false);
        assertThat(first.message).contains("(java.io.IOException: first)");
        // unchanged: read (or missing, no peer), and trusted
        assertThat(NodeInspector.peersFileProblem(there, new NodeInspector.PeersFileState(true, 7L, 100, 1000, null), false, false)).isNull();
        assertThat(NodeInspector.peersFileProblem(missing, missing, false, false)).isNull();
        assertThat(NodeInspector.peersFileProblem(there, there, false, true)).isNull();
        assertThat(NodeInspector.peersFileProblem(there, there, true, false).message).isEqualTo(PEERS_OLD_LEFT);

        // a read that failed: the file gone since (moved away by DSE), a peers.old left beside it, or a damaged file
        assertThat(NodeInspector.peersReadFailure("boom", there, missing, true).message).isEqualTo(changed);
        assertThat(NodeInspector.peersReadFailure("boom", there, there, true).message).isEqualTo(PEERS_OLD_LEFT);
        NodeInspector.PeersFileState denied = new NodeInspector.PeersFileState(true, null, 0, 0, "java.io.IOException: denied");
        assertThat(NodeInspector.peersReadFailure("boom", denied, denied, true).message).isEqualTo(PEERS_OLD_LEFT);
        // a file replaced while it was read changed, damaged or not
        assertThat(NodeInspector.peersReadFailure("boom", there, new NodeInspector.PeersFileState(true, 8L, 100, 1000, null), false).message)
            .isEqualTo(changed);
        Finding damaged = NodeInspector.peersReadFailure("boom", there, there, false);
        assertThat(damaged.severity).isEqualTo(Finding.Severity.BLOCKING);
        assertThat(damaged.message).isEqualTo("cannot read nodes/peers: boom; the releases and workloads of the peers cannot be checked");
    }

    @Test
    public void systemAuthReplicationNotFullyCheckedInTheMixedPhaseAsksForTheUpgradeOwner() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        node.editPeers(peers -> peers.get(0).remove("data_center"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                      "replication of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '3'}, " +
                                                                      "was checked against the nodes whose data center is known only");
    }

    @Test
    public void systemAuthReplicationShortInTheMixedPhaseOnlyStatesTheRisk() throws IOException
    {
        // DSE's default in the one data center of the mixed cluster: a warning, which asks for no change in the mixed
        // phase
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        writeAuthReplication(node, simpleStrategy());
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        // no "more replicas" either: the replication stays as it is
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '1'}: " +
                                                                      "dc1 has 1 replica and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_READ);

        // short in both data centers of the two-data-center cluster
        DseNodeFixture twoDataCenters = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCentersMixed(1));
        Files.write(twoDataCenters.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        writeAuthReplication(twoDataCenters, networkTopologyStrategy("dc1", "1", "dc2", "2"));
        Run both = run(twoDataCenters);
        assertThat(both.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(both.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(both.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '1', " +
                                                                       "'dc2': '2'}: dc1 has 1 replica and 3 nodes: an upgraded node there cannot start " +
                                                                       "while another node of dc1 is down; dc2 has 2 replicas and 3 nodes: an upgraded " +
                                                                       "node there cannot start while another node of dc2 is down" + AUTH_REPLICATION_READ);

        // too many replicas: the warning does not say how many would do either
        DseNodeFixture above = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        writeAuthReplication(above, networkTopologyStrategy("dc1", "5"));
        Run five = run(above);
        assertThat(five.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(five.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(five.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '5'}: " +
                                                                       "dc1 has 5 replicas and only 3 nodes, so LOCAL_QUORUM needs 3 replicas up there: an " +
                                                                       "upgraded node there cannot start while another node of dc1 is down" +
                                                                       AUTH_REPLICATION_READ);

        // EverywhereStrategy with a node of no data center: its check by hand, and no change in the mixed phase
        DseNodeFixture everywhere = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        addPeer(everywhere, 199, false);
        writeAuthReplication(everywhere, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run ring = run(everywhere);
        assertThat(ring.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(ring.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(ring.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                       "replication of system_auth, {'class': 'EverywhereStrategy'}, was checked for " +
                                                                       "its class only, not for the replicas of each data center");

        // with a node of no data center, the check by hand keeps the risk of the shortfall among the nodes counted
        DseNodeFixture uncounted = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        addPeer(uncounted, 199, false);
        writeAuthReplication(uncounted, networkTopologyStrategy("dc1", "1"));
        Run byHand = run(uncounted);
        assertThat(byHand.codes(Finding.Severity.BLOCKING)).doesNotContain("SYSTEM_AUTH_REPLICATION");
        assertThat(byHand.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(byHand.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the data center of 1 node is not known from nodes/local and nodes/peers, so the " +
                                                                         "replication of system_auth, {'class': 'NetworkTopologyStrategy', 'dc1': '1'}, " +
                                                                         "was checked against the nodes whose data center is known only; dc1 has 1 " +
                                                                         "replica and at least 3 nodes: an upgraded node there cannot start while " +
                                                                         "another node of dc1 is down" + AUTH_REPLICATION_READ);
    }

    @Test
    public void systemAuthReplicationInTheMixedPhaseBlocksAndAsksForTheUpgradeOwner() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        writeAuthReplication(node, networkTopologyStrategy("dc1", "0"));
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                      "'dc1': '0'}: dc1 has 0 replicas and 3 nodes" + AUTH_REPLICATION_BLOCKING);

        // more replicas than the 3 nodes can make a LOCAL_QUORUM of
        writeAuthReplication(node, networkTopologyStrategy("dc1", "6"));
        Run above = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(above.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                        "'dc1': '6'}: dc1 has 6 replicas and only 3 nodes, so LOCAL_QUORUM needs 4 " +
                                                                        "replicas up there, more than its nodes" + AUTH_REPLICATION_BLOCKING);

        // with a node of no data center: what blocks whatever its data center still blocks
        DseNodeFixture uncounted = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        addPeer(uncounted, 199, false);
        writeAuthReplication(uncounted, networkTopologyStrategy("dc1", "0"));
        Run lowerBound = assertBlocked(run(uncounted), "SYSTEM_AUTH_REPLICATION");
        assertThat(lowerBound.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': " +
                                                                             "'NetworkTopologyStrategy', 'dc1': '0'}: dc1 has 0 replicas and 3 " +
                                                                             "nodes" + AUTH_REPLICATION_BLOCKING);

        // the mixed phase of the two-data-center cluster, the data center of the upgraded nodes not listed
        DseNodeFixture twoDataCenters = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCentersMixed(1));
        Files.write(twoDataCenters.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        writeAuthReplication(twoDataCenters, networkTopologyStrategy("dc1", "3"));
        Run mixed = assertBlocked(run(twoDataCenters), "SYSTEM_AUTH_REPLICATION");
        assertThat(mixed.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', " +
                                                                        "'dc1': '3'}: dc2 (3 nodes) is not listed" + AUTH_REPLICATION_BLOCKING);

        // and with a shortfall in the data center listed, named after what blocks
        writeAuthReplication(twoDataCenters, networkTopologyStrategy("dc1", "1"));
        Run both = assertBlocked(run(twoDataCenters), "SYSTEM_AUTH_REPLICATION");
        assertThat(both.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '1'}: " +
                                                                       "dc2 (3 nodes) is not listed" + AUTH_REPLICATION_BLOCKING + "; besides, dc1 has " +
                                                                       "1 replica and 3 nodes: an upgraded node there cannot start while another node " +
                                                                       "of dc1 is down");

        // SimpleStrategy over its two data centers
        writeAuthReplication(twoDataCenters, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        Run simple = assertBlocked(run(twoDataCenters), "SYSTEM_AUTH_REPLICATION");
        assertThat(simple.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', " +
                                                                         "'replication_factor': '3'}: SimpleStrategy does not place replicas in " +
                                                                         "each data center, and nodes/local and nodes/peers name 2 (dc1, dc2), so " +
                                                                         "LOCAL_QUORUM cannot be met in each" + AUTH_REPLICATION_BLOCKING);
    }

    @Test
    public void otherSystemKeyspacesOnASingleNodeOnDseDefaultsGiveNothing() throws IOException
    {
        // a single-node installation on DSE's defaults: system_auth with one replica, system_distributed with 3, system_traces with 2,
        // DSE's empty nodes/peers map
        DseNodeFixture node = node();
        Files.copy(DseFixtures.nodesPeersEmpty(), node.metadata.resolve("nodes").resolve("peers"), StandardCopyOption.REPLACE_EXISTING);
        writeAuthReplication(node, simpleStrategy());
        writeDseDefaultReplications(node);
        Run run = assertReady(run(node));
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.findings("KEYSPACE_REPLICATION")).isEmpty();
    }

    @Test
    public void otherSystemKeyspacesInOneDataCenterOfThreeNodesStayAsTheyAre() throws IOException
    {
        // DSE's defaults on the 3 nodes of dc1: system_auth warns, as graded on its own; the others are not checked with one data center
        DseNodeFixture node = node();
        writeAuthReplication(node, simpleStrategy());
        writeDseDefaultReplications(node);
        Run run = assertReady(run(node));
        assertThat(run.codes(Finding.Severity.WARNING)).contains("SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '1'}: " +
                                                                      "dc1 has 1 replica and 3 nodes: an upgraded node there cannot start while another " +
                                                                      "node of dc1 is down" + AUTH_REPLICATION_SHORT);
        assertThat(run.findings("KEYSPACE_REPLICATION")).isEmpty();

        // nor with a replication that would be short with several data centers
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "1"));
        assertThat(assertReady(run(node)).findings("KEYSPACE_REPLICATION")).isEmpty();

        // but a replication that gives no node a replica is said, with one data center too
        writeKeyspaceReplication(node, "system_distributed", networkTopologyStrategy("old", "3"));
        Run old = assertReady(run(node));
        assertThat(old.findings("KEYSPACE_REPLICATION")).hasSize(1);
        assertThat(keyspaceReplication(old, "system_distributed").message)
            .isEqualTo("the replication of system_distributed is {'class': 'NetworkTopologyStrategy', 'old': '3'}: dc1 (3 nodes) is not listed, so " +
                       "no node holds a replica of system_distributed; " + DISTRIBUTED_USE + KEYSPACE_REPLICATION_NOT_BLOCKING +
                       KEYSPACE_REPLICATION_RECOMMENDED);
        writeKeyspaceReplication(node, "system_traces", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        assertThat(keyspaceReplication(assertReady(run(node)), "system_traces").message)
            .isEqualTo("the replication of system_traces is {'class': 'SimpleStrategy', 'replication_factor': '0'}: its replication_factor is 0, " +
                       "so no node holds a replica of system_traces; " + TRACES_USE + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
    }

    @Test
    public void systemDistributedOnSimpleStrategyWithTwoDataCentersWarns() throws IOException
    {
        DseNodeFixture node = twoDataCenterNode();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        writeDseDefaultReplications(node);
        Run run = assertReady(run(node));
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.codes(Finding.Severity.WARNING)).contains("KEYSPACE_REPLICATION");
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("KEYSPACE_REPLICATION");
        // one warning per keyspace on SimpleStrategy; those on EverywhereStrategy stay as they are
        assertThat(run.findings("KEYSPACE_REPLICATION")).extracting(f -> f.message.substring(0, f.message.indexOf(" is ")))
                                                        .containsExactly("the replication of dse_leases", "the replication of dse_perf",
                                                                         "the replication of dse_security", "the replication of system_distributed",
                                                                         "the replication of system_traces");
        Finding distributed = keyspaceReplication(run, "system_distributed");
        assertThat(distributed.message).isEqualTo("the replication of system_distributed is {'class': 'SimpleStrategy', 'replication_factor': '3'}: " +
                                                  "SimpleStrategy does not place replicas in each data center, and nodes/local and nodes/peers name " +
                                                  "2 (dc1, dc2)" + NO_REPLICA_OF_PART + "system_distributed; " + DISTRIBUTED_USE +
                                                  KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
        assertThat(keyspaceReplication(run, "system_traces").message)
            .isEqualTo("the replication of system_traces is {'class': 'SimpleStrategy', 'replication_factor': '2'}: SimpleStrategy does not place " +
                       "replicas in each data center, and nodes/local and nodes/peers name 2 (dc1, dc2)" + NO_REPLICA_OF_PART + "system_traces; " +
                       TRACES_USE + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
        // a DSE keyspace, which HCD 2.0 does not use
        Finding leases = keyspaceReplication(run, "dse_leases");
        assertThat(leases.message).isEqualTo("the replication of dse_leases is {'class': 'SimpleStrategy', 'replication_factor': '1'}: " +
                                             "SimpleStrategy does not place replicas in each data center, and nodes/local and nodes/peers " +
                                             "name 2 (dc1, dc2)" + NO_REPLICA_OF_PART + "dse_leases; HCD 2.0 does not read or write dse_leases, " +
                                             "which only DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // with 3 replicas in each data center, nothing is left to say
        for (String keyspace : List.of("system_distributed", "system_traces", "dse_security", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        Run ready = assertReady(run(node));
        assertThat(ready.findings("KEYSPACE_REPLICATION")).isEmpty();
    }

    @Test
    public void dseKeyspaceOnNetworkTopologyStrategyMissingADataCenterWarns() throws IOException
    {
        DseNodeFixture node = twoDataCenterNode();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        for (String keyspace : List.of("system_distributed", "system_traces", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3"));
        Run run = assertReady(run(node));
        assertThat(run.findings("KEYSPACE_REPLICATION")).hasSize(1);
        assertThat(run.codes(Finding.Severity.WARNING)).contains("KEYSPACE_REPLICATION");
        Finding security = keyspaceReplication(run, "dse_security");
        assertThat(security.message).isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '3'}: dc2 (3 nodes) is " +
                                               "not listed, so dc2 holds no replica of dse_security; HCD 2.0 does not read or write dse_security, " +
                                               "which only DSE uses" +
                                               KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // at 0 in a data center with nodes
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3", "dc2", "0"));
        assertThat(keyspaceReplication(assertReady(run(node)), "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '0'}: dc2 has 0 replicas and 3 " +
                       "nodes, so dc2 holds no replica of dse_security; HCD 2.0 does not read or write dse_security, which only DSE " +
                       "uses" + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // no replica in any data center of the nodes: no node holds a replica, whatever a data center of no node holds
        String dseOnly = "; HCD 2.0 does not read or write dse_security, which only DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING +
                         KEYSPACE_REPLICATION_RECOMMENDED;
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy());
        assertThat(keyspaceReplication(assertReady(run(node)), "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy'}: dc1 (3 nodes) is not listed; dc2 (3 nodes) is not " +
                       "listed, so no node holds a replica of dse_security" + dseOnly);
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "0", "dc2", "0"));
        assertThat(keyspaceReplication(assertReady(run(node)), "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '0', 'dc2': '0'}: dc1 has 0 replicas and 3 " +
                       "nodes; dc2 has 0 replicas and 3 nodes, so no node holds a replica of dse_security" + dseOnly);
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "0", "dc2", "0", "old", "3"));
        Run old = assertReady(run(node));
        assertThat(keyspaceReplication(old, "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '0', 'dc2': '0', 'old': '3'}: dc1 has 0 " +
                       "replicas and 3 nodes; dc2 has 0 replicas and 3 nodes, so no node holds a replica of dse_security" + dseOnly);

        // with the data center of a node not known: no data center listed, so no node holds a replica; a data center of no
        // node listed with replicas, which the unknown node may be in, so only the data centers known hold none
        addPeer(node, 198, false);
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy());
        assertThat(keyspaceReplication(assertReady(run(node)), "dse_security").message)
            .startsWith("the replication of dse_security is {'class': 'NetworkTopologyStrategy'}: dc1 (3 nodes) is not listed; dc2 (3 nodes) is not " +
                        "listed, so no node holds a replica of dse_security; the data center of 1 node is not known");
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("old", "3"));
        assertThat(keyspaceReplication(assertReady(run(node)), "dse_security").message)
            .startsWith("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'old': '3'}: dc1 (3 nodes) is not listed; dc2 (3 " +
                        "nodes) is not listed, so dc1 and dc2 hold no replica of dse_security; the data center of 1 node is not known");
        node.editPeers(peers -> peers.remove(peers.size() - 1));

        // a data center without replicas and a low count in another: the remedy is not optional
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "1"));
        Run both = assertReady(run(node));
        assertThat(keyspaceReplication(both, "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '1'}: dc2 (3 nodes) is not listed, so dc2 " +
                       "holds no replica of dse_security; dc1 has 1 replica and 3 nodes, fewer than the 3 recommended" + dseOnly);

        // fewer than the 3 replicas recommended in a data center of 3 nodes: 1, or 2
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "1", "dc2", "3"));
        Run fewer = assertReady(run(node));
        assertThat(keyspaceReplication(fewer, "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '1', 'dc2': '3'}: dc1 has 1 replica and 3 " +
                       "nodes, fewer than the 3 recommended; HCD 2.0 does not read or write dse_security, which only DSE uses" +
                       KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3", "dc2", "2"));
        Run two = assertReady(run(node));
        assertThat(keyspaceReplication(two, "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '2'}: dc2 has 2 replicas and 3 " +
                       "nodes, fewer than the 3 recommended; HCD 2.0 does not read or write dse_security, which only DSE uses" +
                       KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // no shortfall in a data center of 2 nodes with 1 replica, nor in one of 1 node, and nothing for more replicas than nodes
        // (6 on 3 nodes, 4 on 2 nodes, 2 on 1 node, which LOCAL_QUORUM would never meet, or 5 on 3 nodes, which it would only
        // with every node up)
        node.editPeers(peers -> peers.stream().filter(peer -> "dc2".equals(peer.get("data_center"))).findFirst().get().put("data_center", "dc3"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "2", "dc3", "1"));
        for (String keyspace : List.of("system_distributed", "system_traces", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, networkTopologyStrategy("dc1", "3", "dc2", "2", "dc3", "1"));
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3", "dc2", "1", "dc3", "1"));
        writeKeyspaceReplication(node, "dse_leases", networkTopologyStrategy("dc1", "6", "dc2", "4", "dc3", "2"));
        writeKeyspaceReplication(node, "dse_perf", networkTopologyStrategy("dc1", "5", "dc2", "2", "dc3", "1"));
        Run small = assertReady(run(node));
        assertThat(small.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(small.findings("KEYSPACE_REPLICATION")).isEmpty();

        // with the data center of a node not known, the data centers known are checked against the nodes counted
        addPeer(node, 199, false);
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3", "dc2", "2"));
        Run uncounted = assertReady(run(node));
        assertThat(keyspaceReplication(uncounted, "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '2'}: dc3 (1 node) is not listed" +
                       ", so dc3 holds no replica of dse_security; " +
                       "the data center of 1 node is not known from nodes/local and nodes/peers, so it was checked against the nodes whose data " +
                       "center is known only; HCD 2.0 does not read or write dse_security, which only DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING +
                       KEYSPACE_REPLICATION_RECOMMENDED);

        // nothing short among the nodes counted: no finding, the upgrade step says what was checked, and the remedy of
        // system_auth asks for the check by hand of these keyspaces too
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3", "dc2", "2", "dc3", "1"));
        Run enough = assertReady(run(node));
        assertThat(enough.findings("KEYSPACE_REPLICATION")).isEmpty();
    }

    @Test
    public void otherSystemKeyspacesNotCheckedWithOneDataCenterKnownAndANodeOfNoDataCenter() throws IOException
    {
        // dc1 known, one node of no data center: there may be several data centers, which the tool cannot tell
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(1).remove("data_center"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "1"));
        Run run = assertReady(run(node));
        assertThat(run.findings("KEYSPACE_REPLICATION")).isEmpty();

        // a keyspace whose replication cannot be read is named
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("dse_perf").with("durable_writes", true).with("replication", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 9 })));
        writeKeyspaceReplication(node, "dse_perf", simpleStrategy());

        // a replication that gives no node a replica is said all the same
        writeKeyspaceReplication(node, "dse_security", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        Run zero = assertReady(run(node));
        assertThat(keyspaceReplication(zero, "dse_security").message)
            .isEqualTo("the replication of dse_security is {'class': 'SimpleStrategy', 'replication_factor': '0'}: its replication_factor is 0, so " +
                       "no node holds a replica of dse_security; the data center of 1 node is not known from nodes/local and nodes/peers, so it " +
                       "was checked against the nodes whose data center is known only; HCD 2.0 does not read or write dse_security, which only " +
                       "DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
    }

    @Test
    public void aHintsDirectoryThatCannotBeListedIsNotCheckedInTheUpgradeStep() throws IOException
    {
        DseNodeFixture node = node();
        Files.setPosixFilePermissions(node.hints, PosixFilePermissions.fromString("-w-------"));
        try
        {
            Assume.assumeFalse("the directory is still readable (the tests run as root)", Files.isReadable(node.hints));
            Run run = run(node);
            assertThat(run.messages("PENDING_HINTS")).contains("cannot list the hints directory");
        }
        finally
        {
            Files.setPosixFilePermissions(node.hints, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    public void otherSystemKeyspacesChosenByNameAndClass() throws IOException
    {
        DseNodeFixture node = twoDataCenterNode();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        for (String keyspace : List.of("system_distributed", "dse_security", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        // solr_admin and any other system_* keyspace are checked, on SimpleStrategy or NetworkTopologyStrategy
        writeKeyspaceReplication(node, "solr_admin", simpleStrategy());
        writeKeyspaceReplication(node, "system_backups", networkTopologyStrategy("dc1", "3"));
        // a keyspace named system_* that is not DSE's: checked, without saying that only DSE uses it
        writeKeyspaceReplication(node, "system_custom", networkTopologyStrategy("dc1", "3", "dc2", "1"));
        // a SimpleStrategy with no replication_factor
        writeKeyspaceReplication(node, "system_traces", Map.of("class", SIMPLE_STRATEGY));
        // a user keyspace, and a DSE Graph keyspace named dse_*, which GRAPH_KEYSPACE blocks on, are not checked
        writeKeyspaceReplication(node, "test_ks", simpleStrategy());
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("dse_graphs").with("durable_writes", true).with("replication", simpleStrategy()).with("graph_engine", "Core"));
        // the keyspaces of the DSE features HCD 2.0 does not support, which NON_CORE_KEYSPACE blocks on, are not: DSE
        // Analytics' dse_analytics and a DSEFS keyspace named in dse.yaml
        writeKeyspaceReplication(node, "dse_analytics", simpleStrategy());
        node.editYaml("dse.yaml", yaml -> section(yaml, "dsefs_options").put("keyspace_name", "dse_files"));
        writeKeyspaceReplication(node, "dse_files", simpleStrategy());
        Run run = assertBlocked(run(node), "NON_CORE_KEYSPACE");
        assertThat(run.codes(Finding.Severity.BLOCKING)).contains("GRAPH_KEYSPACE");
        assertThat(run.findings("KEYSPACE_REPLICATION")).extracting(f -> f.message.substring(0, f.message.indexOf(" is ")))
                                                        .containsExactly("the replication of solr_admin", "the replication of system_backups",
                                                                         "the replication of system_custom", "the replication of system_traces");
        assertThat(keyspaceReplication(run, "system_custom").message)
            .isEqualTo("the replication of system_custom is {'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '1'}: dc2 has 1 replica and 3 " +
                       "nodes, fewer than the 3 recommended; HCD 2.0 itself does not use system_custom (its clients may)" +
                       KEYSPACE_REPLICATION_NOT_BLOCKING +
                       KEYSPACE_REPLICATION_RECOMMENDED);
        assertThat(keyspaceReplication(run, "solr_admin").message)
            .isEqualTo("the replication of solr_admin is {'class': 'SimpleStrategy', 'replication_factor': '1'}: SimpleStrategy does not place " +
                       "replicas in each data center, and nodes/local and nodes/peers name 2 (dc1, dc2)" + NO_REPLICA_OF_PART + "solr_admin; " +
                       "HCD 2.0 does not read or write solr_admin, which only DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING +
                       KEYSPACE_REPLICATION_RECOMMENDED);
        assertThat(keyspaceReplication(run, "system_backups").message)
            .isEqualTo("the replication of system_backups is {'class': 'NetworkTopologyStrategy', 'dc1': '3'}: dc2 (3 nodes) is not listed, " +
                       "so dc2 holds no replica of system_backups; HCD 2.0 does not read or write system_backups, which only DSE uses" +
                       KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
        assertThat(keyspaceReplication(run, "system_traces").message)
            .isEqualTo("the replication of system_traces is {'class': 'SimpleStrategy'}: it has no replication_factor; SimpleStrategy does not " +
                       "place replicas in each data center, and nodes/local and nodes/peers name 2 (dc1, dc2), so no node holds a replica of " +
                       "system_traces; " + TRACES_USE + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // a value that is no number
        writeKeyspaceReplication(node, "system_backups", networkTopologyStrategy("dc1", "3", "dc2", "x"));
        assertThat(keyspaceReplication(run(node), "system_backups").message)
            .isEqualTo("the replication of system_backups is {'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': 'x'}: dc2 is listed with 'x', " +
                       "not a number of replicas, so dc2 holds no replica of system_backups; HCD 2.0 does not read or write system_backups, which only " +
                       "DSE uses" +
                       KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // a data center of no node listed with a value that is no number: wrong, but no data center of the nodes lacks replicas
        writeKeyspaceReplication(node, "system_backups", networkTopologyStrategy("dc1", "3", "dc2", "3", "old", "x"));
        assertThat(keyspaceReplication(run(node), "system_backups").message)
            .isEqualTo("the replication of system_backups is {'class': 'NetworkTopologyStrategy', 'dc1': '3', 'dc2': '3', 'old': 'x'}: old is " +
                       "listed with 'x', not a number of replicas; HCD 2.0 does not read or write system_backups, which only DSE uses" +
                       KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);

        // a replication factor of 0
        writeKeyspaceReplication(node, "system_traces", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        assertThat(keyspaceReplication(run(node), "system_traces").message)
            .isEqualTo("the replication of system_traces is {'class': 'SimpleStrategy', 'replication_factor': '0'}: its replication_factor is 0; " +
                       "SimpleStrategy does not place replicas in each data center, and nodes/local and nodes/peers name 2 (dc1, dc2), so no node " +
                       "holds a replica of system_traces; " + TRACES_USE + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
    }

    @Test
    public void otherSystemKeyspacesOnSimpleStrategyWithAReplicaOnEveryNodeAreNotWarnedAbout() throws IOException
    {
        // two data centers of one node on DSE's defaults: system_distributed (3 replicas) and system_traces (2) have a
        // replica on each node, so in each data center; DSE's keyspaces, at 1, do not
        DseNodeFixture node = node();
        node.editPeers(peers -> {
            peers.remove(1);
            peers.get(0).put("data_center", "dc2");
        });
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1", "dc2", "1"));
        writeDseDefaultReplications(node);
        Run run = assertReady(run(node));
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.findings("KEYSPACE_REPLICATION")).extracting(f -> f.message.substring(0, f.message.indexOf(" is ")))
                                                        .containsExactly("the replication of dse_leases", "the replication of dse_perf",
                                                                         "the replication of dse_security");
        // system_auth, on SimpleStrategy over the two data centers, is SYSTEM_AUTH_REPLICATION's only
        writeAuthReplication(node, simpleStrategy());
        Run auth = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(auth.findings("KEYSPACE_REPLICATION")).noneMatch(f -> f.message.startsWith("the replication of system_auth "));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1", "dc2", "1"));

        // with a node of no data center, the nodes counted are a lower bound: no replica on every node is known
        addPeer(node, 199, false);
        Run uncounted = run(node);
        assertThat(uncounted.findings("KEYSPACE_REPLICATION")).extracting(f -> f.message.substring(0, f.message.indexOf(" is ")))
                                                              .containsExactly("the replication of dse_leases", "the replication of dse_perf",
                                                                               "the replication of dse_security",
                                                                               "the replication of system_distributed",
                                                                               "the replication of system_traces");
        assertThat(keyspaceReplication(uncounted, "system_distributed").message)
            .isEqualTo("the replication of system_distributed is {'class': 'SimpleStrategy', 'replication_factor': '3'}: SimpleStrategy does not " +
                       "place replicas in each data center, and nodes/local and nodes/peers name 2 (dc1, dc2)" + NO_REPLICA_OF_PART +
                       "system_distributed; the data center of 1 node is not known from nodes/local and nodes/peers, so it was checked against " +
                       "the nodes whose data center is known only; " + DISTRIBUTED_USE + KEYSPACE_REPLICATION_NOT_BLOCKING +
                       KEYSPACE_REPLICATION_RECOMMENDED);
    }

    @Test
    public void otherSystemKeyspaceWithAReplicationThatCannotBeReadIsLeftToUnloadableKeyspace() throws IOException
    {
        DseNodeFixture node = twoDataCenterNode();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        for (String keyspace : List.of("system_distributed", "system_traces", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("dse_security").with("durable_writes", true).with("replication", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 9 })));
        Run run = assertBlocked(run(node), "UNLOADABLE_KEYSPACE");
        assertThat(run.messages("UNLOADABLE_KEYSPACE")).contains("dse_security: ");
        assertThat(run.findings("KEYSPACE_REPLICATION")).isEmpty();
        assertThat(run.findings("INSPECTION_ERROR")).isEmpty();
    }

    @Test
    public void otherSystemKeyspacesWithNodesLocalMissing() throws IOException
    {
        // nodes/peers names dc1 (2 nodes) and dc2 (3): the other keyspaces are checked against the nodes counted
        DseNodeFixture node = twoDataCenterNode();
        Files.delete(node.metadata.resolve("nodes").resolve("local"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        writeDseDefaultReplications(node);
        Run run = assertBlocked(run(node), "NOT_A_DSE_NODE");
        Finding leases = keyspaceReplication(run, "dse_leases");
        assertThat(leases.message).isEqualTo("the replication of dse_leases is {'class': 'SimpleStrategy', 'replication_factor': '1'}: " +
                                             "SimpleStrategy does not place replicas in each data center, and nodes/local and nodes/peers " +
                                             "name 2 (dc1, dc2)" + NO_REPLICA_OF_PART + "dse_leases; " + NODES_FILES_NOT_READ + ", so it was " +
                                             "checked against the nodes whose data center is known only; HCD 2.0 does not read or write " +
                                             "dse_leases, which only DSE uses" + KEYSPACE_REPLICATION_NOT_BLOCKING + KEYSPACE_REPLICATION_RECOMMENDED);
        // a DSE hints file for a host id of no known node, which may be this node's, is only said
        String hostId = UUID.randomUUID().toString();
        Files.write(node.hints.resolve(hostId + "-1790335633208-v1.hints"), new byte[0]);
        Run hints = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(hints.messages("PENDING_HINTS")).isEqualTo(HINTS_NOT_CHECKED + hostId + ": 1 file(s)" + HINTS_NOT_CHECKED_END);
    }

    @Test
    public void otherSystemKeyspaceAbsentFromTheSchemaGivesNothing() throws IOException
    {
        DseNodeFixture node = twoDataCenterNode();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        writeDseDefaultReplications(node);
        // as on a cluster that never had system_traces
        node.deletePartitions("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), "system_traces");
        Run run = assertReady(run(node));
        assertThat(run.findings("KEYSPACE_REPLICATION")).hasSize(4).noneMatch(f -> f.message.contains("system_traces"));

        // EverywhereStrategy, a replica on every node, stays as it is: with the others on it, none is checked
        for (String keyspace : List.of("system_distributed", "dse_security", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        Run everywhere = assertReady(run(node));
        assertThat(everywhere.findings("KEYSPACE_REPLICATION")).isEmpty();
    }

    @Test
    public void otherSystemKeyspacesInTheMixedPhaseAskForNoChange() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCentersMixed(1));
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        writeDseDefaultReplications(node);
        writeKeyspaceReplication(node, "dse_security", networkTopologyStrategy("dc1", "3"));
        Run run = run(node);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("KEYSPACE_REPLICATION", "SYSTEM_AUTH_REPLICATION");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("KEYSPACE_REPLICATION");
        Finding distributed = keyspaceReplication(run, "system_distributed");
        assertThat(distributed.message).isEqualTo("the replication of system_distributed is {'class': 'SimpleStrategy', 'replication_factor': '3'}: " +
                                                  "SimpleStrategy does not place replicas in each data center, and nodes/local and nodes/peers name " +
                                                  "2 (dc1, dc2)" + NO_REPLICA_OF_PART + "system_distributed; " + DISTRIBUTED_USE +
                                                  KEYSPACE_REPLICATION_NOT_BLOCKING);
        Finding security = keyspaceReplication(run, "dse_security");
        assertThat(security.message).isEqualTo("the replication of dse_security is {'class': 'NetworkTopologyStrategy', 'dc1': '3'}: dc2 (3 nodes) is " +
                                               "not listed, so dc2 holds no replica of dse_security; HCD 2.0 does not read or write dse_security, " +
                                               "which only DSE uses" +
                                               KEYSPACE_REPLICATION_NOT_BLOCKING);
    }

    @Test
    public void systemAuthMissingFromTheSchemaBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.deletePartitions("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), "system_auth");
        Run run = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(run.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the schema read from this node's sstables has no system_auth keyspace, which DSE " +
                                                                      "creates at its first start, so its replication cannot be checked");
    }

    @Test
    public void aUserTypeHcd20CannotLoadBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "types", KEYSPACES_KEY, List.of("type_name"),
                       row("lab", "geo").with("field_names", List.of("place")).with("field_types", List.of("'com.example.marshal.NoSuchType'")));
        Run run = assertBlocked(run(node), "UNLOADABLE_TYPE");
        assertThat(run.messages("UNLOADABLE_TYPE")).contains("lab: ").contains("com.example.marshal.NoSuchType");
    }

    @Test
    public void aDroppedColumnOfATypeHcd20CannotLoadBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "dropped_columns", KEYSPACES_KEY, COLUMNS_KEY,
                       row("lab", "wide", "old").with("dropped_time", new Date(1)).with("kind", "regular")
                                                .with("type", "'com.example.marshal.NoSuchType'"));
        Run run = assertBlocked(run(node), "UNLOADABLE_TABLE");
        assertThat(run.messages("UNLOADABLE_TABLE")).contains("dropped columns of a type HCD 2.0 cannot load").contains("lab.wide.old");
    }

    @Test
    public void aFunctionInAnotherLanguageBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "functions", KEYSPACES_KEY, FUNCTIONS_KEY, function("lab", "py", "python"));
        Run run = assertBlocked(run(node), "UDF_LANGUAGE");
        assertThat(run.messages("UDF_LANGUAGE")).contains("lab.py(int) (language python)");
    }

    @Test
    public void aPartitionerHcd20DoesNotHaveBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("partitioner", "com.example.NoSuchPartitioner"));
        Run run = assertBlocked(run(node), "UNLOADABLE_CLASS");
        assertThat(run.messages("UNLOADABLE_CLASS")).contains("the partitioner com.example.NoSuchPartitioner");
    }

    @Test
    public void otherDseSecurityClassesBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("authorizer", "com.datastax.bdp.cassandra.auth.CustomAuthorizer"));
        Run run = assertBlocked(run(node), "AUTH_SCHEME");
        assertThat(run.messages("AUTH_SCHEME")).contains("authorizer com.datastax.bdp.cassandra.auth.CustomAuthorizer");
    }

    @Test
    public void schemePermissionsBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> section(yaml, "authentication_options").put("scheme_permissions", true));
        Run run = assertBlocked(run(node), "SCHEME_PERMISSIONS");
        assertThat(run.messages("SCHEME_PERMISSIONS"))
        .isEqualTo("authentication_options.scheme_permissions is true in dse.yaml");
    }

    @Test
    public void anEncryptedCommitLogBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> section(yaml, "transparent_data_encryption_options").put("enabled", true));
        Run run = assertBlocked(run(node), "TDE_COMMITLOG");
        assertThat(run.findings("TDE_COMMITLOG")).hasSize(1);
        assertThat(run.messages("TDE_COMMITLOG"))
        .isEqualTo("transparent_data_encryption_options.enabled is true in DSE's cassandra.yaml");
    }

    /**
     * HINTS_COMPRESSION: DSE's cassandra.yaml sets hints_compression, so DSE writes compressed hints files, which HCD 2.0
     * cannot convert; the key written with no value, an empty list or an empty string is no compression.
     */
    @Test
    public void hintsCompressionBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("hints_compression", List.of(Map.of("class_name", "LZ4Compressor", "parameters", List.of(Map.of())))));
        Run run = assertBlocked(run(node), "HINTS_COMPRESSION");
        assertThat(run.findings("HINTS_COMPRESSION")).hasSize(1);
        assertThat(run.messages("HINTS_COMPRESSION"))
        .isEqualTo("DSE's cassandra.yaml sets hints_compression (class_name LZ4Compressor)");

        DseNodeFixture other = node();
        other.editYaml("cassandra.yaml", yaml -> yaml.put("hints_compression", "SnappyCompressor"));
        assertThat(assertBlocked(run(other), "HINTS_COMPRESSION").messages("HINTS_COMPRESSION"))
        .isEqualTo("DSE's cassandra.yaml sets hints_compression (SnappyCompressor)");

        for (Object unset : new Object[]{ null, List.of(), "" })
        {
            DseNodeFixture plain = node();
            plain.editYaml("cassandra.yaml", yaml -> yaml.put("hints_compression", unset));
            assertThat(assertReady(run(plain)).findings("HINTS_COMPRESSION")).as(String.valueOf(unset)).isEmpty();
        }
        assertThat(NodeInspector.isSetValue(Map.of())).isFalse();
        assertThat(NodeInspector.isSetValue(" ")).isFalse();
        assertThat(NodeInspector.isSetValue(Map.of("class_name", "LZ4Compressor"))).isTrue();
    }

    /**
     * HINTS_COMPRESSION from the hints files themselves: a DSE hints file whose header records a compression blocks, so
     * that the files written before hints_compression was removed are found, and so does a file DSE encrypted while
     * system_info_encryption was enabled in dse.yaml, whose header records the encryption as a compression (TDE_TABLE blocks
     * too while the setting is on); the parameters are named, never their values. A header that cannot be read is a warning.
     */
    @Test
    public void compressedDseHintsFilesBlock() throws IOException
    {
        DseNodeFixture node = node();
        String compressed = UUID.randomUUID() + "-1790335633208-v1.hints";
        writeDseHintsHeader(node.hints.resolve(compressed), "{\"compression\":{\"class_name\":\"LZ4Compressor\",\"parameters\":{\"secret\":\"s3cr3t\"}}}");
        String plain = UUID.randomUUID() + "-1790335633209-v1.hints";
        writeDseHintsHeader(node.hints.resolve(plain), "{}");
        Run run = assertBlocked(run(node), "HINTS_COMPRESSION");
        assertThat(run.messages("HINTS_COMPRESSION"))
        .isEqualTo("DSE hints files compressed or encrypted: " + compressed + " (compression)");
        assertThat(run.out).doesNotContain("s3cr3t");
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("HINTS_UNREADABLE");
        assertThat(NodeInspector.hintsFileParameters(node.hints.resolve(plain))).isEmpty();
        // the header as this software's own HintsDescriptor writes it, with DSE's version, and DSE's own file
        Path written = node.hints.resolve(UUID.randomUUID() + "-1790335633211-v1.hints");
        Files.write(written, HintsDescriptorBytes.header(UUID.randomUUID(), -1, 1790335633211L, "LZ4Compressor"));
        assertThat(NodeInspector.hintsFileParameters(written)).containsOnlyKeys("compression");
        assertThat(NodeInspector.hintsFileParameters(DseFixtures.hintsFile(DseVersion.DSE_6_8_65))).isEmpty();

        // a file DSE encrypted while system_info_encryption was enabled, the setting off since: its header records DSE's
        // encrypting compressor
        DseNodeFixture encryptedNode = node();
        String encrypted = UUID.randomUUID() + "-1790335633212-v1.hints";
        writeDseHintsHeader(encryptedNode.hints.resolve(encrypted),
                            "{\"compression\":{\"class_name\":\"org.apache.cassandra.io.compress.EncryptingLZ4Compressor\"," +
                            "\"parameters\":{\"cipher_algorithm\":\"AES\",\"secret_key_strength\":\"128\"," +
                            "\"key_provider\":\"com.datastax.bdp.cassandra.crypto.LocalFileSystemKeyProviderFactory\"," +
                            "\"secret_key_file\":\"/etc/dse/conf/system/k3y-s3cr3t\"}}}");
        Run encryptedRun = assertBlocked(run(encryptedNode), "HINTS_COMPRESSION");
        assertThat(encryptedRun.messages("HINTS_COMPRESSION"))
        .isEqualTo("DSE hints files compressed or encrypted: " + encrypted + " (compression)");
        assertThat(encryptedRun.codes(Finding.Severity.BLOCKING)).containsExactly("HINTS_COMPRESSION");
        assertThat(encryptedRun.out).doesNotContain("EncryptingLZ4Compressor").doesNotContain("LocalFileSystemKeyProviderFactory")
                                     .doesNotContain("/etc/dse/conf/system").doesNotContain("k3y-s3cr3t");
        // the same file with system_info_encryption still on: the setting blocks too, as TDE_TABLE
        DseNodeFixture stillEncrypting = node();
        stillEncrypting.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        Files.copy(encryptedNode.hints.resolve(encrypted), stillEncrypting.hints.resolve(encrypted));
        Run stillEncryptingRun = assertBlocked(run(stillEncrypting), "HINTS_COMPRESSION");
        assertThat(stillEncryptingRun.messages("HINTS_COMPRESSION")).isEqualTo(encryptedRun.messages("HINTS_COMPRESSION"));
        assertThat(stillEncryptingRun.codes(Finding.Severity.BLOCKING)).containsExactlyInAnyOrder("TDE_TABLE", "HINTS_COMPRESSION");
        assertThat(stillEncryptingRun.out).doesNotContain("EncryptingLZ4Compressor").doesNotContain("LocalFileSystemKeyProviderFactory")
                                          .doesNotContain("/etc/dse/conf/system").doesNotContain("k3y-s3cr3t");

        // a header cut short, or damaged: not known, a warning
        DseNodeFixture cut = node();
        String damaged = UUID.randomUUID() + "-1790335633210-v1.hints";
        Files.write(cut.hints.resolve(damaged), new byte[]{ (byte) 0xff, (byte) 0xff, (byte) 0xff });
        Run cutRun = assertReady(run(cut));
        assertThat(cutRun.messages("HINTS_UNREADABLE")).contains(damaged + " (EOFException");
        Path flipped = cut.hints.resolve(damaged);
        writeDseHintsHeader(flipped, "{}");
        byte[] bytes = Files.readAllBytes(flipped);
        bytes[5] ^= 1;
        Files.write(flipped, bytes);
        assertThat(assertReady(run(cut)).messages("HINTS_UNREADABLE")).contains(damaged + " (IOException: the checksum of its header does not match)");
        // parameters that are not JSON: the message does not quote them
        writeDseHintsHeader(flipped, "{\"compression\": s3cr3t}");
        assertThat(assertReady(run(cut)).messages("HINTS_UNREADABLE"))
        .contains(damaged + " (IOException: its parameters are not valid JSON)")
        .doesNotContain("s3cr3t");
    }

    /** The header of a DSE hints file, as DSE writes it: version -1, a timestamp, a host id and the parameters given as JSON. */
    private static void writeDseHintsHeader(Path file, String parametersJson) throws IOException
    {
        byte[] parameters = parametersJson.getBytes(StandardCharsets.UTF_8);
        UUID hostId = UUID.randomUUID();
        CRC32 crc = new CRC32();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes))
        {
            out.writeInt(-1);
            FBUtilities.updateChecksumInt(crc, -1);
            for (long value : new long[]{ 1790335633208L, hostId.getMostSignificantBits(), hostId.getLeastSignificantBits() })
            {
                out.writeLong(value);
                FBUtilities.updateChecksumInt(crc, (int) (value & 0xFFFFFFFFL));
                FBUtilities.updateChecksumInt(crc, (int) (value >>> 32));
            }
            out.writeInt(parameters.length);
            FBUtilities.updateChecksumInt(crc, parameters.length);
            out.writeInt((int) crc.getValue());
            out.write(parameters);
            crc.update(parameters, 0, parameters.length);
            out.writeInt((int) crc.getValue());
        }
        Files.write(file, bytes.toByteArray());
    }

    /** Neither a password of DSE's configuration nor a malformed line holding one is printed or written to the report. */
    @Test
    @SuppressWarnings("unchecked")
    public void noSecretOfTheConfigurationIsReported() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> {
            Map<String, Object> encryption = (Map<String, Object>) yaml.get("server_encryption_options");
            encryption.put("internode_encryption", "all");
            encryption.put("keystore_password", "keystore-s3cr3t");
            encryption.put("truststore_password", "truststore-s3cr3t");
            section(yaml, "client_encryption_options").put("keystore_password", "client-s3cr3t");
        });
        Path json = temporaryFolder.getRoot().toPath().resolve("secrets.json");
        Run run = assertReady(run(json, node.args()));
        String report = new String(Files.readAllBytes(json), StandardCharsets.UTF_8);
        for (String secret : List.of("keystore-s3cr3t", "truststore-s3cr3t", "client-s3cr3t"))
            assertThat(run.out + run.err + report).as(secret).doesNotContain(secret);

        // a dse.yaml the YAML parser refuses on the line of a password: where, not the line
        DseNodeFixture malformed = node();
        Files.write(malformed.conf.resolve("dse.yaml"), "ldap_options:\n  search_password: \"ldap-s3cr3t\n  server_host: [\n".getBytes(StandardCharsets.UTF_8));
        Path malformedJson = temporaryFolder.getRoot().toPath().resolve("malformed.json");
        Run malformedRun = assertBlocked(run(malformedJson, malformed.args()), "UNREADABLE_INPUT");
        assertThat(malformedRun.messages("UNREADABLE_INPUT")).contains("cannot read dse.yaml").contains("not valid YAML").contains("at line ");
        String malformedReport = new String(Files.readAllBytes(malformedJson), StandardCharsets.UTF_8);
        assertThat(malformedRun.out + malformedRun.err + malformedReport).doesNotContain("ldap-s3cr3t");
    }

    /** The JSON report is written through a temporary file of its own, which does not stay; a report that cannot be written is an error. */
    @Test
    public void theReportIsWrittenWholeOrNotAtAll() throws IOException
    {
        DseNodeFixture node = node();
        Path directory = temporaryFolder.newFolder().toPath();
        Path json = directory.resolve("report.json");
        assertReady(run(json, node.args()));
        try (Stream<Path> files = Files.list(directory))
        {
            assertThat(files.map(p -> p.getFileName().toString()).collect(Collectors.toList())).containsExactly("report.json");
        }
        Run missing = run(directory.resolve("no-such-directory").resolve("report.json"), node.args());
        assertThat(missing.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(missing.err).contains("the inspection failed: ");
        // the findings are printed all the same
        assertThat(missing.out).contains("Result: READY");
        assertThat(directory.resolve("no-such-directory")).doesNotExist();
    }

    /** DSE's YAML 1.1 booleans: a quoted yes is true for DSE, so a setting the tool blocks on is not missed. */
    @Test
    public void aSettingDseReadsAsTrueBlocksWhateverItsSpelling() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> section(yaml, "authorization_options").put("allow_row_level_security", "yes"));
        assertBlocked(run(node), "ROW_LEVEL_ACCESS");
        assertThat(NodeLayout.isTrue(" On ")).isTrue();
        assertThat(NodeLayout.isTrue("1")).isFalse();
        assertThat(NodeLayout.isFalse("Off")).isTrue();
        assertThat(NodeLayout.isFalse(null)).isFalse();
    }

    @Test
    public void theOlderSearchIndexClassBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       row("lab", "wide", "old_solr").with("kind", "CUSTOM")
                                                     .with("options", Map.of("class_name", "com.datastax.bdp.cassandra.index.solr.SolrSecondaryIndex", "target", "v")));
        Run run = assertBlocked(run(node), "SEARCH_INDEX");
        assertThat(run.messages("SEARCH_INDEX")).contains("lab.wide.old_solr (com.datastax.bdp.cassandra.index.solr.SolrSecondaryIndex)");
    }

    @Test
    public void peersOfAReleaseThatIsNeitherDse6NorHcd20Block() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> {
            peers.get(0).put("release_version", "3.11.17");
            peers.get(1).put("release_version", "4.0.11.0");
        });
        Run run = assertBlocked(run(node), "PEER_RELEASE");
        assertThat(run.messages("PEER_RELEASE")).contains("(release 3.11.17)").contains("(release 4.0.11.0)");
        assertThat(run.report.peers).noneMatch(p -> p.upgraded);
        assertThat(run.codes(Finding.Severity.INFO)).doesNotContain("UPGRADED_PEERS");
    }

    @Test
    public void sstablesInATableDirectoryWithoutIdAndNewerBigVersionsBlock() throws IOException
    {
        DseNodeFixture node = node();
        Path legacy = Files.createDirectories(node.data.resolve("lab").resolve("legacy"));
        Files.write(legacy.resolve("mc-1-big-Data.db"), new byte[0]);
        Path table = Files.createDirectories(node.data.resolve("lab").resolve(WIDE));
        Files.write(table.resolve("nb-2-big-Data.db"), new byte[0]);
        Files.write(table.resolve("ad-3-bti-Data.db"), new byte[0]);
        Run run = assertBlocked(run(node), "SSTABLE_FORMAT");
        assertThat(run.messages("SSTABLE_FORMAT")).contains(NodeInspector.BIG_FORMAT + ": lab.legacy: 1 (mc-1-big-Data.db)")
                                                  .contains(NodeInspector.NEWER_BIG + ": lab.wide: 1 (nb-2-big-Data.db)");
        assertThat(run.messages("OLDER_TRIE")).contains("lab.wide: 1 (ad-3-bti-Data.db)");
        // the empty files have no TOC.txt either
        assertThat(run.messages("SSTABLE_WITHOUT_TOC")).contains("lab.legacy: 1 (mc-1-big-Data.db)");

        DseNodeFixture foreign = node();
        Path foreignTable = Files.createDirectories(foreign.data.resolve("lab").resolve(WIDE));
        Files.write(foreignTable.resolve("oa-1-big-Data.db"), new byte[0]);
        assertThat(assertBlocked(run(foreign), "SSTABLE_FORMAT").messages("SSTABLE_FORMAT"))
        .contains(NodeInspector.NEWER_BIG + ": lab.wide: 1 (oa-1-big-Data.db)");
    }

    /** An sstable without its TOC.txt, as DSE's zero-copy streaming leaves one, crashes the first start. */
    @Test
    public void sstablesWithoutTocBlockWithTheirCountPerTable() throws IOException
    {
        DseNodeFixture node = node();
        Path legacy = Files.createDirectories(node.data.resolve("lab").resolve("legacy"));
        Files.write(legacy.resolve("mc-1-big-Data.db"), new byte[0]);
        Path table = Files.createDirectories(node.data.resolve("lab").resolve(WIDE));
        Files.write(table.resolve("bb-3-bti-Data.db"), new byte[0]);
        Files.write(table.resolve("bb-6-bti-Data.db"), new byte[0]);
        Run run = assertBlocked(run(node), "SSTABLE_WITHOUT_TOC");
        assertThat(run.findings("SSTABLE_WITHOUT_TOC")).hasSize(1);
        assertThat(run.messages("SSTABLE_WITHOUT_TOC")).startsWith(NodeInspector.WITHOUT_TOC + ": ")
                                                       .contains("lab.legacy: 1 (mc-1-big-Data.db)")
                                                       .contains("lab.wide: 2 (bb-3-bti-Data.db, ...)");
    }

    @Test
    public void unreadableInputsBlock() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(node.metadata.resolve("nodes").resolve("peers"), new byte[]{ (byte) 0x92, (byte) 0xc1 });
        Run run = assertBlocked(run(node, "--data-dir", node.data.toString(), "--data-dir", node.root.resolve("no-such-directory").toString()),
                                "UNREADABLE_INPUT");
        assertThat(run.messages("UNREADABLE_INPUT")).contains("cannot read nodes/peers").contains("no-such-directory does not exist");
    }

    @Test
    public void aNodesDirectoryTheToolMayNotReadIsUnreadableNotAbsent() throws IOException
    {
        DseNodeFixture node = node();
        Path nodes = node.metadata.resolve("nodes");
        Files.setPosixFilePermissions(nodes, PosixFilePermissions.fromString("-w-------"));
        try
        {
            Assume.assumeFalse("the directory is still readable (the tests run as root)", Files.isReadable(nodes));
            Run run = assertBlocked(run(node), "INSPECTION_ERROR");
            assertThat(run.messages("INSPECTION_ERROR")).contains("the inspection of the metadata directory failed");
            assertThat(run.messages("UNREADABLE_INPUT")).contains("cannot read nodes/local").contains("cannot read nodes/peers");
            assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("NOT_A_DSE_NODE");
            // the other parts still ran
            assertThat(run.report.inputs).containsKey("live_sstable_bytes");
        }
        finally
        {
            Files.setPosixFilePermissions(nodes, PosixFilePermissions.fromString("rwx------"));
        }
    }

    @Test
    public void schemaTheToolCannotReadBlocks() throws IOException
    {
        DseNodeFixture corrupt = node();
        try (Stream<Path> files = Files.walk(corrupt.data.resolve("system_schema")))
        {
            for (Path data : files.filter(p -> p.toString().contains("/tables-") && p.getFileName().toString().endsWith("-Data.db")).collect(Collectors.toList()))
                Files.write(data, new byte[]{ 0, 1, 2, 3 });
        }
        Run corrupted = assertBlocked(run(corrupt), "UNREADABLE_SCHEMA");
        assertThat(corrupted.messages("UNREADABLE_SCHEMA")).contains("cannot read system_schema.tables");
    }

    @Test
    public void anSSTableWithoutTocIsReadWithoutWritingOne() throws IOException
    {
        DseNodeFixture node = node();
        Path toc;
        try (Stream<Path> files = Files.walk(node.data.resolve("system_schema")))
        {
            toc = files.filter(p -> p.toString().contains("/keyspaces-") && p.getFileName().toString().endsWith("-TOC.txt")).findFirst().orElseThrow();
        }
        Files.delete(toc);
        Map<String, String> before = node.fingerprint();
        Run run = assertBlocked(run(node), "SSTABLE_WITHOUT_TOC");
        assertThat(node.fingerprint()).as("the tool wrote to the node's files").isEqualTo(before);
        assertThat(toc).doesNotExist();
        assertThat(run.messages("SSTABLE_WITHOUT_TOC")).contains(toc.getFileName().toString().replace("-TOC.txt", ""))
                                                       .startsWith("sstables without a TOC.txt: ");
    }

    @Test
    public void theUpgradeMarkerIsANoteThatHoldsAfterTheLastRollbackToo() throws IOException
    {
        // the marker a rolled-back node keeps, whether other nodes still run HCD 2.0 or not: a note, not a finding that
        // changes the result, and its text does not say that the cluster is mixed
        DseNodeFixture node = node();
        Path marker = node.metadata.resolve(DseUpgradeMarker.FILE_NAME);
        Files.write(marker, "DSE 6 in-place upgrade in progress on this node since 2026-10-20T20:06:13.281Z\n".getBytes(StandardCharsets.UTF_8));
        Run run = assertReady(run(node));
        String text = "the upgrade marker " + marker + " exists";
        assertThat(run.findings("MIXED_PHASE_MARKER")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.INFO);
        assertThat(run.messages("MIXED_PHASE_MARKER")).isEqualTo(text);
        assertThat(run.codes(Finding.Severity.INFO)).doesNotContain("UPGRADED_PEERS");

        Files.write(marker, new byte[0]);
        assertThat(assertReady(run(node)).messages("MIXED_PHASE_MARKER")).isEqualTo(text + " (empty)");

        Files.delete(marker);
        assertThat(assertReady(run(node)).codes(Finding.Severity.INFO)).doesNotContain("MIXED_PHASE_MARKER");
    }

    @Test
    public void theImportMarkerOfAnEarlierRunIsANote() throws IOException
    {
        // the marker of the import of DSE's node metadata, left in nodes/ by a run of HCD 2.0 that was rolled back
        DseNodeFixture node = node();
        assertThat(assertReady(run(node)).codes(Finding.Severity.INFO)).doesNotContain("NODE_RAN_HCD");
        Path marker = node.metadata.resolve("nodes").resolve(".imported-by-hcd");
        Files.write(marker, "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        Run run = assertReady(run(node));
        assertThat(run.findings("NODE_RAN_HCD")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.INFO);
        assertThat(run.messages("NODE_RAN_HCD"))
        .isEqualTo("the metadata directory " + node.metadata + " holds files of an earlier run of HCD 2.0");

        // a directory of that name is no marker, as for HCD 2.0
        Files.delete(marker);
        Files.createDirectory(marker);
        assertThat(assertReady(run(node)).codes(Finding.Severity.INFO)).doesNotContain("NODE_RAN_HCD");
        Files.delete(marker);
    }

    @Test
    public void anInterruptedRewriteOfNodesLocalBlocks() throws IOException
    {
        DseNodeFixture node = node();
        Path nodes = node.metadata.resolve("nodes");
        Files.move(nodes.resolve("local"), nodes.resolve("local.old"));
        Run run = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(run.messages("NOT_A_DSE_NODE")).contains("but a nodes/local.old");
    }

    // ---- more warnings ----

    @Test
    public void aRowLevelResourceWithoutPermissionsIsNoGrant() throws IOException
    {
        // as the startup check reads it: a rows/ row with no permissions grants nothing; its delegation is still reported
        DseNodeFixture node = node();
        node.writeRows("system_auth", "role_permissions", ROLE_KEY, RESOURCE_KEY,
                       row("analyst", "rows/tenant1/data/lab/wide").with("grantables", Set.of("SELECT")));
        Run run = assertReady(run(node));
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("ROW_LEVEL_ACCESS");
        assertThat(run.messages("DELEGATION")).contains("role 'analyst' on rows/tenant1/data/lab/wide: [SELECT]");
    }

    @Test
    public void withoutAnyGrantTheSecurityStepNamesWhatWasRead() throws IOException
    {
        DseNodeFixture node = node();
        List<Object> roles = new ArrayList<>();
        for (UntypedResultSet.Row row : DseTableReader.read(List.of(new File(node.data)), "system_auth", "role_permissions",
                                                            ROLE_KEY, RESOURCE_KEY).rows)
            if (!roles.contains(row.getString("role")))
                roles.add(row.getString("role"));
        node.deletePartitions("system_auth", "role_permissions", ROLE_KEY, RESOURCE_KEY, roles.toArray());
        Run run = assertReady(run(node));
        assertThat(run.report.accessControls.rolePermissionsRows).isZero();
    }

    @Test
    public void anUnreadableRolePermissionsTableBlocks() throws IOException
    {
        DseNodeFixture node = node();
        corruptData(rolePermissionsDirectory(node));
        Run run = assertBlocked(run(node), "UNREADABLE_SCHEMA");
        assertThat(run.messages("UNREADABLE_SCHEMA")).contains("cannot read system_auth.role_permissions");
        assertThat(run.report.accessControls.rolePermissionsRows).isNull();
    }

    @Test
    public void anUnreadableOptionalSchemaTableLeavesTheStepsIncomplete() throws IOException
    {
        DseNodeFixture indexes = node();
        corruptData(schemaTableDirectory(indexes, "indexes"));
        Run run = assertBlocked(run(indexes), "UNREADABLE_SCHEMA");
        assertThat(run.messages("UNREADABLE_SCHEMA")).contains("cannot read system_schema.indexes");

        DseNodeFixture views = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), true);
        corruptData(schemaTableDirectory(views, "views"));
        Run viewsRun = assertBlocked(run(views), "UNREADABLE_SCHEMA");
        assertThat(viewsRun.findings("UNREADABLE_SCHEMA")).hasSize(1);
        assertThat(viewsRun.messages("UNREADABLE_SCHEMA")).contains("cannot read system_schema.views");
    }

    @Test
    public void anSSTableOfTheBigFormatIsNotOpened() throws IOException
    {
        // opening a big sstable loads its summary, which may delete Summary.db or rewrite TOC.txt: the tool refuses it
        DseNodeFixture node = node();
        node.writeRows(BigFormat.getInstance(), "system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("big_written").with("durable_writes", true).with("replication", simpleStrategy()));
        Map<String, String> before = node.fingerprint();
        Run run = assertBlocked(run(node), "UNREADABLE_SCHEMA");
        assertThat(node.fingerprint()).as("the tool wrote to the node's files").isEqualTo(before);
        assertThat(run.messages("UNREADABLE_SCHEMA")).contains("format, which this tool does not read: run nodetool upgradesstables on DSE first");
        assertThat(run.codes(Finding.Severity.BLOCKING)).contains("SSTABLE_FORMAT");
    }

    /**
     * The index classes an upgraded node refuses, by the test of its startup check: not found, or not usable; SAI,
     * by its name or DSE 6.8's, is not.
     */
    @Test
    public void anIndexClassTheNodeRefusesBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY,
                       customIndex("not_an_index", "java.lang.String"),
                       customIndex("abstract_index", "org.apache.cassandra.index.internal.CassandraIndex"),
                       customIndex("interface_index", "org.apache.cassandra.index.Index"),
                       customIndex("missing_index", "com.example.MissingIndex"),
                       customIndex("sai_index", "StorageAttachedIndex"),
                       customIndex("dse_sai_index", "com.datastax.bdp.index.StorageAttachedIndex"),
                       customIndex("stub_index", StubIndex.class.getName()),
                       customIndex("package_index", PackageIndex.class.getName()),
                       customIndex("no_constructor_index", NoConstructorIndex.class.getName()));
        Run run = assertBlocked(run(node), "UNLOADABLE_CLASS");
        String cannotLoad = " is not an index class HCD 2.0 can load)";
        assertThat(run.messages("UNLOADABLE_CLASS"))
        .startsWith("indexes of a class HCD 2.0 cannot load: ")
        .contains("lab.wide.package_index (" + PackageIndex.class.getName() + cannotLoad)
        .contains("lab.wide.no_constructor_index (" + NoConstructorIndex.class.getName() + cannotLoad)
        .doesNotContain("lab.wide.stub_index")
        .contains("lab.wide.abstract_index (org.apache.cassandra.index.internal.CassandraIndex" + cannotLoad)
        .contains("lab.wide.interface_index (org.apache.cassandra.index.Index" + cannotLoad)
        .contains("lab.wide.missing_index (com.example.MissingIndex)")
        .contains("lab.wide.not_an_index (java.lang.String" + cannotLoad)
        .doesNotContain("lab.wide.sai_index")
        .doesNotContain("lab.wide.dse_sai_index")
        .endsWith("; an upgraded node refuses to start with them");
    }

    static class PackageIndex extends StubIndex
    {
        public PackageIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }
    }

    public static class NoConstructorIndex extends StubIndex
    {
        public NoConstructorIndex()
        {
            super(null, null);
        }
    }

    private static DseNodeFixture.SchemaRow customIndex(String name, String className)
    {
        return row("lab", "wide", name).with("kind", "CUSTOM")
                                       .with("options", Map.of("class_name", className, "target", "v"));
    }

    @Test
    public void triggersWarn() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "triggers", KEYSPACES_KEY, List.of("table_name", "trigger_name"),
                       row("lab", "wide", "audit\u0007log").with("options", Map.of("class", "com.example.AuditTrigger")));
        Run run = assertReady(run(node));
        assertThat(run.messages("TRIGGER")).isEqualTo("triggers: lab.wide.audit\\u0007log (class com.example.AuditTrigger)");
        // a character beyond the basic multilingual plane takes eight digits, so that no digit after it reads as its own
        assertThat(SchemaInspector.safe("tag\uDB40\uDC01" + "1")).isEqualTo("tag\\U000e00011");
    }

    @Test
    public void theToolAsksForAFlushOfTheTablesItReadsWhateverTheCommitLog() throws IOException
    {
        // a running DSE node always has a commit log segment, and so has a drained one: the segments tell nothing
        DseNodeFixture node = node();
        DseFixtures.unpackCommitLogSegment(DseVersion.DSE_6_8_65, node.commitLog);
        Run run = assertReady(run(node));
        assertThat(run.messages("SSTABLES_ONLY")).endsWith("run nodetool flush system_schema && nodetool flush system_auth " +
                                                           "(two commands, one keyspace each) right before the tool");
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("COMMITLOG_VERSION");
    }

    @Test
    public void aSchemaWithoutKeyspaceBlocks() throws IOException
    {
        DseNodeFixture node = node();
        @SuppressWarnings("unchecked")
        List<String> keyspaces = (List<String>) ((Map<String, Object>) assertReady(run(node)).report.inputs.get("schema")).get("keyspace_names");
        node.deletePartitions("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), keyspaces.toArray());
        Run run = assertBlocked(run(node), "UNREADABLE_SCHEMA");
        assertThat(run.messages("UNREADABLE_SCHEMA")).contains("system_schema.keyspaces holds no row");
    }

    @Test
    public void aMissingRolePermissionsTableWarnsAndAnEmptyOneIsANote() throws IOException
    {
        DseNodeFixture missing = node();
        deleteTree(rolePermissionsDirectory(missing));
        Run run = assertReady(run(missing));
        assertThat(run.messages("NO_ROLE_PERMISSIONS")).contains("no data directory holds system_auth.role_permissions");
        assertThat(run.codes(Finding.Severity.WARNING)).contains("NO_ROLE_PERMISSIONS");

        DseNodeFixture empty = node();
        Path directory = rolePermissionsDirectory(empty);
        try (Stream<Path> files = Files.list(directory))
        {
            for (Path file : files.collect(Collectors.toList()))
                Files.delete(file);
        }
        Run emptyRun = assertReady(run(empty));
        assertThat(emptyRun.codes(Finding.Severity.INFO)).contains("NO_ROLE_PERMISSIONS");
        assertThat(emptyRun.codes(Finding.Severity.WARNING)).doesNotContain("NO_ROLE_PERMISSIONS");
        assertThat(emptyRun.report.accessControls.rolePermissionsRows).isZero();
    }

    @Test
    public void aSchemaTableInADirectoryWithoutIdIsRead() throws IOException
    {
        DseNodeFixture node = node();
        Path keyspaces;
        try (Stream<Path> tables = Files.list(node.data.resolve("system_schema")))
        {
            keyspaces = tables.filter(p -> p.getFileName().toString().startsWith("keyspaces-")).findFirst().orElseThrow();
        }
        Files.move(keyspaces, keyspaces.resolveSibling("keyspaces"));
        Run run = assertReady(run(node));
        @SuppressWarnings("unchecked")
        List<String> names = (List<String>) ((Map<String, Object>) run.report.inputs.get("schema")).get("keyspace_names");
        assertThat(names).contains("lab", "system_auth", "solr_admin");
    }

    @Test
    public void aTransitionalAuthenticationModeWarns() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> section(yaml, "authentication_options").put("transitional_mode", "permissive"));
        Run run = assertReady(run(node));
        assertThat(run.messages("TRANSITIONAL_MODE")).contains("transitional_mode is permissive");
    }

    @Test
    public void moreSnitchesAreMapped() throws IOException
    {
        DseNodeFixture noDelegate = node();
        noDelegate.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
        Run unknown = assertReady(run(noDelegate));
        assertThat(unknown.messages("SNITCH")).contains("DseDelegateSnitch delegating to an unknown snitch")
                                              .doesNotContain("null");

        DseNodeFixture gossiping = node();
        gossiping.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
        gossiping.editYaml("dse.yaml", yaml -> yaml.put("delegated_snitch", "org.apache.cassandra.locator.GossipingPropertyFileSnitch"));
        Files.write(gossiping.conf.resolve("cassandra-rackdc.properties"), "dc=dc1\nrack=rack9\n".getBytes(StandardCharsets.UTF_8));
        Run delegated = assertReady(run(gossiping));
        assertThat(delegated.messages("IDENTITY_MISMATCH")).contains("rack=rack9 but nodes/local records dc1/rack1");

        DseNodeFixture custom = node();
        custom.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.example.NoSuchSnitch"));
        Run customRun = assertReady(run(custom));
        assertThat(customRun.messages("SNITCH")).isEqualTo("the snitch com.example.NoSuchSnitch is not in HCD 2.0");
    }

    @Test
    public void aDelegatedSnitchHcd20DoesNotHaveWarns() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
        node.editYaml("dse.yaml", yaml -> yaml.put("delegated_snitch", "com.example.NoSuchSnitch"));
        Run run = assertReady(run(node));
        assertThat(run.messages("SNITCH"))
        .isEqualTo("the snitch com.datastax.bdp.snitch.DseDelegateSnitch delegating to com.example.NoSuchSnitch " +
                   "is not in HCD 2.0");
    }

    @Test
    public void aMissingRackdcFileIsANoteForASnitchThatDoesNotReadIt() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.remove("endpoint_snitch"));
        Files.delete(node.conf.resolve("cassandra-rackdc.properties"));
        Run run = assertReady(run(node));
        assertThat(run.findings("UNREADABLE_INPUT")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.INFO);
        assertThat(run.messages("UNREADABLE_INPUT")).endsWith(", which the snitch DseSimpleSnitch does not read");

        DseNodeFixture gossiping = node();
        Files.delete(gossiping.conf.resolve("cassandra-rackdc.properties"));
        Run gossipingRun = assertReady(run(gossiping));
        assertThat(gossipingRun.findings("UNREADABLE_INPUT")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
    }

    @Test
    public void bigSstablesWithTheirTocBlockWithoutATocFinding() throws IOException
    {
        DseNodeFixture node = node();
        Path table = Files.createDirectories(node.data.resolve("lab").resolve(WIDE));
        Files.write(table.resolve("mc-1-big-Data.db"), new byte[0]);
        Files.write(table.resolve("mc-1-big-TOC.txt"), new byte[0]);
        Run run = assertBlocked(run(node), "SSTABLE_FORMAT");
        assertThat(run.findings("SSTABLE_WITHOUT_TOC")).isEmpty();
    }

    @Test
    public void anSSTableBeingWrittenIsNoFinding() throws IOException
    {
        DseNodeFixture node = node();
        try (SSTableTxnWriter writer = node.startWriting("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                                                         row("being_written").with("durable_writes", true).with("replication", simpleStrategy())))
        {
            List<Path> inProgress;
            try (Stream<Path> files = Files.walk(node.data.resolve("system_schema")))
            {
                inProgress = files.filter(p -> p.getFileName().toString().contains("-900000-")).collect(Collectors.toList());
            }
            assertThat(inProgress).as("the sstable being written").anyMatch(p -> p.toString().endsWith("-Data.db"))
                                  .noneMatch(p -> p.toString().endsWith("-TOC.txt"));
            Run run = assertReady(run(node));
            assertThat(run.findings("SSTABLE_WITHOUT_TOC")).isEmpty();
            @SuppressWarnings("unchecked")
            List<String> names = (List<String>) ((Map<String, Object>) run.report.inputs.get("schema")).get("keyspace_names");
            assertThat(names).doesNotContain("being_written");
            writer.abort();
        }
    }

    @Test
    public void aSolrDataDirectoryIsNotCountedAsSstables() throws IOException
    {
        DseNodeFixture node = node();
        @SuppressWarnings("unchecked")
        Map<String, Object> before = (Map<String, Object>) assertReady(run(node)).report.inputs.get("live_sstable_bytes");
        // directly in the directory of the core: walked as a table directory, its files would count
        Path core = Files.createDirectories(node.data.resolve("solr.data").resolve("lab.wide"));
        Files.write(core.resolve("_0.cfs"), new byte[1 << 20]);
        Run run = assertBlocked(run(node), "SOLR_DATA");
        assertThat(run.report.inputs.get("live_sstable_bytes")).isEqualTo(before);
    }

    @Test
    public void transactionLogsTheToolCannotReadFallBackToEverySstable() throws IOException
    {
        DseNodeFixture node = node();
        Path table = Files.createDirectories(node.data.resolve("lab").resolve(WIDE));
        Files.write(table.resolve("mc-1-big-Data.db"), new byte[0]);
        Files.write(table.resolve("mc-1-big-TOC.txt"), new byte[0]);
        // an operation this build does not know
        writeLog(table, "bb_txn_dsenodesync_" + TimeUUID.Generator.nextTimeUUID() + ".log", "ADD:[x,0,1][2]\n");
        Run run = assertBlocked(run(node), "SSTABLE_FORMAT");
        assertThat(run.messages("SSTABLE_FORMAT")).contains("lab.wide: 1 (mc-1-big-Data.db)");
        assertThat(run.messages("TXN_LOG_UNREADABLE")).contains(table.toString()).contains("dsenodesync")
                                                      .doesNotContain("; without a TOC.txt");
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("INSPECTION_ERROR", "UNREADABLE_INPUT");

        // the same next to a compatible sstable without TOC.txt, which may still be being written: named in the entry
        DseNodeFixture unknown = node();
        Path unknownTable = Files.createDirectories(unknown.data.resolve("lab").resolve(WIDE));
        Files.write(unknownTable.resolve("bb-1-bti-Data.db"), new byte[0]);
        writeLog(unknownTable, "bb_txn_dsenodesync_" + TimeUUID.Generator.nextTimeUUID() + ".log", "ADD:[x,0,1][2]\n");
        Run unknownRun = assertReady(run(unknown));
        assertThat(unknownRun.messages("TXN_LOG_UNREADABLE"))
        .startsWith("transaction logs that cannot be read, the sstables of their directory checked for their format " +
                    "only, those without a TOC.txt named in each entry: " + unknownTable + " (")
        .endsWith("; without a TOC.txt: bb-1-bti-Data.db)");
        assertThat(unknownRun.findings("SSTABLE_WITHOUT_TOC")).isEmpty();

        // a log of a known operation with a torn last record, which LogFile#verify accepts: no fallback
        DseNodeFixture damaged = node();
        Path damagedTable = Files.createDirectories(damaged.data.resolve("lab").resolve(WIDE));
        Files.write(damagedTable.resolve("mc-1-big-Data.db"), new byte[0]);
        Files.write(damagedTable.resolve("mc-1-big-TOC.txt"), new byte[0]);
        writeLog(damagedTable, "bb_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log", "not a record\n");
        Run damagedRun = assertBlocked(run(damaged), "SSTABLE_FORMAT");
        assertThat(damagedRun.findings("TXN_LOG_UNREADABLE")).isEmpty();
        assertThat(damagedRun.findings("TXN_LOG_INVALID")).isEmpty();
        assertThat(damagedRun.messages("SSTABLE_FORMAT")).contains("lab.wide: 1 (mc-1-big-Data.db)");
        assertThat(damagedRun.codes(Finding.Severity.BLOCKING)).doesNotContain("INSPECTION_ERROR", "UNREADABLE_INPUT");

        // a log of a known operation whose records before the last fail verification, next to a compatible sstable
        DseNodeFixture failing = node();
        Path failingTable = Files.createDirectories(failing.data.resolve("lab").resolve(WIDE));
        String failingLog = "bb_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log";
        writeLog(failingTable, failingLog, "not a record\nanother invalid record\n");
        Files.write(failingTable.resolve("bb-1-bti-Data.db"), new byte[0]);
        Run failingRun = assertBlocked(run(failing), "TXN_LOG_INVALID");
        assertThat(failingRun.codes(Finding.Severity.BLOCKING)).containsExactly("TXN_LOG_INVALID");
        assertThat(failingRun.findings("TXN_LOG_UNREADABLE")).isEmpty();
        assertThat(failingRun.findings("TXN_LOG_INVALID")).hasSize(1);
        assertThat(failingRun.messages("TXN_LOG_INVALID"))
        .contains(failingTable + " (" + failingLog + ": Failed to parse [not a record]")
        .endsWith("; without a TOC.txt: bb-1-bti-Data.db)");

        // a log that holds the same record twice: the error is the duplicate's
        DseNodeFixture duplicated = node();
        Path duplicatedTable = Files.createDirectories(duplicated.data.resolve("lab").resolve(WIDE));
        String duplicatedLog = "bb_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log";
        writeLog(duplicatedTable, duplicatedLog, "ADD:[x,0,1][2]\nADD:[x,0,1][2]\n");
        Run duplicatedRun = assertBlocked(run(duplicated), "TXN_LOG_INVALID");
        assertThat(duplicatedRun.messages("TXN_LOG_INVALID"))
        .contains(duplicatedTable + " (" + duplicatedLog + ": Duplicated record)");
    }

    @Test
    public void aMissingDataDirectoryBlocks() throws IOException
    {
        DseNodeFixture node = node();
        Path missing = node.root.resolve("no-such-directory");
        Run run = assertBlocked(run(node, "--data-dir", missing.toString()), "UNREADABLE_INPUT");
        assertThat(run.messages("UNREADABLE_INPUT"))
        .isEqualTo("the data directory " + missing + " does not exist or is not a directory");
    }

    @Test
    public void theRackdcNoteTellsWhyTheFileDoesNotMatter() throws IOException
    {
        DseNodeFixture unreadableYaml = node();
        Files.delete(unreadableYaml.conf.resolve("cassandra.yaml"));
        Files.delete(unreadableYaml.conf.resolve("cassandra-rackdc.properties"));
        // without cassandra.yaml the directories are given, so that nothing of this machine is read
        Run noYaml = run(unreadableYaml, "--data-dir", unreadableYaml.data.toString(), "--metadata-dir", unreadableYaml.metadata.toString(),
                         "--commitlog-dir", unreadableYaml.commitLog.toString(), "--hints-dir", unreadableYaml.hints.toString());
        assertThat(noYaml.findings("UNREADABLE_INPUT")).anyMatch(f -> f.severity == Finding.Severity.INFO &&
                                                                      f.message.endsWith(" is not known"));

        DseNodeFixture noDelegate = node();
        noDelegate.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
        Files.delete(noDelegate.conf.resolve("cassandra-rackdc.properties"));
        Run unknown = assertReady(run(noDelegate));
        assertThat(unknown.messages("UNREADABLE_INPUT")).endsWith(", the snitch DSE runs with is not known");

        DseNodeFixture noDseYaml = node();
        noDseYaml.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
        Files.delete(noDseYaml.conf.resolve("dse.yaml"));
        Files.delete(noDseYaml.conf.resolve("cassandra-rackdc.properties"));
        Run unreadableDse = run(noDseYaml);
        assertThat(unreadableDse.messages("SNITCH")).contains("DseDelegateSnitch delegating to an unknown snitch");
        assertThat(unreadableDse.messages("UNREADABLE_INPUT")).contains(", the snitch DSE runs with is not known");

        DseNodeFixture propertyFile = node();
        propertyFile.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "PropertyFileSnitch"));
        Files.delete(propertyFile.conf.resolve("cassandra-rackdc.properties"));
        Run notUsed = assertReady(run(propertyFile));
        assertThat(notUsed.messages("UNREADABLE_INPUT")).endsWith(" PropertyFileSnitch does not read");
    }

    @Test
    public void anEmptyDseYamlIsReadNotUnreadable() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(node.conf.resolve("dse.yaml"), new byte[0]);
        Run run = run(node);
        // DseAuthorizer without authorization_options: DSE checks no permission
        assertThat(run.report.accessControls.authorizationEnabled).isFalse();
        assertThat(run.findings("UNREADABLE_INPUT")).noneMatch(f -> f.message.contains("dse.yaml"));
    }

    @Test
    public void theMajorReleaseOfUpgradedPeersIsThatOfThisBuild()
    {
        assertThat(NodeInspector.upgradedMajor("6.1.0")).isEqualTo(6);
        assertThat(NodeInspector.upgradedMajor("Unknown")).as("a build that does not know its release").isEqualTo(NodeInspector.HCD_20_MAJOR);
        assertThat(NodeInspector.upgradedMajor()).isEqualTo(NodeInspector.upgradedMajor(FBUtilities.getReleaseVersionString()));
    }

    private static Path rolePermissionsDirectory(DseNodeFixture node) throws IOException
    {
        try (Stream<Path> tables = Files.list(node.data.resolve("system_auth")))
        {
            return tables.filter(p -> p.getFileName().toString().startsWith("role_permissions-")).findFirst().orElseThrow();
        }
    }

    @Test
    public void snitchesHcd20DoesNotHaveAreMapped() throws IOException
    {
        DseNodeFixture absent = node();
        absent.editYaml("cassandra.yaml", yaml -> yaml.remove("endpoint_snitch"));
        Run noSnitch = assertReady(run(absent));
        assertThat(noSnitch.messages("SNITCH"))
        .isEqualTo("the snitch DseSimpleSnitch (no endpoint_snitch) is not in HCD 2.0; " +
                   "target GossipingPropertyFileSnitch with dc=" + noSnitch.report.node.dataCenter +
                   ", rack=" + noSnitch.report.node.rack);

        DseNodeFixture delegate = node();
        delegate.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
        delegate.editYaml("dse.yaml", yaml -> yaml.put("delegated_snitch", "org.apache.cassandra.locator.Ec2Snitch"));
        Run delegated = assertReady(run(delegate));
        assertThat(delegated.messages("SNITCH")).contains("delegating to org.apache.cassandra.locator.Ec2Snitch");
        // Ec2Snitch does not read cassandra-rackdc.properties' dc and rack: no comparison with nodes/local
        assertThat(delegated.codes(Finding.Severity.WARNING)).doesNotContain("IDENTITY_MISMATCH");
    }

    /**
     * EC2_NAMING: DSE names data centers and racks with the legacy EC2 names only, so every Ec2Snitch and
     * Ec2MultiRegionSnitch node is warned, whatever its names, the snitch named directly or delegated to, with the
     * dc_suffix of DSE's cassandra-rackdc.properties carried when it sets one.
     */
    @Test
    public void ec2SnitchesWarnOfTheLegacyNames() throws IOException
    {
        for (String snitch : List.of("Ec2Snitch", "org.apache.cassandra.locator.Ec2MultiRegionSnitch"))
        {
            DseNodeFixture direct = node();
            direct.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", snitch));
            Files.write(direct.conf.resolve("cassandra-rackdc.properties"), "dc_suffix=_live\n".getBytes(StandardCharsets.UTF_8));
            Run directRun = assertReady(run(direct));
            String names = "dc=" + directRun.report.node.dataCenter + ", rack=" + directRun.report.node.rack;
            assertThat(directRun.findings("EC2_NAMING")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
            assertThat(directRun.messages("EC2_NAMING"))
            .isEqualTo("the snitch " + snitch + " uses the legacy EC2 names (" + names + ", dc_suffix '_live')");

            DseNodeFixture delegate = node();
            delegate.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", "com.datastax.bdp.snitch.DseDelegateSnitch"));
            delegate.editYaml("dse.yaml", yaml -> yaml.put("delegated_snitch", snitch));
            Files.write(delegate.conf.resolve("cassandra-rackdc.properties"), "dc=dc1\nrack=rack1\n".getBytes(StandardCharsets.UTF_8));
            Run delegated = assertReady(run(delegate));
            assertThat(delegated.messages("EC2_NAMING")).endsWith(", dc_suffix none)");

            // a dc_suffix ending with a space: java.util.Properties keeps it, and so does the data center name
            DseNodeFixture spaced = node();
            spaced.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", snitch));
            Files.write(spaced.conf.resolve("cassandra-rackdc.properties"), "dc_suffix= _live \n".getBytes(StandardCharsets.UTF_8));
            assertThat(assertReady(run(spaced)).messages("EC2_NAMING")).endsWith(", dc_suffix '_live ')");

            // without the file, dc_suffix is not known: a warning
            DseNodeFixture unreadable = node();
            unreadable.editYaml("cassandra.yaml", yaml -> yaml.put("endpoint_snitch", snitch));
            Files.delete(unreadable.conf.resolve("cassandra-rackdc.properties"));
            Run unreadableRun = assertReady(run(unreadable));
            assertThat(unreadableRun.findings("UNREADABLE_INPUT")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
            assertThat(unreadableRun.messages("UNREADABLE_INPUT")).endsWith(", which the snitch " + snitch + " reads");
            assertThat(unreadableRun.messages("EC2_NAMING")).endsWith(", dc_suffix unknown)");
        }
        // any other snitch: no warning
        assertThat(assertReady(run(node())).codes(Finding.Severity.WARNING)).doesNotContain("EC2_NAMING");
    }

    /**
     * INTERNODE_TLS on DSE 6.8.65 (the release of the fixture node, which does not have enable_legacy_ssl_storage_port):
     * a warning whenever DSE encrypts internode traffic, with the values recorded in the node report; nothing with
     * internode_encryption none.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void internodeTlsOnDse68Warns() throws IOException
    {
        Run plain = assertReady(run(node()));
        assertThat(plain.findings("INTERNODE_TLS")).isEmpty();
        assertThat(plain.report.node.internodeEncryption).isEqualTo("none");

        DseNodeFixture all = node();
        all.editYaml("cassandra.yaml", yaml -> {
            ((Map<String, Object>) yaml.get("server_encryption_options")).put("internode_encryption", "all");
            yaml.put("ssl_storage_port", 7443);
        });
        Run allRun = assertReady(run(all));
        assertThat(allRun.findings("INTERNODE_TLS")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
        assertThat(allRun.messages("INTERNODE_TLS"))
        .isEqualTo("internode_encryption: all on DSE 6.8.65, enable_legacy_ssl_storage_port absent");
        assertThat(allRun.report.node.sslStoragePort).isEqualTo("7443");
        assertThat(allRun.report.node.internodeEncryption).isEqualTo("all");

        DseNodeFixture dc = node();
        dc.editYaml("cassandra.yaml", yaml -> {
            ((Map<String, Object>) yaml.get("server_encryption_options")).put("internode_encryption", "dc");
            yaml.remove("ssl_storage_port");
        });
        Run dcRun = assertReady(run(dc));
        assertThat(dcRun.messages("INTERNODE_TLS")).startsWith("internode_encryption: dc on DSE 6.8.65");
        assertThat(dcRun.report.node.sslStoragePort).isNull();
    }

    /**
     * INTERNODE_TLS by DSE release: on DSE 6.9.7 and later with internode encryption on, DSE's
     * enable_legacy_ssl_storage_port must be true, so false or absent blocks; true, or a release
     * without the setting (DSE 6.8, 6.9.0 to 6.9.6), is a warning; no encryption, nothing.
     */
    @Test
    public void internodeTlsOnDse697AndLaterRequiresDsesLegacyTlsPort() throws IOException
    {
        Run withPort = assertReady(run(nodeWithInternodeTls("6.9.26", "rack", true)));
        assertThat(withPort.findings("INTERNODE_TLS")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
        assertThat(withPort.messages("INTERNODE_TLS"))
        .isEqualTo("internode_encryption: rack on DSE 6.9.26, enable_legacy_ssl_storage_port true");

        Run falsePort = assertBlocked(run(nodeWithInternodeTls("6.9.26", "all", false)), "INTERNODE_TLS");
        assertThat(falsePort.findings("INTERNODE_TLS")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.BLOCKING);
        assertThat(falsePort.messages("INTERNODE_TLS"))
        .isEqualTo("internode_encryption: all on DSE 6.9.26, enable_legacy_ssl_storage_port false; " +
                   "DSE 6.9.7 and later need it true");

        Run absentPort = assertBlocked(run(nodeWithInternodeTls("6.9.26", "dc", null)), "INTERNODE_TLS");
        assertThat(absentPort.messages("INTERNODE_TLS"))
        .isEqualTo("internode_encryption: dc on DSE 6.9.26, enable_legacy_ssl_storage_port absent; " +
                   "DSE 6.9.7 and later need it true");

        DseNodeFixture emptyKey = nodeWithInternodeTls("6.9.26", "all", null);
        emptyKey.editYaml("cassandra.yaml", yaml -> serverEncryptionOptions(yaml).put("enable_legacy_ssl_storage_port", null));
        assertThat(assertBlocked(run(emptyKey), "INTERNODE_TLS").messages("INTERNODE_TLS"))
        .contains("enable_legacy_ssl_storage_port set to no value;");

        // DSE 6.9.7, the first release with the setting
        assertReady(run(nodeWithInternodeTls("6.9.7", "all", true)));
        assertBlocked(run(nodeWithInternodeTls("6.9.7", "all", null)), "INTERNODE_TLS");

        // values DSE reads as true (YAML 1.1's true, yes, on, any case, even quoted), and ones it does not, as written
        for (String value : new String[]{ "TRUE", "yes", "On" })
        {
            DseNodeFixture node = nodeWithInternodeTls("6.9.26", "all", null);
            node.editYaml("cassandra.yaml", yaml -> serverEncryptionOptions(yaml).put("enable_legacy_ssl_storage_port", value));
            Run run = assertReady(run(node));
            assertThat(run.findings("INTERNODE_TLS")).as(value).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
            assertThat(run.messages("INTERNODE_TLS")).as(value)
            .endsWith("enable_legacy_ssl_storage_port \"" + value + '"');
        }
        for (String value : new String[]{ "off", " true" })
        {
            DseNodeFixture node = nodeWithInternodeTls("6.9.26", "all", null);
            node.editYaml("cassandra.yaml", yaml -> serverEncryptionOptions(yaml).put("enable_legacy_ssl_storage_port",
                                                                                      value));
            assertThat(assertBlocked(run(node), "INTERNODE_TLS").messages("INTERNODE_TLS")).as(value)
            .contains("enable_legacy_ssl_storage_port \"" + value + "\";");
        }

        for (Boolean legacy : new Boolean[]{ null, false, true })
        {
            // DSE 6.9.26 without internode encryption: nothing, whatever the setting
            Run none = assertReady(run(nodeWithInternodeTls("6.9.26", "none", legacy)));
            assertThat(none.findings("INTERNODE_TLS")).isEmpty();
            // DSE 6.8.65 and 6.9.6 have no such setting, and a release whose ports are not known: a warning only
            for (String release : new String[]{ "6.8.65", "6.9.6" })
            {
                Run run = assertReady(run(nodeWithInternodeTls(release, "all", legacy)));
                assertThat(run.findings("INTERNODE_TLS")).as(release).hasSize(1)
                                                         .allMatch(f -> f.severity == Finding.Severity.WARNING);
                assertThat(run.messages("INTERNODE_TLS")).as(release)
                                                         .startsWith("internode_encryption: all on DSE " + release);
            }
            Run unknown = assertBlocked(run(nodeWithInternodeTls("6.9.261", "all", legacy)), "DSE_RELEASE");
            assertThat(unknown.findings("INTERNODE_TLS")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
            assertThat(unknown.messages("INTERNODE_TLS")).contains(" on release 4.0.0.69261");
        }

        // no release recorded in nodes/local, and no nodes/local at all
        DseNodeFixture noRelease = nodeWithInternodeTls("6.9.26", "all", null);
        noRelease.editLocal(local -> local.remove("release_version"));
        assertThat(run(noRelease).messages("INTERNODE_TLS")).contains(" on an unknown release");
        DseNodeFixture noLocal = nodeWithInternodeTls("6.9.26", "all", null);
        Files.delete(noLocal.metadata.resolve("nodes").resolve("local"));
        Run noLocalRun = assertBlocked(run(noLocal), "NOT_A_DSE_NODE");
        assertThat(noLocalRun.findings("INTERNODE_TLS")).hasSize(1).allMatch(f -> f.severity == Finding.Severity.WARNING);
        assertThat(noLocalRun.messages("INTERNODE_TLS")).startsWith("internode_encryption: all on an unknown release,");
    }

    /** The releases whose internode TLS needs DSE's legacy TLS port, read with the one parser of DSE's build numbers. */
    @Test
    public void theReleasesThatRequireDsesLegacyTlsPort()
    {
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.6926"))).isTrue();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.697"))).isTrue();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.6910"))).isTrue();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.696"))).isFalse();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.690"))).isFalse();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.6865"))).isFalse();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.680"))).isFalse();
        // DSE 6.0 to 6.7 (ports not read), a build number of five digits, not a DSE 6 release, or none
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.678"))).isNull();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.6012"))).isNull();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.0.69261"))).isNull();
        assertThat(requiresLegacyPort(new CassandraVersion("5.0.7.0"))).isNull();
        assertThat(requiresLegacyPort(new CassandraVersion("4.0.11.0"))).isNull();
        assertThat(requiresLegacyPort(null)).isNull();
    }

    private static Boolean requiresLegacyPort(@Nullable CassandraVersion release)
    {
        return NodeInspector.requiresLegacySslStoragePort(DseCompat.dse6MinorAndPatch(release));
    }

    /** DSE's reading of a boolean setting: YAML 1.1's true, yes and on in any case, as a Boolean or a string. */
    @Test
    public void theBooleansDseReadsAsTrue()
    {
        for (Object value : new Object[]{ Boolean.TRUE, "true", "TRUE", "True", "yes", "Yes", "YES", "on", "On", "ON" })
            assertThat(NodeInspector.isDseTrue(value)).as(String.valueOf(value)).isTrue();
        for (Object value : new Object[]{ null, Boolean.FALSE, "false", "no", "off", "", "1", "y", "enabled", " true", "on " })
            assertThat(NodeInspector.isDseTrue(value)).as(String.valueOf(value)).isFalse();
    }

    private DseNodeFixture nodeWithInternodeTls(String dseVersion, String internodeEncryption, @Nullable Boolean legacySslStoragePort) throws IOException
    {
        return withInternodeTls(node(), dseVersion, internodeEncryption, legacySslStoragePort);
    }

    /**
     * {@code node} made to run DSE {@code dseVersion} ({@code 6.<minor>.<patch>}, with its peers and its installation),
     * with {@code internodeEncryption} and, unless null, {@code enable_legacy_ssl_storage_port} in DSE's cassandra.yaml.
     */
    private static DseNodeFixture withInternodeTls(DseNodeFixture node, String dseVersion, String internodeEncryption, @Nullable Boolean legacySslStoragePort)
    throws IOException
    {
        String release = "4.0.0." + dseVersion.replace(".", "");
        node.editLocal(local -> {
            local.put("release_version", release);
            local.put("dse_version", dseVersion);
        });
        node.editPeers(peers -> peers.forEach(peer -> {
            peer.put("release_version", release);
            peer.put("dse_version", dseVersion);
        }));
        Files.write(node.dseHome.resolve("ds_version.txt"), ("DSVersion=" + dseVersion + "-0c77b67\n").getBytes(StandardCharsets.UTF_8));
        node.editYaml("cassandra.yaml", yaml -> {
            Map<String, Object> encryption = serverEncryptionOptions(yaml);
            encryption.put("internode_encryption", internodeEncryption);
            encryption.remove("enable_legacy_ssl_storage_port");
            if (legacySslStoragePort != null)
                encryption.put("enable_legacy_ssl_storage_port", legacySslStoragePort);
            encryption.put("keystore", "/etc/dse/keystore");
            encryption.put("truststore", "/etc/dse/truststore");
        });
        return node;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> serverEncryptionOptions(Map<String, Object> yaml)
    {
        return (Map<String, Object>) yaml.get("server_encryption_options");
    }

    @Test
    public void ec2SnitchesAreRecognisedInTheLocatorPackageOnly()
    {
        assertThat(NodeInspector.isEc2Snitch("Ec2Snitch")).isTrue();
        assertThat(NodeInspector.isEc2Snitch(" org.apache.cassandra.locator.Ec2MultiRegionSnitch ")).isTrue();
        assertThat(NodeInspector.isEc2Snitch("org.apache.cassandra.locator.Ec2Snitch")).isTrue();
        // a class of that name in another package: the tool cannot tell whether it names data centers as Ec2Snitch does
        assertThat(NodeInspector.isEc2Snitch("com.example.Ec2Snitch")).isFalse();
        assertThat(NodeInspector.isEc2Snitch("com.datastax.bdp.snitch.Ec2Snitch")).isFalse();
        assertThat(NodeInspector.isEc2Snitch("org.apache.cassandra.locator.sub.Ec2Snitch")).isFalse();
        assertThat(NodeInspector.isEc2Snitch("Ec2SnitchExtended")).isFalse();
        assertThat(NodeInspector.isEc2Snitch("GoogleCloudSnitch")).isFalse();
        assertThat(NodeInspector.isEc2Snitch("org.apache.cassandra.locator.GossipingPropertyFileSnitch")).isFalse();
        assertThat(NodeInspector.isEc2Snitch(null)).isFalse();
    }

    @Test
    public void aNumTokensOtherThanTheTokensOfTheNodeWarns() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("num_tokens", 16));
        Run run = assertReady(run(node));
        assertThat(run.messages("IDENTITY_MISMATCH")).contains("num_tokens 16 but nodes/local records 8 tokens");
    }

    // ---- helpers ----

    private static void deleteTree(Path root) throws IOException
    {
        try (Stream<Path> paths = Files.walk(root))
        {
            for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList()))
                Files.delete(path);
        }
    }

    private static Map<String, String> simpleStrategy()
    {
        return Map.of("class", SIMPLE_STRATEGY, "replication_factor", "1");
    }

    /** A NetworkTopologyStrategy replication with the data centers and replicas given in pairs. */
    private static Map<String, String> networkTopologyStrategy(String... dataCentersAndReplicas)
    {
        Map<String, String> replication = new LinkedHashMap<>();
        replication.put("class", NETWORK_TOPOLOGY_STRATEGY);
        for (int i = 0; i < dataCentersAndReplicas.length; i += 2)
            replication.put(dataCentersAndReplicas[i], dataCentersAndReplicas[i + 1]);
        return replication;
    }

    /**
     * Adds to nodes/peers a copy of its first peer with its own address, 192.168.57.{@code lastOctet} (as DSE writes an
     * address: its bytes), and its own host id, in the data center of the first peer or in none. Its tokens, release
     * and schema version are those of the first peer: the tool only counts the tokens, so sharing them changes nothing
     * it checks.
     */
    private static void addPeer(DseNodeFixture node, int lastOctet, boolean withDataCenter) throws IOException
    {
        byte[] address = { (byte) 192, (byte) 168, 57, (byte) lastOctet };
        node.editPeers(peers -> {
            Map<String, Object> peer = new LinkedHashMap<>(peers.get(0));
            for (String key : List.of("peer", "broadcast_address", "listen_address"))
                if (peer.containsKey(key))
                    peer.put(key, address);
            // DSE writes a host id as its two longs
            peer.put("host_id", List.of(0L, (long) lastOctet));
            if (!withDataCenter)
                peer.remove("data_center");
            peers.add(peer);
        });
    }

    /** Writes the replication of system_auth, over the one DSE stored. */
    private static void writeAuthReplication(DseNodeFixture node, Map<String, String> replication) throws IOException
    {
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), row("system_auth").with("durable_writes", true).with("replication", replication));
    }

    /** Writes the replication of {@code keyspace}, over the one DSE stored. */
    private static void writeKeyspaceReplication(DseNodeFixture node, String keyspace, Map<String, String> replication) throws IOException
    {
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), row(keyspace).with("durable_writes", true).with("replication", replication));
    }

    /**
     * Writes the replications DSE 6.9.26 gives its replicated keyspaces other than system_auth, as the fixture
     * {@code schema/dse-6.9.26/describe-schema.txt} shows them.
     */
    private static void writeDseDefaultReplications(DseNodeFixture node) throws IOException
    {
        writeKeyspaceReplication(node, "system_distributed", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        writeKeyspaceReplication(node, "system_traces", Map.of("class", SIMPLE_STRATEGY, "replication_factor", "2"));
        for (String keyspace : List.of("dse_security", "dse_leases", "dse_perf"))
            writeKeyspaceReplication(node, keyspace, simpleStrategy());
        for (String keyspace : List.of("dse_system", "dse_insights", "system_backups", "solr_admin"))
            writeKeyspaceReplication(node, keyspace, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        for (String keyspace : List.of("dse_system_local", "dse_insights_local"))
            writeKeyspaceReplication(node, keyspace, Map.of("class", "org.apache.cassandra.locator.LocalStrategy"));
    }

    /** Node 1 of the two-data-center DSE 6.9.26 test cluster, 3 nodes in dc1 and 3 in dc2, with the schema of the fixtures. */
    private DseNodeFixture twoDataCenterNode() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryTwoDataCenters(1));
        Files.write(node.dseHome.resolve("ds_version.txt"), "DSVersion=6.9.26-0c77b67\n".getBytes(StandardCharsets.UTF_8));
        return node;
    }

    /** The one KEYSPACE_REPLICATION finding of {@code keyspace}. */
    private static Finding keyspaceReplication(Run run, String keyspace)
    {
        List<Finding> findings = run.findings("KEYSPACE_REPLICATION").stream()
                                    .filter(f -> f.message.startsWith("the replication of " + keyspace + " is "))
                                    .collect(Collectors.toList());
        assertThat(findings).as("KEYSPACE_REPLICATION of %s; output:\n%s", keyspace, run.out).hasSize(1);
        return findings.get(0);
    }

    private static Map<String, String> stcs()
    {
        return Map.of("class", "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy", "max_threshold", "32", "min_threshold", "4");
    }

    private static Map<String, String> lz4()
    {
        return Map.of("class", "org.apache.cassandra.io.compress.LZ4Compressor", "chunk_length_in_kb", "64");
    }

    /**
     * Adds a table {@code (pk int PRIMARY KEY, v text, <extra columns>)} with DSE's table options to the schema of the
     * node, in the keyspace given, which must exist ({@code lab} or {@code system_auth}, for instance): no keyspace row is
     * written.
     */
    private static void addTable(DseNodeFixture node, String keyspace, String table, Map<String, String> compaction, Map<String, String> compression,
                                 Set<String> flags, Map<String, String> extraColumns) throws IOException
    {
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                       withTableOptions(row(keyspace, table), compaction, compression).with("flags", flags));
        List<DseNodeFixture.SchemaRow> columns = new ArrayList<>();
        columns.add(column(keyspace, table, "pk", "partition_key", 0, "int"));
        columns.add(column(keyspace, table, "v", "regular", -1, "text"));
        extraColumns.forEach((name, type) -> columns.add(column(keyspace, table, name, "regular", -1, type)));
        node.writeRows("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY, columns.toArray(new DseNodeFixture.SchemaRow[0]));
    }

    /** {@code row} with a new id and DSE's table options, those of a table and of a view alike. */
    private static DseNodeFixture.SchemaRow withTableOptions(DseNodeFixture.SchemaRow row, Map<String, String> compaction, Map<String, String> compression)
    {
        return row.with("id", UUID.randomUUID())
                                           .with("bloom_filter_fp_chance", 0.01)
                                           .with("caching", Map.of("keys", "ALL", "rows_per_partition", "NONE"))
                                           .with("comment", "")
                                           .with("compaction", compaction)
                                           .with("compression", compression)
                                           .with("crc_check_chance", 1.0)
                                           .with("dclocal_read_repair_chance", 0.0)
                                           .with("default_time_to_live", 0)
                                           .with("extensions", Map.of())
                                           .with("gc_grace_seconds", 864000)
                                           .with("max_index_interval", 2048)
                                           .with("memtable_flush_period_in_ms", 0)
                                           .with("min_index_interval", 128)
                                           .with("nodesync", Map.of("enabled", "true", "incremental", "true"))
                                           .with("read_repair", "BLOCKING")
                                           .with("read_repair_chance", 0.0)
                                           .with("speculative_retry", "99PERCENTILE");
    }

    /** A row of {@code system_schema.views}: the view {@code keyspace.view} of {@code baseTable}, with DSE's table options. */
    private static DseNodeFixture.SchemaRow view(String keyspace, String view, String baseTable)
    {
        return withTableOptions(row(keyspace, view), stcs(), lz4()).with("base_table_id", UUID.randomUUID())
                                                                    .with("base_table_name", baseTable)
                                                                    .with("include_all_columns", false)
                                                                    .with("where_clause", "v IS NOT NULL AND pk IS NOT NULL");
    }

    private static Path schemaTableDirectory(DseNodeFixture node, String table) throws IOException
    {
        try (Stream<Path> tables = Files.list(node.data.resolve("system_schema")))
        {
            return tables.filter(p -> p.getFileName().toString().startsWith(table + '-')).findFirst().orElseThrow();
        }
    }

    /** Overwrites the {@code Data.db} files of a table directory with bytes no sstable reader can decode. */
    private static void corruptData(Path tableDirectory) throws IOException
    {
        try (Stream<Path> files = Files.list(tableDirectory))
        {
            for (Path data : files.filter(p -> p.getFileName().toString().endsWith("-Data.db")).collect(Collectors.toList()))
                Files.write(data, new byte[]{ 0, 1, 2, 3 });
        }
    }

    private static DseNodeFixture.SchemaRow column(String keyspace, String table, String name, String kind, int position, String type)
    {
        return row(keyspace, table, name).with("clustering_order", "none")
                                         .with("column_name_bytes", ByteBufferUtil.bytes(name))
                                         .with("kind", kind)
                                         .with("position", position)
                                         .with("type", type);
    }

    private static DseNodeFixture.SchemaRow function(String keyspace, String name, String language)
    {
        return row(keyspace, name, List.of("int")).with("argument_names", List.of("x"))
                                                  .with("body", "return x + 1;")
                                                  .with("called_on_null_input", true)
                                                  .with("language", language)
                                                  .with("return_type", "int");
    }
}
