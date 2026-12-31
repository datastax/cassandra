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
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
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
import org.apache.commons.cli.Option;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.hints.Dse6HintsFiles;
import org.apache.cassandra.hints.HintsDescriptorBytes;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.row;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.section;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/**
 * The preflight inspection run through its command line ({@link DsePreflight#run}) on a DSE 6.8.65 node laid out from
 * the fixtures ({@link DseNodeFixture}): the node as DSE left it is ready to upgrade, and each forbidden feature added to
 * a copy of it makes the tool exit with a blocking finding naming it. The JSON report written with {@code --json} is
 * what the assertions read.
 */
@Category(SlowDseUpgradeTests.class)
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
    /** The message of TDE_TABLE for system_info_encryption enabled in dse.yaml. */
    private static final String SYSTEM_INFO_ENCRYPTION_MESSAGE = "system_info_encryption.enabled is true in dse.yaml";
    /**
     * An id of the project's plan an operator cannot look up, which no text of the tool may hold: a decision
     * ("decision" or "decisions" and a number with optional letters), a collection answer or question (A or Q and two
     * or three digits, an answer with an optional dotted part), a proposed runbook change (R and digits, or R- and a
     * letter) or a local run (L and two digits).
     */
    private static final Pattern PLAN_DECISION_ID = Pattern.compile("(?i:\\bdecisions? [0-9]+[a-z]*\\b)|\\b(A[0-9]{2,3}(\\.[0-9]+)?|Q[0-9]{2,3}|R[0-9]+|R-[a-z]|L[0-9]{2})\\b");
    /** A reference to a document of the project, which no text of the tool may hold. */
    private static final Pattern DOCUMENT_REFERENCE = Pattern.compile("(?i)\\brunbook|\\bappendix|SECURITY\\.md|\\bsections? [0-9]");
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

    static Run run(Path json, String... args) throws IOException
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
    static void assertNoPlanDecisionIds(String... texts)
    {
        for (String text : texts)
        {
            String own = MACHINE_PATH.matcher(text).replaceAll("<path>");
            if (HOST_NAME != null)
                own = HOST_NAME.matcher(own).replaceAll("<host>");
            assertThat(own).doesNotContainPattern(PLAN_DECISION_ID).doesNotContainPattern(DOCUMENT_REFERENCE);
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
                        if (PLAN_DECISION_ID.matcher(matcher.group()).find() ||
                            DOCUMENT_REFERENCE.matcher(matcher.group()).find())
                            found.add(source.getFileName() + ":" + (i + 1) + ": " + matcher.group());
                    }
                }
            }
        }
        assertThat(literals).isGreaterThan(500);
        assertThat(found).isEmpty();
        assertThat(DOCUMENT_REFERENCE.matcher("see section 4 of the runbook").find()).isTrue();
        assertThat(DOCUMENT_REFERENCE.matcher("the table's sections").find()).isFalse();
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
        assertThat(run.messages("PROXY_GRANT")).contains("role 'cassandra' on roles/dseadmin: [PROXY.EXECUTE, PROXY.LOGIN]");
        assertThat(run.messages("AUTH_REPLICA")).contains("read from this node's replica: 25 rows");
        @SuppressWarnings("unchecked")
        Map<String, Object> schema = (Map<String, Object>) report.inputs.get("schema");
        assertThat(schema).containsEntry("keyspaces", 20).containsEntry("tables", 72);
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
        // DSE's default replication of system_auth, SimpleStrategy with one replica, passes
        Run run = assertReady(run(node));
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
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

    /**
     * A DSE 6.8 Classic graph without graph_engine: the keyspaces g and g_system, the last with the graph's shared_data
     * table. Keyspaces orders and orders_system, without that table, are no graph.
     */
    @Test
    public void aClassicGraphWithoutGraphEngineBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("g").with("durable_writes", true).with("replication", simpleStrategy()),
                       row("g_system").with("durable_writes", true).with("replication", simpleStrategy()),
                       row("orders").with("durable_writes", true).with("replication", simpleStrategy()),
                       row("orders_system").with("durable_writes", true).with("replication", simpleStrategy()));
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                       withTableOptions(row("g_system", "shared_data"), stcs(), lz4()),
                       withTableOptions(row("orders_system", "events"), stcs(), lz4()));
        Run run = assertBlocked(run(node), "GRAPH_KEYSPACE");
        assertThat(run.messages("GRAPH_KEYSPACE")).isEqualTo("DSE Graph keyspaces: g (with g_system.shared_data)");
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

    /**
     * Without advanced_replication_directory, DSE's default, advrep next to the CDC directory with cdc_enabled, is
     * checked.
     */
    @Test
    public void theDefaultAdvancedReplicationDirectoryIsChecked() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("cdc_enabled", true));
        Path advrep = Files.createDirectories(node.root.resolve("var/advrep"));
        assertReady(run(node));
        Files.write(advrep.resolve("channel.log"), new byte[]{ 1 });
        assertThat(assertBlocked(run(node), "ADVANCED_REPLICATION").messages("ADVANCED_REPLICATION"))
        .isEqualTo("the DSE Advanced Replication directory " + advrep + " holds files");
    }

    /** An empty dse.yaml leaves DSE's default Advanced Replication directory, which is checked. */
    @Test
    public void theDefaultAdvancedReplicationDirectoryIsCheckedWithAnEmptyDseYaml() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("cdc_enabled", true));
        Files.write(node.conf.resolve("dse.yaml"), new byte[0]);
        Path advrep = Files.createDirectories(node.root.resolve("var/advrep"));
        Files.write(advrep.resolve("channel.log"), new byte[]{ 1 });
        assertThat(assertBlocked(run(node), "ADVANCED_REPLICATION").messages("ADVANCED_REPLICATION"))
        .isEqualTo("the DSE Advanced Replication directory " + advrep + " holds files");
    }

    /** An Advanced Replication directory that cannot be listed blocks. */
    @Test
    public void anAdvancedReplicationDirectoryThatCannotBeListedBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("cdc_enabled", true));
        Path advrep = Files.write(node.root.resolve("var/advrep"), new byte[]{ 1 });
        assertThat(assertBlocked(run(node), "INSPECTION_ERROR").messages("INSPECTION_ERROR"))
        .startsWith("the inspection of the DSE Advanced Replication directory " + advrep + " failed: ");
    }

    /**
     * The directories DSE's cassandra.yaml does not set default to {@code <dse home>/data} for a tarball installation,
     * whose start script sets it, and to {@code /var/lib/cassandra} otherwise.
     */
    @Test
    public void theDefaultDirectoriesOfATarballInstallationAreUnderItsHome() throws IOException
    {
        Path home = temporaryFolder.newFolder().toPath();
        Path tarballConf = Files.createDirectories(home.resolve("resources/cassandra/conf"));
        Files.write(tarballConf.resolve(NodeLayout.CASSANDRA_YAML), "cluster_name: c\n".getBytes(StandardCharsets.UTF_8));
        NodeLayout.Options options = new NodeLayout.Options();
        options.dseHome = home;
        options.confDir = tarballConf;
        options.dseYaml = home.resolve("resources/dse/conf/dse.yaml");
        NodeLayout tarball = new NodeLayout(options);
        assertThat(tarball.dataDirectories).containsExactly(new File(home.resolve("data/data")));
        assertThat(tarball.commitLogDirectory).isEqualTo(new File(home.resolve("data/commitlog")));
        // without cdc_enabled, DSE's constant
        assertThat(tarball.defaultAdvancedReplicationDirectories(false))
        .containsExactly(NodeLayout.DSE_STORAGE_DIR.resolve("advrep"));

        Path otherConf = temporaryFolder.newFolder().toPath();
        Files.write(otherConf.resolve(NodeLayout.CASSANDRA_YAML), "cluster_name: c\n".getBytes(StandardCharsets.UTF_8));
        options.confDir = otherConf;
        NodeLayout elsewhere = new NodeLayout(options);
        assertThat(elsewhere.commitLogDirectory).isEqualTo(new File(NodeLayout.DSE_STORAGE_DIR.resolve("commitlog")));
        assertThat(elsewhere.defaultAdvancedReplicationDirectories(false))
        .containsExactly(NodeLayout.DSE_STORAGE_DIR.resolve("advrep"));
    }

    /**
     * Without advanced_replication_directory, DSE's advrep is next to the CDC directory, the default one under the
     * storage directory, which DSE 5.1 sets whatever cdc_enabled says and DSE 6 only with cdc_enabled: true; DSE's
     * constant /var/lib/cassandra/advrep otherwise, and for the root as CDC directory. A relative CDC directory, which
     * DSE resolves against its working directory, has both checked, as an assumption.
     */
    @Test
    public void theDefaultAdvancedReplicationDirectoryFollowsTheCdcSettings() throws IOException
    {
        Path home = temporaryFolder.newFolder().toPath();
        Path conf = Files.createDirectories(home.resolve("resources/cassandra/conf"));
        NodeLayout.Options options = new NodeLayout.Options();
        options.dseHome = home;
        options.confDir = conf;
        options.dseYaml = home.resolve("resources/dse/conf/dse.yaml");
        Path constant = NodeLayout.DSE_STORAGE_DIR.resolve("advrep");

        NodeLayout cdcOff = layout(options, "cdc_enabled: false\ncdc_raw_directory: /x/cdc\n");
        assertThat(cdcOff.defaultAdvancedReplicationDirectories(false)).containsExactly(constant);
        assertThat(cdcOff.defaultAdvancedReplicationDirectories(true)).containsExactly(Path.of("/x/advrep"));
        assertThat(layout(options, "").defaultAdvancedReplicationDirectories(true))
        .containsExactly(home.resolve("data/advrep"));
        assertThat(layout(options, "cdc_enabled: true\n").defaultAdvancedReplicationDirectories(false))
        .containsExactly(home.resolve("data/advrep"));
        assertThat(layout(options, "cdc_enabled: true\ncdc_raw_directory: /x/cdc\n").defaultAdvancedReplicationDirectories(false))
        .containsExactly(Path.of("/x/advrep"));
        assertThat(layout(options, "cdc_enabled: true\ncdc_raw_directory: /\n").defaultAdvancedReplicationDirectories(false))
        .containsExactly(constant);

        NodeLayout relative = layout(options, "cdc_enabled: true\ncdc_raw_directory: cdc/raw\n");
        assertThat(relative.defaultAdvancedReplicationDirectories(false))
        .containsExactly(home.resolve("data/cdc/advrep"), constant);
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> {
            yaml.put("cdc_enabled", true);
            yaml.put("cdc_raw_directory", "cdc/raw");
        });
        assertThat(run(node).messages("DEFAULTS_ASSUMED"))
        .contains("advanced_replication_directory (relative cdc_raw_directory cdc/raw): ", " or " + constant);
        // resolved under /var/lib/cassandra, both are DSE's constant
        node.editYaml("cassandra.yaml", yaml -> yaml.put("cdc_raw_directory", "cdc_raw"));
        assertThat(run(node).messages("DEFAULTS_ASSUMED"))
        .contains("advanced_replication_directory (relative cdc_raw_directory cdc_raw): " + constant);

        // dse.yaml names the directory: no default
        Files.createDirectories(options.dseYaml.getParent());
        Files.write(options.dseYaml, "advanced_replication_options:\n  advanced_replication_directory: /y/advrep\n"
                                     .getBytes(StandardCharsets.UTF_8));
        NodeLayout named = layout(options, "cdc_enabled: true\ncdc_raw_directory: cdc/raw\n");
        assertThat(named.defaultAdvancedReplicationDirectories(true)).isEmpty();
    }

    private static NodeLayout layout(NodeLayout.Options options, String cassandraYaml) throws IOException
    {
        Files.write(options.confDir.resolve(NodeLayout.CASSANDRA_YAML),
                    ("cluster_name: c\n" + cassandraYaml).getBytes(StandardCharsets.UTF_8));
        return new NodeLayout(options);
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

    // the schema rows of these tests are shaped as DSE 6.9 writes them: vector types in CQL form, SAI with similarity_function
    private static final String VECTOR_MESSAGE = "the table ";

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
    public void aDse6926SchemaBlocksOnlyOnItsVectorTable() throws IOException
    {
        // system_schema and system_auth as DSE 6.9.26 wrote them: lab.plain, and vec.items with a vector column and
        // an SAI index on it
        DseNodeFixture node = DseNodeFixture.createDse6926(temporaryFolder.newFolder().toPath());
        Run run = assertBlocked(run(node), SchemaInspector.VECTOR_COLUMN);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(SchemaInspector.VECTOR_COLUMN);
        assertThat(run.messages(SchemaInspector.VECTOR_COLUMN))
        .isEqualTo(VECTOR_MESSAGE + "vec.items has the vector column embedding (vector<float, 3>); the indexes on " +
                   "it: vec.items.items_ann (StorageAttachedIndex, similarity_function dot_product)");
        @SuppressWarnings("unchecked")
        List<String> names = (List<String>) ((Map<String, Object>) run.report.inputs.get("schema"))
                                            .get("keyspace_names");
        assertThat(names).contains("lab", "vec");
        // the grants DSE gave the creator of the role app, and app's MODIFY on vec, stored under that name: every
        // row is read, and MODIFY is no lone write grant nor a permission HCD 2.0 lacks
        List<UntypedResultSet.Row> grants = DseTableReader.read(List.of(new File(node.data)), "system_auth",
                                                                "role_permissions", ROLE_KEY, RESOURCE_KEY).rows;
        assertThat(grants).anyMatch(r -> r.getString("role").equals("app") &&
                                         r.getString("resource").equals("data/vec") &&
                                         r.getSet("permissions", UTF8Type.instance).contains("MODIFY"));
        assertThat(run.messages("AUTH_REPLICA")).endsWith(": " + grants.size() + " rows");
        assertThat(run.messages("PROXY_GRANT")).contains("role 'cassandra' on roles/app: [PROXY.EXECUTE, PROXY.LOGIN]");
        assertThat(run.findings("LONE_WRITE_GRANT")).isEmpty();
        assertThat(run.findings("DSE_ONLY_PERMISSION")).isEmpty();

        // without vec.items, the rest of the schema loads
        node.deletePartitions("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY, "vec");
        node.deletePartitions("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY, "vec");
        node.deletePartitions("system_schema", "indexes", KEYSPACES_KEY, INDEXES_KEY, "vec");
        assertReady(run(node));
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
        assertThat(run.findings(SchemaInspector.VECTOR_COLUMN)).extracting(f -> f.severity + " " + f.message)
            .containsExactlyInAnyOrder("BLOCKING " + VECTOR_MESSAGE + "lab.both has the vector column embedding (vector<float, 3>); " +
                                       "its dropped vector column: old (vector<float, 2>)",
                                       "WARNING " + VECTOR_MESSAGE + "lab.was has the dropped vector column e " +
                                       "(frozen<list<vector<float, 2>>>)");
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
        assertThat(run.messages("TDE_TABLE")).contains("encrypted (TDE) tables: lab.secret (compression class org.apache.cassandra.io.compress.Encryptor)")
                                             .contains(SYSTEM_INFO_ENCRYPTION_MESSAGE);
    }

    /**
     * The tables system_info_encryption encrypts: with the setting on, the finding of the setting covers them; with it
     * off, or dse.yaml unreadable, a TDE_TABLE finding of their own names them, next to the one of the user table.
     */
    @Test
    public void tablesEncryptedBySystemInfoEncryption() throws IOException
    {
        String encryptingClass = " (compression class org.apache.cassandra.io.compress.EncryptingLZ4Compressor)";
        String userTableMessage = "encrypted (TDE) tables: lab.secret" + encryptingClass;
        String offMessage = "tables system_info_encryption encrypted, still with an encrypting compression: system.batches" +
                            encryptingClass + ", system.paxos" + encryptingClass + ", system_backups.backup_configurations" +
                            encryptingClass + ", system_backups.backup_stores" + encryptingClass;

        // the setting on: the finding of the setting, and the finding of the user table
        DseNodeFixture on = systemInfoEncryptedNode();
        on.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        Run onRun = assertBlocked(run(on), "TDE_TABLE");
        assertThat(onRun.codes(Finding.Severity.BLOCKING)).containsExactly("TDE_TABLE");
        assertThat(onRun.findings("TDE_TABLE")).extracting(f -> f.message).containsExactlyInAnyOrder(SYSTEM_INFO_ENCRYPTION_MESSAGE, userTableMessage);

        // the setting off: a finding for the four tables, and the finding of the user table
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

    @Test
    public void javaFunctionsWarn() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "functions", KEYSPACES_KEY, FUNCTIONS_KEY,
                       function("lab", "java_ok", "java"), function("lab", "upper_ok", "Java"));
        assertThat(assertReady(run(node)).messages("JAVA_UDF"))
        .isEqualTo("user-defined functions written in Java, which HCD 2.0 runs only with " +
                   "user_defined_functions_enabled: true: lab.java_ok(int), lab.upper_ok(int)");
    }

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
                       "lab.wide_by_v (base table lab.wide)");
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
            .isEqualTo("materialized views: lab.partial (base table lab.?), lab.wide_by_v (base table lab.wide)");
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

    /**
     * An sstable of another table that still names an encrypting compressor, as when the rewrite after the schema
     * change was skipped or failed on this node, or whose CompressionInfo.db cannot be read, blocks.
     */
    @Test
    public void encryptedSSTablesOfAnyTableBlock() throws IOException
    {
        DseNodeFixture node = node();
        Path table = sstableOf(node, "ks", "t", TableId.generate(), "bb-1-bti",
                               "org.apache.cassandra.io.compress.LZ4Compressor");
        assertReady(run(node));

        Path compressionInfo = table.resolve("bb-1-bti-CompressionInfo.db");
        writeCompressionInfo(compressionInfo, ENCRYPTING_LZ4);
        String encrypted = "sstables still encrypted, or with a CompressionInfo.db that cannot be read: ks.t: " +
                           compressionInfo + " (EncryptingLZ4Compressor)";
        assertThat(assertBlocked(run(node), "TDE_TABLE").messages("TDE_TABLE")).isEqualTo(encrypted);

        // with system_info_encryption on, next to the finding of the setting
        node.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        assertThat(assertBlocked(run(node), "TDE_TABLE").findings("TDE_TABLE"))
        .extracting(f -> f.message)
        .containsExactlyInAnyOrder(SYSTEM_INFO_ENCRYPTION_MESSAGE, encrypted);
        node.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", false));

        Files.write(compressionInfo, new byte[]{ 0, 40, 'o' });
        assertThat(assertBlocked(run(node), "TDE_TABLE").messages("TDE_TABLE"))
        .isEqualTo("sstables still encrypted, or with a CompressionInfo.db that cannot be read: ks.t: " +
                   compressionInfo + " (cannot be read: EOFException)");

        // missing while the TOC.txt lists it, not an uncompressed sstable
        Files.delete(compressionInfo);
        Files.write(table.resolve("bb-1-bti-TOC.txt"), List.of("Data.db", "CompressionInfo.db", "TOC.txt"));
        assertThat(assertBlocked(run(node), "TDE_TABLE").messages("TDE_TABLE"))
        .isEqualTo("sstables still encrypted, or with a CompressionInfo.db that cannot be read: ks.t: " +
                   compressionInfo + " (cannot be read: missing, listed in its TOC.txt)");
        Files.write(table.resolve("bb-1-bti-TOC.txt"), List.of("Data.db", "TOC.txt"));
        assertReady(run(node));
    }

    /** The encrypted sstables of a table the schema still encrypts are left to the finding of the schema. */
    @Test
    public void encryptedSSTablesOfATableTheSchemaEncryptsAreNotListedTwice() throws IOException
    {
        DseNodeFixture node = node();
        addTable(node, "lab", "secret", stcs(), Map.of("class", ENCRYPTING_LZ4), Set.of("compound"), Map.of());
        sstableOf(node, "lab", "secret", TableId.generate(), "bb-1-bti", ENCRYPTING_LZ4);
        assertThat(assertBlocked(run(node), "TDE_TABLE").messages("TDE_TABLE"))
        .isEqualTo("encrypted (TDE) tables: lab.secret (compression class " + ENCRYPTING_LZ4 + ')');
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

    /**
     * DSE 6.9's OIDC, as a scheme or as the role mode, blocks as any scheme or role mode other than internal does,
     * including a mode by authentication scheme; an internal one is a change only.
     */
    @Test
    public void oidcAndExternalRolesByAuthenticationBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> {
            Map<String, Object> authentication = section(yaml, "authentication_options");
            authentication.put("default_scheme", "oidc");
            authentication.put("other_schemes", List.of("internal"));
            Map<String, Object> roles = section(yaml, "role_management_options");
            roles.put("mode", "oidc");
            Map<String, Object> byAuthentication = new LinkedHashMap<>();
            byAuthentication.put("internal", "ldap");
            byAuthentication.put("ldap", null);
            roles.put("mode_by_authentication", byAuthentication);
        });
        Run run = assertBlocked(run(node), "AUTH_SCHEME");
        assertThat(run.messages("AUTH_SCHEME"))
        .isEqualTo("DSE authentication or role management HCD 2.0 does not have: authentication_options in dse.yaml " +
                   "uses the schemes [oidc] (default_scheme oidc, other_schemes [internal]), " +
                   "role_management_options.mode is oidc in dse.yaml, " +
                   "role_management_options.mode_by_authentication.internal is ldap in dse.yaml");

        // a blank scheme is no scheme
        node.editYaml("dse.yaml", yaml -> {
            Map<String, Object> authentication = section(yaml, "authentication_options");
            authentication.put("default_scheme", "internal");
            authentication.put("other_schemes", List.of("", "INTERNAL"));
            Map<String, Object> roles = section(yaml, "role_management_options");
            roles.put("mode", "internal");
            Map<String, Object> byAuthentication = new LinkedHashMap<>();
            byAuthentication.put("internal", "internal");
            byAuthentication.put("ldap", null);
            roles.put("mode_by_authentication", byAuthentication);
        });
        Run internal = assertReady(run(node));
        assertThat(internal.messages("AUTH_CONFIG_CHANGE"))
        .contains("role_manager: CassandraRoleManager (was com.datastax.bdp.cassandra.auth.DseRoleManager in mode " +
                  "internal)");

        // OIDC only among the other schemes, the names in upper case
        node.editYaml("dse.yaml", yaml -> {
            Map<String, Object> authentication = section(yaml, "authentication_options");
            authentication.put("default_scheme", "Internal");
            authentication.put("other_schemes", List.of("OIDC"));
        });
        assertThat(assertBlocked(run(node), "AUTH_SCHEME").messages("AUTH_SCHEME"))
        .isEqualTo("DSE authentication or role management HCD 2.0 does not have: authentication_options in dse.yaml " +
                   "uses the schemes [oidc] (default_scheme Internal, other_schemes [OIDC])");

        // authentication off: its schemes are not used
        node.editYaml("dse.yaml", yaml -> section(yaml, "authentication_options").put("enabled", false));
        assertThat(assertReady(run(node)).findings("AUTH_SCHEME")).isEmpty();
    }

    /** A non-DSE authorizer or role manager that HCD 2.0 does not have warns, as such an authenticator does. */
    @Test
    public void securityClassesHcdDoesNotHaveWarn() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> {
            yaml.put("authorizer", "com.example.NoSuchAuthorizer");
            yaml.put("role_manager", "com.example.NoSuchRoleManager");
        });
        assertThat(run(node).messages("UNSUPPORTED_AUTH_CLASS"))
        .isEqualTo("the role manager com.example.NoSuchRoleManager is not in HCD 2.0\n" +
                   "the authorizer com.example.NoSuchAuthorizer is not in HCD 2.0");

        node.editYaml("cassandra.yaml", yaml -> {
            yaml.put("authorizer", "CassandraAuthorizer");
            yaml.put("role_manager", "org.apache.cassandra.auth.CassandraRoleManager");
        });
        assertThat(run(node).findings("UNSUPPORTED_AUTH_CLASS")).isEmpty();

        // a class that is there is not initialised
        node.editYaml("cassandra.yaml", yaml -> yaml.put("role_manager", FailsToInitialise.class.getName()));
        assertThat(run(node).findings("UNSUPPORTED_AUTH_CLASS")).isEmpty();
    }

    /** A class whose initialisation fails. */
    public static class FailsToInitialise
    {
        static
        {
            if (Boolean.TRUE)
                throw new IllegalStateException("initialised");
        }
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
        assertThat(run.findings("MIXED_RELEASES")).extracting(f -> f.severity).containsExactly(Finding.Severity.BLOCKING);
        assertThat(run.messages("MIXED_RELEASES")).startsWith("this node runs 4.0.0.6865, peers (nodes/peers) of another DSE line: ")
                                                  .contains("4.0.0.6926 (DSE 6.9.26)");

        // DSE 6.7 beside DSE 6.8
        node.editPeers(peers -> {
            peers.get(0).put("release_version", "4.0.0.678");
            peers.get(0).put("dse_version", "6.7.8");
        });
        assertThat(assertBlocked(run(node), "MIXED_RELEASES").messages("MIXED_RELEASES"))
        .startsWith("this node runs 4.0.0.6865, peers (nodes/peers) of another DSE line: ").endsWith(" 4.0.0.678 (DSE 6.7.8)");
    }

    /**
     * DSE 6.8 from 6.8.63 and 6.9 from 6.9.19 are accepted, with the mode of their line, and peers of another patch
     * release of the line warn; an earlier release blocks, on the node and as a peer. A release older than 6.8.65 or
     * 6.9.26, those recommended before the upgrade, warns, on the node and as a peer.
     */
    @Test
    public void dse6BeforeTheFirstAcceptedReleaseBlocks() throws IOException
    {
        String why = "earlier releases can deadlock at shutdown while pulling the schema from another release";
        for (String[] line : new String[][]{ { "6.8.62", "6.8.63", "6.8.65", "DSE_6_8", "6.8.64" }, { "6.9.18", "6.9.19", "6.9.26", "DSE_6_9", "6.9.25" } })
        {
            String earlier = line[0];
            String first = line[1];
            Run blocked = assertBlocked(run(withRelease(node(), earlier)), "DSE_RELEASE");
            assertThat(blocked.messages("DSE_RELEASE"))
            .isEqualTo("DSE " + earlier + " is before " + first + ", the first release of its line the upgrade accepts: " + why);
            assertThat(blocked.report.storageCompatibilityMode).isNull();

            Run accepted = assertReady(run(withRelease(node(), first)));
            assertThat(accepted.findings("DSE_RELEASE")).extracting(f -> f.message).contains("DSE " + first + " is accepted");
            assertThat(accepted.report.storageCompatibilityMode).isEqualTo(line[3]);

            Run belowRecommended = assertReady(run(withRelease(node(), line[4])));
            assertThat(belowRecommended.findings("DSE_RELEASE")).extracting(f -> f.severity)
                                                                .containsExactlyInAnyOrder(Finding.Severity.INFO, Finding.Severity.WARNING);
            assertThat(belowRecommended.messages("DSE_RELEASE"))
            .contains("DSE " + line[4] + " is older than " + line[2] + ": updating to it or a later release of its " +
                      "line is recommended before the upgrade");
            assertThat(belowRecommended.messages("PEER_RELEASE_OLD"))
            .startsWith("peers (nodes/peers) older than the release of their line recommended before the upgrade " +
                        "(6.8.65, 6.9.26): ")
            .endsWith(' ' + release(line[4]) + " (DSE " + line[4] + ')');
            DseNodeFixture later = withRelease(node(), line[2]);
            assertThat(assertReady(run(later)).codes(Finding.Severity.WARNING)).doesNotContain("DSE_RELEASE", "PEER_RELEASE_OLD");

            // peers of each beside a later release
            later.editPeers(peers -> {
                peers.get(0).put("release_version", release(earlier));
                peers.get(0).put("dse_version", earlier);
            });
            assertThat(assertBlocked(run(later), "MIXED_RELEASES").messages("MIXED_RELEASES"))
            .startsWith("peers (nodes/peers) of a release before the first of its line the upgrade accepts (6.8.63, 6.9.19), " + why + ": ")
            .endsWith(' ' + release(earlier) + " (DSE " + earlier + ')');
            later.editPeers(peers -> {
                peers.get(0).put("release_version", release(first));
                peers.get(0).put("dse_version", first);
            });
            Run warned = assertReady(run(later));
            assertThat(warned.findings("MIXED_RELEASES")).extracting(f -> f.severity).containsExactly(Finding.Severity.WARNING);
            assertThat(warned.messages("MIXED_RELEASES"))
            .startsWith("this node runs " + release(line[2]) + ", peers (nodes/peers) of other patch releases of the same DSE line: ")
            .endsWith(' ' + release(first) + " (DSE " + first + ')');
        }
    }

    /** A peer of the node's release with another dse_version warns as another patch release. */
    @Test
    public void aPeerWithAnotherDseVersionWarns() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(0).put("dse_version", "6.8.64"));
        Run run = assertReady(run(node));
        assertThat(run.findings("MIXED_RELEASES")).extracting(f -> f.severity).containsExactly(Finding.Severity.WARNING);
        assertThat(run.messages("MIXED_RELEASES")).endsWith(" 4.0.0.6865 (DSE 6.8.64)");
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
     * After a rollback a DSE 6 node replays the commit log segments of version 6 and delivers the hints files of
     * version 1 that HCD 2.0 writes in the DSE 6 modes, compressed or not; other versions still warn.
     */
    @Test
    public void filesHcdWritesInTheDse6ModesAreDeliveredByDse() throws IOException
    {
        DseNodeFixture node = node();
        String peer = "ed39c7b2-7f97-4a0a-91fc-71398afe1d12";
        String mode = peer + "-1790335633208-1.hints";
        writeHintsHeader(node.hints.resolve(mode), 1, 1790335633208L, UUID.fromString(peer),
                         "{\"compression\":{\"class_name\":\"LZ4Compressor\"}}");
        String later = peer + "-1790335633209-2.hints";
        Files.write(node.hints.resolve(later), new byte[0]);
        DseFixtures.unpackCommitLogSegment(DseVersion.DSE_6_8_65, node.commitLog);
        Files.write(node.commitLog.resolve("CommitLog-6-1790335633208.log"), new byte[0]);
        Run run = assertReady(run(node));
        assertThat(run.messages("PENDING_HINTS")).contains(peer + " (192.168.57.13, DSE): 1 file(s)");
        assertThat(run.messages("NON_DSE_HINTS")).isEqualTo("hints files DSE did not write: " + later);
        assertThat(run.codes(Finding.Severity.BLOCKING)).doesNotContain("HINTS_COMPRESSION");
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("COMMITLOG_VERSION", "HINTS_UNREADABLE");

        Files.write(node.commitLog.resolve("CommitLog-7-1790335633209.log"), new byte[0]);
        assertThat(run(node).messages("COMMITLOG_VERSION"))
        .isEqualTo("commit log segments of versions other than 680 and 6, which DSE replays (version: count): {7=1}");
    }

    /**
     * A version-1 hints file HCD 2.0 wrote in the DSE 6.9 mode is read to its end: one a crash cut warns that DSE drops
     * the hints after the cut, one that cannot be read or holds a hint whose checksum does not match warns that DSE
     * does not deliver it whole.
     */
    @Test
    public void hintsFilesOfHcdThatDseDeliversInPartWarn() throws IOException
    {
        DseNodeFixture node = node();
        Path file = Dse6HintsFiles.write(node.hints, UUID.randomUUID(), 3);
        String name = file.getFileName().toString();
        byte[] whole = Files.readAllBytes(file);
        assertThat(run(node).codes(Finding.Severity.WARNING)).doesNotContain("HINTS_TRUNCATED", "HINTS_DAMAGED");

        Files.write(file, Arrays.copyOf(whole, whole.length - 10));
        Run cut = assertReady(run(node));
        assertThat(cut.messages("HINTS_TRUNCATED"))
        .startsWith("hints files of HCD 2.0 of which DSE drops some hints: " + name + " (a partial entry at byte ");
        assertThat(cut.codes(Finding.Severity.WARNING)).doesNotContain("HINTS_DAMAGED");

        // DSE 6 decodes a hint of these files before checking its checksum: a damaged body can fail the whole file
        byte[] body = whole.clone();
        body[body.length - 5] ^= 1; // the last byte of the last hint
        Files.write(file, body);
        Run mismatch = assertReady(run(node));
        assertThat(mismatch.messages("HINTS_DAMAGED"))
        .startsWith("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                    name + " (a hint whose checksum does not match, at byte ");
        assertThat(mismatch.codes(Finding.Severity.WARNING)).doesNotContain("HINTS_TRUNCATED");
        Files.write(file, whole);

        Path renamed = node.hints.resolve(name.replaceFirst("-\\d+-1\\.hints$", "-1-1.hints"));
        Files.move(file, renamed);
        assertThat(assertReady(run(node)).messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                   renamed.getFileName() + " (its descriptor names it " + name + ')');
        Files.delete(renamed);

        // the descriptor is checked first: a byte of its header (the timestamp) or of its parameters changed
        byte[] header = whole.clone();
        header[5] ^= 1;
        Files.write(file, header);
        assertThat(assertReady(run(node)).messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                   name + " (IOException: the checksum of its header does not match)");
        byte[] parameters = whole.clone();
        parameters[36] ^= 1;
        Files.write(file, parameters);
        assertThat(assertReady(run(node)).messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                   name + " (IOException: the checksum of its parameters does not match)");
        // an empty file, a descriptor of another version, and parameters over 64 KiB
        Files.write(file, new byte[0]);
        assertThat(assertReady(run(node)).messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                   name + " (empty)");
        UUID hostId = UUID.fromString(name.substring(0, 36));
        writeHintsHeader(file, 2, 1790335633208L, hostId, "{}");
        assertThat(assertReady(run(node)).messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                   name + " (version 2 by its descriptor)");
        String large = "{\"a\":\"" + "x".repeat(64 * 1024) + "\"}";
        writeHintsHeader(file, 1, 1790335633208L, hostId, large);
        assertThat(assertReady(run(node)).messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver whole: " +
                   name + " (IOException: its header gives parameters of " + large.length() + " bytes)");
    }

    /**
     * A version-1 hints file of HCD 2.0 that the check cannot read here blocks as unverified, not as damaged: an
     * encrypting compressor, an encryption parameter, a compressed block larger than any array.
     */
    @Test
    public void hintsFilesOfHcdTheCheckCannotReadHereBlock() throws IOException
    {
        DseNodeFixture node = node();
        UUID hostId = UUID.randomUUID();
        long timestamp = 1790335633208L;
        Path file = node.hints.resolve(hostId + "-" + timestamp + "-1.hints");
        String prefix = "hints files of HCD 2.0 this check cannot read to their end: " + file.getFileName() + " (";

        writeHintsHeader(file, 1, timestamp, hostId, "{\"compression\":{\"class_name\":\"EncryptingLZ4Compressor\"}}");
        Run encrypting = assertBlocked(run(node), "HINTS_UNVERIFIED");
        assertThat(encrypting.messages("HINTS_UNVERIFIED"))
        .isEqualTo(prefix + "its compressor EncryptingLZ4Compressor encrypts, and this software does not have it)");
        assertThat(encrypting.findings("HINTS_DAMAGED")).isEmpty();

        writeHintsHeader(file, 1, timestamp, hostId, "{\"encryption\":{\"cipher\":\"AES/CBC/PKCS5Padding\"}}");
        assertThat(assertBlocked(run(node), "HINTS_UNVERIFIED").messages("HINTS_UNVERIFIED"))
        .isEqualTo(prefix + "its descriptor has an encryption parameter, which this check does not read)");

        // a block larger than any array, whatever the heap of the check
        String lz4 = "{\"compression\":{\"class_name\":\"LZ4Compressor\"}}";
        writeHintsHeader(file, 1, timestamp, hostId, lz4);
        Files.write(file, ByteBuffer.allocate(8 + 16).putInt(Integer.MAX_VALUE).putInt(16).array(),
                    StandardOpenOption.APPEND);
        Run large = assertBlocked(run(node), "HINTS_UNVERIFIED");
        assertThat(large.messages("HINTS_UNVERIFIED"))
        .isEqualTo(prefix + "a compressed block of 16 bytes, " + Integer.MAX_VALUE + " uncompressed, at byte " +
                   (40 + lz4.length()) + " of the file, above what this JVM holds)");
        assertThat(large.findings("HINTS_DAMAGED")).isEmpty();
    }

    /** A version-1 hints file of HCD 2.0 that the tool may not read blocks as unverified, not as damaged. */
    @Test
    public void aHintsFileOfHcdTheToolMayNotReadBlocks() throws IOException
    {
        DseNodeFixture node = node();
        UUID hostId = UUID.randomUUID();
        Path file = node.hints.resolve(hostId + "-1790335633208-1.hints");
        String prefix = "hints files of HCD 2.0 this check cannot read to their end: " + file.getFileName() + " (";
        Files.write(file, new byte[]{ 1 });
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("---------"));
        try
        {
            Assume.assumeFalse("the file is still readable (the tests run as root)", Files.isReadable(file));
            Run unreadable = assertBlocked(run(node), "HINTS_UNVERIFIED");
            assertThat(unreadable.messages("HINTS_UNVERIFIED")).startsWith(prefix + "AccessDeniedException: ");
            assertThat(unreadable.findings("HINTS_DAMAGED")).isEmpty();
        }
        finally
        {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        }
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

    /** DSE reads encryption_options, the old name of server_encryption_options, over it when set. */
    @Test
    public void theOldNameOfTheInternodeTlsSettingsIsRead() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("cassandra.yaml", yaml -> {
            yaml.put("encryption_options", new LinkedHashMap<>(Map.of("internode_encryption", "dc")));
            section(yaml, "server_encryption_options").put("internode_encryption", "none");
        });
        Run run = assertReady(run(node));
        assertThat(run.report.node.internodeEncryption).isEqualTo("dc");
        assertThat(run.messages("INTERNODE_TLS")).startsWith("internode_encryption: dc on DSE 6.8.65");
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
    public void systemAuthReplicationOnASingleNode() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(List::clear);
        writeAuthReplication(node, simpleStrategy());
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "1"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();

        // more replicas than the one node can make a LOCAL_QUORUM of
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "3"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '3'}: dc1 has 3 replicas and " +
                   "1 node(s), fewer than its LOCAL_QUORUM");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '2'}: dc1 has 2 replicas and 1 node(s), " +
                   "fewer than its LOCAL_QUORUM");
    }

    @Test
    public void systemAuthReplicationThatGivesADataCenterNoReplicaBlocks() throws IOException
    {
        // the fixture node and its two peers are in dc1: 1 to 5 replicas there are enough with every node up
        DseNodeFixture node = node();
        for (String replicas : List.of("1", "5"))
        {
            writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", replicas));
            assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).as(replicas).isEmpty();
        }
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '0'}: its replication_factor is '0'");
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy'}: its replication_factor is missing");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "x", "dc2", "3"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': 'x', 'dc2': '3'}: dc1 has no replica");
        writeAuthReplication(node, Map.of());
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is not known: it has no replication class");
        writeAuthReplication(node, Map.of("class", "org.apache.cassandra.locator.OldNetworkTopologyStrategy"));
        Run other = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(other.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'OldNetworkTopologyStrategy'}: " +
                                                                        "its class OldNetworkTopologyStrategy is not supported");
        assertThat(other.messages("UNLOADABLE_KEYSPACE")).contains("system_auth: ").contains("OldNetworkTopologyStrategy");
        writeAuthReplication(node, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
    }

    @Test
    public void systemAuthReplicationWithTwoDataCenters() throws IOException
    {
        DseNodeFixture node = node();
        node.editPeers(peers -> peers.get(1).put("data_center", "dc2"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2", "dc2", "1"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2", "dc2", "0"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '2', 'dc2': '0'}: dc2 has no replica");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "2", "dc2", "3"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '2', 'dc2': '3'}: dc2 has 3 replicas and " +
                   "1 node(s), fewer than its LOCAL_QUORUM");
        writeAuthReplication(node, simpleStrategy());
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'SimpleStrategy', 'replication_factor': '1'}: SimpleStrategy does not place " +
                   "replicas in each of the data centers dc1, dc2");
        writeAuthReplication(node, Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the replication of system_auth is {'class': 'EverywhereStrategy'}: EverywhereStrategy over the data centers dc1, dc2");

        // with a node of no known data center, the counts are a lower bound: no quorum check
        node.editPeers(peers -> peers.get(0).remove("data_center"));
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3", "dc2", "3"));
        assertThat(assertReady(run(node)).findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
    }

    @Test
    public void systemAuthMissingFromTheSchemaBlocks() throws IOException
    {
        DseNodeFixture node = node();
        node.deletePartitions("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), "system_auth");
        assertThat(assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
        .isEqualTo("the schema read from this node's sstables has no system_auth keyspace");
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
        Run run = assertReady(run(node));
        assertThat(run.report.peers).isEmpty();
        assertThat(run.out).contains("Peers in nodes/peers: none (no nodes/peers file, see NO_PEERS_FILE)");
        assertThat(run.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
        assertThat(run.findings("NO_PEERS_FILE")).hasSize(1);
        assertThat(run.findings("NO_PEERS_FILE").get(0).severity).isEqualTo(Finding.Severity.INFO);
        assertThat(run.messages("NO_PEERS_FILE")).isEqualTo("no nodes/peers in " + nodes + ": this node is counted as a single node");
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("NO_PEERS_FILE", "SYSTEM_AUTH_REPLICATION");

        // the node's data center counts one node: 3 replicas there are more than it can make a LOCAL_QUORUM of
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));
        Run three = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(three.messages("SYSTEM_AUTH_REPLICATION")).isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '3'}: " +
                                                                        "dc1 has 3 replicas and 1 node(s), fewer than its LOCAL_QUORUM");
        writeAuthReplication(node, simpleStrategy());
        // hints for other nodes on a node with no nodes/peers point to NO_PEERS_FILE
        Files.write(node.hints.resolve(UUID.randomUUID() + "-1790335633208-v1.hints"), new byte[0]);
        assertThat(assertReady(run(node)).messages("PENDING_HINTS")).endsWith("; nodes/peers is missing (NO_PEERS_FILE)");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "3"));

        // DSE's own empty nodes/peers map: no peer, and no such caveat
        Files.copy(DseFixtures.nodesPeersEmpty(), nodes.resolve("peers"));
        Run empty = assertBlocked(run(node), "SYSTEM_AUTH_REPLICATION");
        assertThat(empty.findings("NO_PEERS_FILE")).isEmpty();
        assertThat(empty.messages("PENDING_HINTS")).contains("neither in nodes/local nor in nodes/peers").doesNotContain("nodes/peers is missing");

        // nodes/local missing too: no node is counted, so nothing is said of this one
        Files.delete(nodes.resolve("peers"));
        Files.delete(nodes.resolve("local"));
        writeAuthReplication(node, Map.of("class", SIMPLE_STRATEGY, "replication_factor", "0"));
        Run neither = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(neither.findings("NO_PEERS_FILE")).isEmpty();
        assertThat(neither.findings("PENDING_HINTS")).singleElement().extracting(f -> f.severity).isEqualTo(Finding.Severity.INFO);
        assertThat(neither.messages("PENDING_HINTS")).startsWith("DSE hints files for host ids not checked, nodes/local or nodes/peers not read: ");
        assertThat(neither.messages("SYSTEM_AUTH_REPLICATION")).endsWith(": its replication_factor is '0'");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "0"));
        assertThat(assertBlocked(run(node), "NOT_A_DSE_NODE").messages("SYSTEM_AUTH_REPLICATION"))
            .isEqualTo("the replication of system_auth is {'class': 'NetworkTopologyStrategy', 'dc1': '0'}: " +
                       "it lists no data center with a replica");
    }

    @Test
    public void aHintsDirectoryThatCannotBeListedWarns() throws IOException
    {
        DseNodeFixture node = node();
        Files.setPosixFilePermissions(node.hints, PosixFilePermissions.fromString("-w-------"));
        try
        {
            Assume.assumeFalse("the directory is still readable (the tests run as root)", Files.isReadable(node.hints));
            Run run = run(node);
            assertThat(run.findings("PENDING_HINTS")).singleElement().extracting(f -> f.severity).isEqualTo(Finding.Severity.WARNING);
            assertThat(run.messages("PENDING_HINTS")).contains("cannot list the hints directory");
        }
        finally
        {
            Files.setPosixFilePermissions(node.hints, PosixFilePermissions.fromString("rwx------"));
        }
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
    public void systemKeyspacesFilteringIsReported() throws IOException
    {
        DseNodeFixture node = node();
        assertThat(assertReady(run(node)).findings("SYSTEM_KEYSPACES_FILTERING")).isEmpty();
        node.editYaml("cassandra.yaml", yaml -> yaml.put("system_keyspaces_filtering", true));
        Run run = assertReady(run(node));
        String message = "system_keyspaces_filtering is true in DSE's cassandra.yaml";
        assertThat(run.findings("SYSTEM_KEYSPACES_FILTERING")).extracting(f -> f.severity, f -> f.message)
                                                             .containsExactly(tuple(Finding.Severity.INFO, message));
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
        assertThat(NodeInspector.hintsFileHeader(node.hints.resolve(plain)).parameters).isEmpty();
        // the header as this software's own HintsDescriptor writes it, with DSE's version, and DSE's own file
        Path written = node.hints.resolve(UUID.randomUUID() + "-1790335633211-v1.hints");
        Files.write(written, HintsDescriptorBytes.header(UUID.randomUUID(), -1, 1790335633211L, "LZ4Compressor"));
        assertThat(NodeInspector.hintsFileHeader(written).parameters).containsOnlyKeys("compression");
        assertThat(NodeInspector.hintsFileHeader(DseFixtures.hintsFile(DseVersion.DSE_6_8_65)).parameters).isEmpty();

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
        writeHintsHeader(file, -1, 1790335633208L, UUID.randomUUID(), parametersJson);
    }

    /** The header of a hints file: its version, timestamp, host id and the parameters given as JSON. */
    private static void writeHintsHeader(Path file, int version, long timestamp, UUID hostId, String parametersJson)
    throws IOException
    {
        byte[] parameters = parametersJson.getBytes(StandardCharsets.UTF_8);
        CRC32 crc = new CRC32();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes))
        {
            out.writeInt(version);
            FBUtilities.updateChecksumInt(crc, version);
            long[] values = { timestamp, hostId.getMostSignificantBits(), hostId.getLeastSignificantBits() };
            for (long value : values)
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
        assertThat(run.out).contains("Peers in nodes/peers: not used (see UNREADABLE_INPUT)");

        // without nodes/peers the nodes are not all counted: no LOCAL_QUORUM check, which blocks with them
        DseNodeFixture counted = node();
        writeAuthReplication(counted, networkTopologyStrategy("dc1", "9"));
        assertThat(assertBlocked(run(counted), "SYSTEM_AUTH_REPLICATION").messages("SYSTEM_AUTH_REPLICATION"))
            .endsWith("fewer than its LOCAL_QUORUM");
        writeAuthReplication(node, networkTopologyStrategy("dc1", "9"));
        Run counts = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(counts.findings("SYSTEM_AUTH_REPLICATION")).isEmpty();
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
        // the system.local of that run, without truncation records (without it the inspection blocks)
        node.writeSystemLocal(NodesEntry.readLocal(node.metadata.resolve("nodes")).hostId, Map.of());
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
        Run run = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(run.messages("UNREADABLE_INPUT"))
        .isEqualTo("cannot read nodes/local: a nodes/local.old is left in " + nodes + ": a rewrite in progress or " +
                   "interrupted; run the tool again, and if it persists with DSE stopped, start DSE once");
        assertThat(run.findings("NOT_A_DSE_NODE")).isEmpty();
        assertThat(run.findings("INSPECTION_ERROR")).isEmpty();

        // beside nodes/local too: DSE puts nodes/local.old back in its place
        Files.copy(nodes.resolve("local.old"), nodes.resolve("local"));
        assertThat(assertBlocked(run(node), "UNREADABLE_INPUT").messages("UNREADABLE_INPUT"))
        .contains("a nodes/local.old is left");
    }

    @Test
    public void anInterruptedRewriteOfNodesPeersBlocks() throws IOException
    {
        DseNodeFixture node = node();
        Path nodes = node.metadata.resolve("nodes");
        Files.move(nodes.resolve("peers"), nodes.resolve("peers.old"));
        Run run = assertBlocked(run(node), "UNREADABLE_INPUT");
        assertThat(run.messages("UNREADABLE_INPUT"))
        .isEqualTo("cannot read nodes/peers: a nodes/peers.old is left in " + nodes + ": a rewrite in progress or " +
                   "interrupted; run the tool again, and if it persists with DSE stopped, start DSE once");
        assertThat(run.findings("NO_PEERS_FILE")).isEmpty();

        // beside nodes/peers too: DSE puts nodes/peers.old back in its place
        Files.copy(nodes.resolve("peers.old"), nodes.resolve("peers"));
        assertThat(assertBlocked(run(node), "UNREADABLE_INPUT").messages("UNREADABLE_INPUT"))
        .contains("a nodes/peers.old is left");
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
    public void withoutAnyGrantNoAccessControlFinding() throws IOException
    {
        DseNodeFixture node = node();
        List<Object> roles = new ArrayList<>();
        for (UntypedResultSet.Row row : DseTableReader.read(List.of(new File(node.data)), "system_auth", "role_permissions",
                                                            ROLE_KEY, RESOURCE_KEY).rows)
            if (!roles.contains(row.getString("role")))
                roles.add(row.getString("role"));
        node.deletePartitions("system_auth", "role_permissions", ROLE_KEY, RESOURCE_KEY, roles.toArray());
        Run run = assertReady(run(node));
        assertThat(run.codes(Finding.Severity.WARNING)).doesNotContain("PROXY_GRANT", "NO_ROLE_PERMISSIONS");
        assertThat(run.findings("AUTH_REPLICA")).isEmpty();
    }

    @Test
    public void anUnreadableRolePermissionsTableBlocks() throws IOException
    {
        DseNodeFixture node = node();
        corruptData(rolePermissionsDirectory(node));
        Run run = assertBlocked(run(node), "UNREADABLE_SCHEMA");
        assertThat(run.messages("UNREADABLE_SCHEMA")).contains("cannot read system_auth.role_permissions");
    }

    @Test
    public void anUnreadableOptionalSchemaTableBlocks() throws IOException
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

    /** --aggregate takes a directory and refuses the options of the node inspection, which it would ignore. */
    @Test
    public void theAggregateModeRefusesWhatItWouldIgnore() throws IOException
    {
        Path json = temporaryFolder.newFolder().toPath().resolve("report.json");
        Run notADirectory = run(json, "--aggregate", json.resolveSibling("missing").toString());
        assertThat(notADirectory.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(notADirectory.err).contains("--aggregate needs a directory of JSON reports: " + json.resolveSibling("missing"));
        List<String> refused = new ArrayList<>();
        for (Option option : DsePreflight.options().getOptions())
        {
            String name = option.getLongOpt();
            if (DsePreflight.AGGREGATE_OPTIONS.contains(name) || name.equals("help"))
                continue;
            refused.add(name);
            Run misuse = run(json, "--aggregate", temporaryFolder.getRoot().toString(), option.hasArg() ? "--" + name + "=x" : "--" + name);
            assertThat(misuse.exitCode).as(name).isEqualTo(DsePreflight.EXIT_ERROR);
            // the Paxos rollback mode refuses --aggregate first
            assertThat(misuse.err).as(name).startsWith(name.equals("paxos-rollback") ? "--aggregate does not apply to --paxos-rollback"
                                                                                     : "--" + name + " does not apply to --aggregate");
        }
        assertThat(refused).contains("dse-home", "data-dir");
        Run help = run(json, "--help");
        assertThat(help.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(help.out).contains("--aggregate");
        assertThat(help.out.replaceAll("\\s+", " "))
            .contains("Inspects a DSE 6.8/6.9 or DSE 5.1 node").contains("With --aggregate, checks the JSON reports of the");
        assertThat(help.out.replaceAll("\\s+", " "))
            .contains("Exit codes: 0 ready (warnings allowed), 1 blocking findings or cluster not ready, 2 usage or inspection error.");
        assertThat(help.out.lines()).anyMatch(l -> l.matches("^ +--paxos-rollback .*"));
        assertThat(help.out.replaceAll("\\s+", " "))
        .contains("(2 replicas)")
        .contains("(--cql reads.cql: reads-local-serial.cql, reads-after-start.cql)");
        assertThat(json).doesNotExist();
    }

    /** A column of a type DSE 5.1 does not read is no finding of a DSE 6 node. */
    @Test
    public void aColumnTypeDse51DoesNotReadIsNoFindingOfADse6Node() throws IOException
    {
        DseNodeFixture node = node();
        node.writeRows("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY,
                       column("lab", "wide", "custom", "regular", -1,
                              "'org.apache.cassandra.db.marshal.LegacyTimeUUIDType'"));
        assertReady(run(node));
    }

    /** DSE 5.1's keyspace checks and the check of a table row named after a view do not run on a DSE 6 node. */
    @Test
    public void theDse51ChecksOfKeyspacesAndViewRowsDoNotRunOnADse6Node() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), true);
        Object tables = ((Map<?, ?>) run(node).report.inputs.get("schema")).get("tables");
        Map<String, String> local = Map.of("class", "org.apache.cassandra.locator.LocalStrategy");
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("spark_system").with("durable_writes", true).with("replication", simpleStrategy()),
                       row("g").with("durable_writes", true).with("replication", simpleStrategy()),
                       row("g_system").with("durable_writes", true).with("replication", simpleStrategy()),
                       row("g_pvt").with("durable_writes", true).with("replication", local));
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY,
                       withTableOptions(row("lab", "wide_by_v"), stcs(), lz4()).with("flags", Set.of("compound")));
        Run run = run(node);
        assertThat(run.report.findings).noneMatch(f -> List.of("GRAPH_KEYSPACE", "NON_CORE_KEYSPACE",
                                                               "VIEW_TABLE_ROW").contains(f.code));
        // the row named after the view is a table of DSE 6's schema
        assertThat(((Map<?, ?>) run.report.inputs.get("schema")).get("tables")).isEqualTo((Integer) tables + 1);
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
        assertThat(run.messages("UNREADABLE_SCHEMA")).contains("format, which this tool does not read");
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
        .doesNotContain("; ");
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
    public void sstablesOnlyNoteWhateverTheCommitLog() throws IOException
    {
        // a running DSE node always has a commit log segment, and so has a drained one: the segments tell nothing
        DseNodeFixture node = node();
        DseFixtures.unpackCommitLogSegment(DseVersion.DSE_6_8_65, node.commitLog);
        Run run = assertReady(run(node));
        assertThat(run.messages("SSTABLES_ONLY")).endsWith("without what DSE has not flushed");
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

    /**
     * A remove record whose time is between that of the sstable's other files and that of its Statistics.db, written
     * again since: the node accepts it in its DSE mode, and so does the tool, which runs in NONE, both in a table
     * directory it inspects and in one of system_schema, whose rows it reads. A time after both fails verification.
     */
    @Test
    public void aRemoveRecordTheNodeAcceptsInItsModeIsValid() throws IOException
    {
        long others = 1_700_000_000_000L;
        DseNodeFixture node = node();
        Path table = Files.createDirectories(node.data.resolve("lab")
                                                 .resolve("wide-a6472ef0b80b11f1acb39d12a1a4d70a"));
        for (String sstable : List.of("bb-1-bti", "bb-2-bti"))
            for (String component : List.of("Data.db", "TOC.txt", "Statistics.db"))
                Files.write(table.resolve(sstable + '-' + component), new byte[0]);
        setTimes(table, "bb-1-bti-", others, others + 20_000);
        commitRewrite(table, "bb-2-bti-", "bb-1-bti-", 3, others + 10_000);
        Path keyspaces;
        try (Stream<Path> directories = Files.list(node.data.resolve("system_schema")))
        {
            keyspaces = directories.filter(d -> d.getFileName().toString().startsWith("keyspaces-"))
                                   .findFirst().orElseThrow();
        }
        String replaced;
        List<Path> files;
        try (Stream<Path> list = Files.list(keyspaces))
        {
            files = list.filter(f -> f.getFileName().toString().endsWith("-Data.db")).collect(Collectors.toList());
            replaced = files.get(0).getFileName().toString().replace("Data.db", "");
        }
        try (Stream<Path> list = Files.list(keyspaces))
        {
            files = list.filter(f -> f.getFileName().toString().startsWith(replaced)).collect(Collectors.toList());
        }
        for (Path file : files)
            Files.copy(file, keyspaces.resolve(file.getFileName().toString().replace(replaced, "bb-90000-bti-")));
        setTimes(keyspaces, replaced, others, others + 20_000);
        commitRewrite(keyspaces, "bb-90000-bti-", replaced, files.size(), others + 10_000);
        Run run = assertReady(run(node));
        assertThat(run.findings("TXN_LOG_INVALID")).isEmpty();
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();
        assertThat(DatabaseDescriptor.getOnDiskStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);

        // the Statistics.db of the same time as the other files: the remove record is after all of them
        setTimes(table, "bb-1-bti-", others, others);
        assertThat(assertBlocked(run(node), "TXN_LOG_INVALID").messages("TXN_LOG_INVALID")).contains(table.toString());
        setTimes(table, "bb-1-bti-", others, others + 20_000);
        setTimes(keyspaces, replaced, others, others);
        assertThat(run(node).exitCode).isNotEqualTo(DsePreflight.EXIT_READY);
    }

    /** Sets the times of the files of an sstable: {@code statsTime} for its Statistics.db, {@code time} otherwise. */
    private static void setTimes(Path directory, String sstable, long time, long statsTime) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            for (Path file : files.filter(f -> f.getFileName().toString().startsWith(sstable))
                                  .collect(Collectors.toList()))
                Files.setLastModifiedTime(file, FileTime.fromMillis(file.getFileName().toString()
                                                                        .endsWith("-Statistics.db") ? statsTime
                                                                                                    : time));
        }
    }

    /** Writes the log of a committed rewrite of {@code removed} into {@code added}, as DSE 6 writes it. */
    private static void commitRewrite(Path table, String added, String removed, int files, long removedAt)
    throws IOException
    {
        List<String> records = List.of(logRecord("ADD", table.resolve(added).toUri().toString(), 0, files),
                                       logRecord("REMOVE", table.resolve(removed).toUri().toString(), removedAt, files),
                                       logRecord("COMMIT", "", 0, 0));
        Files.write(table.resolve("bb_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log"), records);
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
        assertThat(run(nodeWithInternodeTls("6.9.7", "all", true)).findings("INTERNODE_TLS")).hasSize(1)
                                                                       .allMatch(f -> f.severity == Finding.Severity.WARNING);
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
                Run run = run(nodeWithInternodeTls(release, "all", legacy));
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
    static DseNodeFixture withInternodeTls(DseNodeFixture node, String dseVersion, String internodeEncryption, @Nullable Boolean legacySslStoragePort)
    throws IOException
    {
        withRelease(node, dseVersion);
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

    /** {@code node} made to run DSE {@code dseVersion} ({@code 6.<minor>.<patch>}), with its peers and its installation. */
    private static DseNodeFixture withRelease(DseNodeFixture node, String dseVersion) throws IOException
    {
        String release = release(dseVersion);
        node.editLocal(local -> {
            local.put("release_version", release);
            local.put("dse_version", dseVersion);
        });
        node.editPeers(peers -> peers.forEach(peer -> {
            peer.put("release_version", release);
            peer.put("dse_version", dseVersion);
        }));
        Files.write(node.dseHome.resolve("ds_version.txt"), ("DSVersion=" + dseVersion + "-0c77b67\n").getBytes(StandardCharsets.UTF_8));
        return node;
    }

    /** The release DSE {@code dseVersion} ({@code 6.<minor>.<patch>}) records. */
    private static String release(String dseVersion)
    {
        return "4.0.0." + dseVersion.replace(".", "");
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

    /**
     * The rollback check takes the options of its inputs and --json only, refusing the others; --snapshot alone names
     * both rollback modes; the help names the check and its exit codes.
     */
    @Test
    public void theRollbackCheckTakesOnlyItsOptions() throws IOException
    {
        Path json = temporaryFolder.getRoot().toPath().resolve("unused.json");
        List<String> refused = new ArrayList<>();
        for (Option option : DsePreflight.options().getOptions())
        {
            String name = option.getLongOpt();
            if (DsePreflight.ROLLBACK_CHECK_OPTIONS.contains(name) || name.equals("help"))
                continue;
            refused.add(name);
            Run misuse = run(json, "--rollback-check", option.hasArg() ? "--" + name + "=x" : "--" + name);
            assertThat(misuse.exitCode).as(name).isEqualTo(DsePreflight.EXIT_ERROR);
            // the Paxos rollback mode and the aggregate mode refuse it first
            String refusal = name.equals("paxos-rollback") ? "--rollback-check does not apply to --paxos-rollback"
                             : name.equals("aggregate") ? "--rollback-check does not apply to --aggregate"
                             : "--" + name + " does not apply to --rollback-check";
            assertThat(misuse.err).as(name).startsWith(refusal);
        }
        assertThat(refused).contains("dse-yaml", "rackdc", "jvm-options", "cql", "dc").doesNotContain("snapshot");
        Run snapshotAlone = run(json, "--snapshot", "pre-hcd-x");
        assertThat(snapshotAlone.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(snapshotAlone.err).startsWith("--snapshot applies only to --paxos-rollback and --rollback-check");
        Run help = run(json, "--help");
        assertThat(help.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(help.out.lines()).anyMatch(l -> l.matches("^ +--rollback-check .*"))
                                    .anyMatch(l -> l.matches("^ +--in-place .*"));
        assertThat(help.out.replaceAll("\\s+", " "))
        .contains("dsepreflight --rollback-check [options] check a node to roll back to DSE 5.1 (--in-place: " +
                  "without the restore)")
        .contains("With --rollback-check, checks a node of HCD 2.0 to roll back to DSE 5.1, from the snapshot or, " +
                  "with --in-place, in place.")
        .contains("With --rollback-check: 0 the node can go back to DSE 5.1 (warnings allowed), 1 blocking findings, " +
                  "2 usage or inspection error.");
        assertThat(json).doesNotExist();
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

    /** Writes the replication of system_auth, over the one DSE stored. */
    private static void writeAuthReplication(DseNodeFixture node, Map<String, String> replication) throws IOException
    {
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), row("system_auth").with("durable_writes", true).with("replication", replication));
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
