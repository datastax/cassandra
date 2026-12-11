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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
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
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.hints.HintsDescriptorBytes;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.row;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.section;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The preflight inspection run through its command line ({@link DsePreflight#run}) on a DSE 6.8.65 node laid out from
 * the fixtures ({@link DseNodeFixture}): the node as DSE left it is ready to upgrade, and each forbidden feature added to
 * a copy of it makes the tool exit with a blocking finding naming it. The JSON report written with {@code --json} is
 * what the assertions read.
 */
public class DsePreflightTest
{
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
        Run run = assertReady(run(node));
        assertThat(run.report.node.releaseVersion).isEqualTo(DseVersion.DSE_6_9_26.releaseVersion);
        assertThat(run.report.storageCompatibilityMode).isEqualTo("DSE_6_9");
        assertThat(run.messages("DSE_RELEASE")).isEqualTo("DSE 6.9.26 is accepted");
        // that node ran in another cluster, which the configuration of the 6.8.65 node does not describe
        assertThat(run.messages("IDENTITY_MISMATCH")).contains("Test Cluster");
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
        node.editYaml("dse.yaml", yaml -> section(yaml, "tiered_storage_options").put("strategy1", Map.of("tiers", List.of(Map.of("paths", List.of("/mnt1"))))));
        Run run = assertBlocked(run(node), "TIERED_STORAGE");
        assertThat(run.messages("TIERED_STORAGE")).contains("tiered_storage_options [strategy1]");
    }

    @Test
    public void encryptedTablesBlock() throws IOException
    {
        DseNodeFixture node = node();
        node.editYaml("dse.yaml", yaml -> section(yaml, "system_info_encryption").put("enabled", true));
        Run run = assertBlocked(run(node), "TDE_TABLE");
        assertThat(run.findings("TDE_TABLE")).hasSize(1);
        assertThat(run.messages("TDE_TABLE")).isEqualTo("system_info_encryption.enabled is true in dse.yaml");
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
    public void filesTheToolCannotReadBlock() throws IOException
    {
        DseNodeFixture node = node();
        Files.delete(node.metadata.resolve("nodes").resolve("local"));
        Files.delete(node.conf.resolve("dse.yaml"));
        Run run = assertBlocked(run(node), "NOT_A_DSE_NODE");
        assertThat(run.messages("UNREADABLE_INPUT")).contains("cannot read dse.yaml");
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
        try (SSTableTxnWriter writer = node.startWriting("system_schema", "keyspaces", List.of("keyspace_name"), List.of(),
                                                         row("being_written").with("durable_writes", true)
                                                                             .with("replication", Map.of("class", "org.apache.cassandra.locator.SimpleStrategy",
                                                                                                         "replication_factor", "1"))))
        {
            List<Path> inProgress;
            try (Stream<Path> files = Files.walk(node.data.resolve("system_schema")))
            {
                inProgress = files.filter(p -> p.getFileName().toString().contains("-900000-")).collect(Collectors.toList());
            }
            assertThat(inProgress).as("the sstable being written").anyMatch(p -> p.toString().endsWith("-Data.db"))
                                  .noneMatch(p -> p.toString().endsWith("-TOC.txt"));
            assertReady(run(node));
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
        assertThat(run.findings("UNREADABLE_INPUT")).noneMatch(f -> f.message.contains("dse.yaml"));
    }

    @Test
    public void theMajorReleaseOfUpgradedPeersIsThatOfThisBuild()
    {
        assertThat(NodeInspector.upgradedMajor("6.1.0")).isEqualTo(6);
        assertThat(NodeInspector.upgradedMajor("Unknown")).as("a build that does not know its release").isEqualTo(NodeInspector.HCD_20_MAJOR);
        assertThat(NodeInspector.upgradedMajor()).isEqualTo(NodeInspector.upgradedMajor(FBUtilities.getReleaseVersionString()));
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

    // ---- command line ----

    @Test
    public void wrongUsageExitsWithTwo() throws IOException
    {
        Path json = temporaryFolder.getRoot().toPath().resolve("unused.json");
        Run unknown = run(json, "--no-such-option");
        assertThat(unknown.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(unknown.err).contains("no-such-option");
        Run arguments = run(json, "unexpected");
        assertThat(arguments.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(arguments.err).contains("unexpected arguments: [unexpected]");
        Run help = run(json, "--help");
        assertThat(help.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(help.out).contains("--json").doesNotContain("--nodetool");
        assertThat(help.out.replaceAll("\\s+", " "))
            .contains("Exit codes: 0 ready (warnings allowed), 1 blocking findings, 2 usage or inspection error.");
        assertThat(json).doesNotExist();
    }
}
