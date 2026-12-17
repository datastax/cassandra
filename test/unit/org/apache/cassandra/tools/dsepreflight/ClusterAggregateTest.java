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
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The aggregate mode of the preflight inspection ({@code --aggregate}): on reports of fixture nodes produced by the tool
 * itself, and on reports built here, one per rule of the cluster-wide check.
 */
public class ClusterAggregateTest
{
    private static final String RELEASE = "4.0.0.6865";
    private static final String SCHEMA = "78b1789d-6787-353b-9443-b33b3c0d7120";

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void initialise()
    {
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "bb"))
        {
            DatabaseDescriptor.clientInitialization();
        }
    }

    /** The result of {@code dsepreflight --aggregate <directory> --json <file>}. */
    private static final class Aggregate
    {
        final int exitCode;
        final String out;
        final Map<String, Object> json;

        Aggregate(int exitCode, String out, Map<String, Object> json)
        {
            this.exitCode = exitCode;
            this.out = out;
            this.json = json;
        }

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> findings()
        {
            return (List<Map<String, Object>>) json.get("findings");
        }

        Set<String> codes(String severity)
        {
            return findings().stream().filter(f -> severity.equals(f.get("severity"))).map(f -> (String) f.get("code")).collect(Collectors.toSet());
        }

        String messages(String code)
        {
            return findings().stream().filter(f -> code.equals(f.get("code"))).map(f -> (String) f.get("message")).collect(Collectors.joining("\n"));
        }
    }

    private Aggregate aggregate(Path directory) throws IOException
    {
        return aggregate(directory, temporaryFolder.newFolder().toPath().resolve("aggregate.json"));
    }

    private static Aggregate aggregate(Path directory, Path json) throws IOException
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream stream = new PrintStream(out, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(new String[]{ "--aggregate", directory.toString(), "--json", json.toString() }, stream, stream);
        }
        byte[] report = Files.readAllBytes(json);
        DsePreflightTest.assertNoPlanDecisionIds(out.toString(StandardCharsets.UTF_8), new String(report, StandardCharsets.UTF_8));
        Map<String, Object> parsed = JsonUtils.JSON_OBJECT_MAPPER.readValue(report, new TypeReference<Map<String, Object>>() {});
        return new Aggregate(exitCode, out.toString(StandardCharsets.UTF_8), parsed);
    }

    // ---- reports of the fixture nodes ----

    @Test
    public void reportsOfTheFixtureNodesAgreeOnceTheyDescribeTheSameCluster() throws IOException
    {
        Path reports = temporaryFolder.newFolder("reports").toPath();
        DseNodeFixture first = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        DseNodeFixture second = DseNodeFixture.create(temporaryFolder.newFolder().toPath(), DseFixtures.nodesDirectoryMixed());
        assertThat(DsePreflightTest.run(reports.resolve("node2.json"), second.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(DsePreflightTest.run(reports.resolve("node1.json"), first.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);

        // node 1's files were taken a week before node 2's: another schema version, and node 3 still on DSE
        Aggregate stale = aggregate(reports);
        assertThat(stale.exitCode).as(stale.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(stale.codes("BLOCKING")).containsExactlyInAnyOrder("SCHEMA_DISAGREEMENT", "MISSING_REPORT");
        assertThat(stale.messages("MISSING_REPORT")).contains("192.168.57.13 (host id ed39c7b2-7f97-4a0a-91fc-71398afe1d12) listed by [192.168.57.11]");
        assertThat(stale.messages("UPGRADED_PEERS")).contains("192.168.57.13");

        // node 1 as it would be after node 3's upgrade, at node 2's schema version
        NodeReport secondReport = read(reports.resolve("node2.json"));
        first.editLocal(local -> local.put("schema_version", uuidAsDseWritesIt(secondReport.node.schemaVersion)));
        first.editPeers(peers -> peers.forEach(peer -> {
            if (secondReport.peers.stream().anyMatch(p -> p.upgraded && p.hostId.equals(hostId(peer))))
                peer.put("release_version", "5.0.7.0-SNAPSHOT");
            else
                peer.put("schema_version", uuidAsDseWritesIt(secondReport.node.schemaVersion));
        }));
        assertThat(DsePreflightTest.run(reports.resolve("node1.json"), first.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        Aggregate ready = aggregate(reports);
        assertThat(ready.exitCode).as(ready.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(ready.json).containsEntry("result", NodeReport.READY).containsEntry("reports_read", 2);
        assertThat(ready.codes("BLOCKING")).isEmpty();
        assertThat(ready.messages("UPGRADED_PEERS")).contains("192.168.57.13");
        assertThat(ready.out).contains("Result: READY");
    }

    /** A UUID as DSE writes it in its nodes files: an array of two longs. */
    private static List<Long> uuidAsDseWritesIt(String uuid)
    {
        UUID parsed = UUID.fromString(uuid);
        return List.of(parsed.getMostSignificantBits(), parsed.getLeastSignificantBits());
    }

    private static String hostId(Map<String, Object> entry)
    {
        List<?> parts = (List<?>) entry.get("host_id");
        return new UUID(((Number) parts.get(0)).longValue(), ((Number) parts.get(1)).longValue()).toString();
    }

    // ---- one rule at a time ----

    @Test
    public void aClusterOfReadyNodesThatListEachOtherIsReady() throws IOException
    {
        Path reports = cluster(3);
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).as(aggregate.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.json).containsEntry("reports_read", 3);
        assertThat(aggregate.json.get("warnings_by_code")).isEqualTo(Map.of("AUTH_CONFIG_CHANGE", List.of("10.0.0.1", "10.0.0.2", "10.0.0.3")));
        assertThat(aggregate.out).contains("Reports read: 3\n")
                                 .contains("  10.0.0.2 (node2.json): READY, 0 blocking, 1 warnings\n")
                                 .contains("AUTH_CONFIG_CHANGE: 10.0.0.1, 10.0.0.2, 10.0.0.3");
    }

    @Test
    public void aBlockedNodeBlocksTheCluster() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node2.json"), report -> {
            report.result = NodeReport.BLOCKED;
            report.findings.add(Finding.blocking("SEARCH_INDEX", "DSE Search indexes: ks.t.i"));
        });
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.messages("NODE_BLOCKED")).isEqualTo("nodes not ready: 10.0.0.2 [SEARCH_INDEX]");
    }

    /** A ready result with a blocking finding, or a blocked one without, is a node that is not ready. */
    @Test
    public void theResultAndTheFindingsMustAgree() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> report.findings.add(Finding.blocking("SEARCH_INDEX", "DSE Search indexes: ks.t.i")));
        rewrite(reports.resolve("node2.json"), report -> report.result = NodeReport.BLOCKED);
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.messages("NODE_BLOCKED")).isEqualTo("nodes not ready: 10.0.0.1 [SEARCH_INDEX], 10.0.0.2 (BLOCKED, without a blocking finding)");
    }

    @Test
    public void aSingleNodeThatRecordsNoPeerIsReady() throws IOException
    {
        Path reports = cluster(1);
        assertThat(read(reports.resolve("node1.json")).peers).isEmpty();
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).as(aggregate.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();

        // two reports of one node: DUPLICATE_REPORT
        Files.copy(reports.resolve("node1.json"), reports.resolve("node1-again.json"));
        Aggregate duplicate = aggregate(reports);
        assertThat(duplicate.codes("BLOCKING")).containsExactly("DUPLICATE_REPORT");
    }

    /** Patch releases of one DSE line warn; another line, or a release of no DSE line, blocks. */
    @Test
    public void patchReleasesOfOneLineWarn() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> report.node.releaseVersion = "4.0.0.6864");
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).as(aggregate.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.codes("WARNING")).contains("MIXED_RELEASES");
        assertThat(aggregate.messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record different patch releases of the same DSE line: 4.0.0.6864 on 10.0.0.1; " +
                   RELEASE + " on 10.0.0.2, 10.0.0.3");

        // DSE 6.9 patch releases among themselves
        for (String node : List.of("node1.json", "node2.json", "node3.json"))
            rewrite(reports.resolve(node), report -> report.node.releaseVersion = "4.0.0.6926");
        rewrite(reports.resolve("node2.json"), report -> report.node.releaseVersion = "4.0.0.6919");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.codes("WARNING")).contains("MIXED_RELEASES");

        // DSE 5.1 patch releases among themselves; DSE 5.1 beside DSE 6.9 blocks
        for (String node : List.of("node1.json", "node2.json", "node3.json"))
            rewrite(reports.resolve(node), report -> report.node.releaseVersion = "3.11.3.5151");
        rewrite(reports.resolve("node2.json"), report -> report.node.releaseVersion = "3.11.3.5140");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record different patch releases of the same DSE line: 3.11.3.5140 on 10.0.0.2; " +
                   "3.11.3.5151 on 10.0.0.1, 10.0.0.3");
        rewrite(reports.resolve("node3.json"), report -> report.node.releaseVersion = "4.0.0.6926");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).containsExactly("MIXED_RELEASES");
        assertThat(aggregate.messages("MIXED_RELEASES")).startsWith("the nodes record release_version of different DSE lines: ");

        // a release of no DSE line (DSE 6.7) beside DSE 6.8
        reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> report.node.releaseVersion = "4.0.0.678");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).containsExactly("MIXED_RELEASES");
        assertThat(aggregate.messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record release_version of different DSE lines: 4.0.0.678 on 10.0.0.1; " + RELEASE +
                   " on 10.0.0.2, 10.0.0.3");

        // without release_version, the line of the dse_version: DSE 6.9 beside DSE 6.8 blocks
        reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> {
            report.node.releaseVersion = null;
            report.node.dseVersion = "6.9.26";
        });
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).containsExactly("MIXED_RELEASES");
        assertThat(aggregate.messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record release_version of different DSE lines: " + RELEASE + " on 10.0.0.2, 10.0.0.3; " +
                   "DSE 6.9.26 on 10.0.0.1");
        rewrite(reports.resolve("node1.json"), report -> report.node.dseVersion = "6.8.64");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record different patch releases of the same DSE line: " + RELEASE + " on 10.0.0.2, " +
                   "10.0.0.3; DSE 6.8.64 on 10.0.0.1");

        // DSE 5.1 reports without release_version that differ in dse_version
        for (String node : List.of("node1.json", "node2.json", "node3.json"))
            rewrite(reports.resolve(node), report -> {
                report.node.releaseVersion = null;
                report.node.dseVersion = "5.1.51";
            });
        rewrite(reports.resolve("node2.json"), report -> report.node.dseVersion = "5.1.40");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record different patch releases of the same DSE line: DSE 5.1.40 on 10.0.0.2; " +
                   "DSE 5.1.51 on 10.0.0.1, 10.0.0.3");

        // one DSE 5.1 patch release, recorded with and without its release, then another one
        for (String node : List.of("node1.json", "node3.json"))
            rewrite(reports.resolve(node), report -> report.node.releaseVersion = "3.11.3.5151");
        rewrite(reports.resolve("node2.json"), report -> report.node.dseVersion = "5.1.51");
        aggregate = aggregate(reports);
        assertThat(aggregate.codes("BLOCKING")).isEmpty();
        assertThat(aggregate.codes("WARNING")).doesNotContain("MIXED_RELEASES");
        rewrite(reports.resolve("node2.json"), report -> report.node.dseVersion = "5.1.40");
        assertThat(aggregate(reports).messages("MIXED_RELEASES"))
        .isEqualTo("the nodes record different patch releases of the same DSE line: 3.11.3.5151 on 10.0.0.1, " +
                   "10.0.0.3; DSE 5.1.40 on 10.0.0.2");
    }

    @Test
    public void releasesSchemaVersionsAndClusterNamesMustAgree() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> report.node.releaseVersion = "4.0.0.6926");
        rewrite(reports.resolve("node2.json"), report -> report.node.schemaVersion = "42be62c3-6cac-39ac-8412-42c8cbd3485c");
        rewrite(reports.resolve("node3.json"), report -> report.node.clusterName = "other");
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.codes("BLOCKING")).containsExactlyInAnyOrder("MIXED_RELEASES", "SCHEMA_DISAGREEMENT", "CLUSTER_NAMES");
        assertThat(aggregate.messages("MIXED_RELEASES")).isEqualTo("the nodes record release_version of different DSE lines: " +
                                                                   RELEASE + " on 10.0.0.2, 10.0.0.3; 4.0.0.6926 on 10.0.0.1");
        assertThat(aggregate.messages("SCHEMA_DISAGREEMENT")).isEqualTo("the nodes record different schema versions: " +
                                                                        "42be62c3-6cac-39ac-8412-42c8cbd3485c on 10.0.0.2; " +
                                                                        SCHEMA + " on 10.0.0.1, 10.0.0.3");
        assertThat(aggregate.messages("CLUSTER_NAMES")).startsWith("the reports come from more than one cluster: ")
                                                       .contains("other on 10.0.0.3; ");

        // a report whose nodes/local was not read names none of them: not compared, NODE_BLOCKED names it
        reports = cluster(3);
        rewrite(reports.resolve("node3.json"), report -> {
            report.result = NodeReport.BLOCKED;
            report.findings.add(Finding.blocking("UNREADABLE_INPUT", "cannot read nodes/local"));
            report.node = new NodeReport.Node();
        });
        Aggregate unread = aggregate(reports);
        assertThat(unread.codes("BLOCKING")).containsExactlyInAnyOrder("NODE_BLOCKED", "MISSING_REPORT");
        assertThat(unread.messages("NODE_BLOCKED")).isEqualTo("nodes not ready: host3 [UNREADABLE_INPUT]");
    }

    @Test
    public void everyDsePeerNeedsAReportButUpgradedOnesDoNot() throws IOException
    {
        Path reports = cluster(3);
        Files.delete(reports.resolve("node3.json"));
        Aggregate missing = aggregate(reports);
        assertThat(missing.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(missing.messages("MISSING_REPORT")).isEqualTo("DSE nodes without a report: 10.0.0.3 (host id 00000000-0000-0000-0000-000000000003) " +
                                                                 "listed by [10.0.0.1, 10.0.0.2]");

        for (String file : List.of("node1.json", "node2.json"))
            rewrite(reports.resolve(file), report -> report.peers.stream().filter(p -> "10.0.0.3".equals(p.address)).forEach(p -> {
                p.upgraded = true;
                p.releaseVersion = "5.0.7.0";
            }));
        Aggregate upgraded = aggregate(reports);
        assertThat(upgraded.exitCode).as(upgraded.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(upgraded.messages("UPGRADED_PEERS")).isEqualTo("nodes already running HCD 2.0 (no report needed): " +
                                                                  "10.0.0.3 (host id 00000000-0000-0000-0000-000000000003)");

        // a peer recorded without a host id is matched by address
        reports = cluster(2);
        rewrite(reports.resolve("node1.json"), report -> report.peers.get(0).hostId = null);
        assertThat(aggregate(reports).codes("BLOCKING")).isEmpty();
    }

    /**
     * A file that is not JSON, or not a node report of this tool and format (an aggregate report among them), or a report
     * with an empty entry, cannot be used; the others are aggregated.
     */
    @Test
    public void reportsThatCannotBeUsedBlock() throws IOException
    {
        Path reports = cluster(2);
        Files.copy(reports.resolve("node1.json"), reports.resolve("node1-again.json"));
        Files.write(reports.resolve("broken.json"), "{ not json".getBytes(StandardCharsets.UTF_8));
        Files.write(reports.resolve("other-tool.json"), "{\"tool\": \"something else\"}".getBytes(StandardCharsets.UTF_8));
        Files.write(reports.resolve("null.json"), "null".getBytes(StandardCharsets.UTF_8));
        rewrite(reports.resolve("node2.json"), report -> report.formatVersion = NodeReport.FORMAT_VERSION + 1);
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.codes("BLOCKING")).containsExactlyInAnyOrder("UNREADABLE_REPORT", "DUPLICATE_REPORT", "MISSING_REPORT");
        String notANodeReport = " (not a node report of format " + NodeReport.FORMAT_VERSION + ')';
        assertThat(aggregate.messages("UNREADABLE_REPORT")).startsWith("reports that cannot be read: broken.json (")
                                                          .contains("node2.json" + notANodeReport)
                                                          .contains("null.json" + notANodeReport)
                                                          .contains("other-tool.json" + notANodeReport);
        assertThat(aggregate.messages("DUPLICATE_REPORT")).isEqualTo("more than one report for the same node: " +
                                                                     "00000000-0000-0000-0000-000000000001: [10.0.0.1 (node1-again.json), " +
                                                                     "10.0.0.1 (node1.json)]");
        assertThat(aggregate.json).containsEntry("reports_read", 2);

        Aggregate empty = aggregate(temporaryFolder.newFolder().toPath());
        assertThat(empty.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(empty.codes("BLOCKING")).containsExactly("NO_REPORT");
        assertThat(empty.messages("NO_REPORT")).startsWith("no report in ");

        // empty entries, findings without code or severity, and an aggregate report written into the directory
        reports = cluster(6);
        rewrite(reports.resolve("node2.json"), report -> report.peers.add(null));
        rewrite(reports.resolve("node3.json"), report -> report.findings.add(null));
        rewrite(reports.resolve("node4.json"), report -> report.findings.add(Finding.warning(null, "a warning without code")));
        rewrite(reports.resolve("node5.json"), report -> {
            report.result = NodeReport.BLOCKED;
            report.findings.add(Finding.blocking(null, "a blocking finding without code"));
        });
        rewrite(reports.resolve("node6.json"), report -> report.findings.get(0).severity = null);
        aggregate(reports, reports.resolve("aggregate.json"));
        Aggregate entries = aggregate(reports);
        String incomplete = " (a null section or entry, or a finding without code or severity)";
        assertThat(entries.messages("UNREADABLE_REPORT")).isEqualTo("reports that cannot be read: aggregate.json" + notANodeReport +
                                                                    ", node2.json" + incomplete + ", node3.json" + incomplete +
                                                                    ", node4.json" + incomplete + ", node5.json" + incomplete +
                                                                    ", node6.json" + incomplete);
        assertThat(entries.json).containsEntry("reports_read", 1);

        // JSON of the wrong shape or types, null sections, a directory named *.json: one line each
        reports = cluster(1);
        Files.write(reports.resolve("array.json"), "[]".getBytes(StandardCharsets.UTF_8));
        Files.createDirectory(reports.resolve("directory.json"));
        String nodeReport = "\"tool\": \"" + NodeReport.TOOL + "\", \"kind\": \"node\", ";
        Files.write(reports.resolve("node-text.json"), ("{" + nodeReport + "\"format_version\": 2, \"node\": \"x\"}").getBytes(StandardCharsets.UTF_8));
        Files.write(reports.resolve("format-text.json"), ("{" + nodeReport + "\"format_version\": \"2\"}").getBytes(StandardCharsets.UTF_8));
        Files.write(reports.resolve("null-sections.json"), ("{" + nodeReport + "\"format_version\": 2, \"node\": null, \"peers\": null, " +
                                                            "\"findings\": null}").getBytes(StandardCharsets.UTF_8));
        Aggregate shapes = aggregate(reports);
        String messages = shapes.messages("UNREADABLE_REPORT");
        assertThat(messages).doesNotContain("\n")
                            .contains("array.json" + notANodeReport)
                            .contains("directory.json (")
                            .contains("format-text.json" + notANodeReport)
                            .contains("node-text.json (MismatchedInputException: ")
                            .contains("null-sections.json" + incomplete);
        assertThat(shapes.json).containsEntry("reports_read", 1);

        // a peer recorded with neither address nor host id cannot be matched
        reports = cluster(1);
        rewrite(reports.resolve("node1.json"), report -> report.peers.add(new NodeReport.Peer()));
        assertThat(aggregate(reports).messages("MISSING_REPORT")).isEqualTo("DSE nodes without a report: (no address) listed by [10.0.0.1]");

        // a ready report followed by more JSON, such as a second report appended to the file
        reports = cluster(1);
        Path appended = reports.resolve("node1.json");
        Files.write(appended, Files.readAllBytes(appended), StandardOpenOption.APPEND);
        Aggregate trailing = aggregate(reports);
        assertThat(trailing.exitCode).as(trailing.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(trailing.messages("UNREADABLE_REPORT"))
        .startsWith("reports that cannot be read: ")
        .contains("node1.json (MismatchedInputException");
    }

    /** Reports with unknown keys, or without the keys the aggregate does not compare, are read. */
    @Test
    public void reportsAreReadLeniently() throws IOException
    {
        Path reports = cluster(2);
        editJson(reports.resolve("node1.json"), json -> {
            json.put("added_later", 1);
            json.remove("generated_at");
            json.remove("software_version");
            json.remove("inputs");
        });
        Aggregate aggregate = aggregate(reports);
        assertThat(aggregate.exitCode).as(aggregate.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(aggregate.json).containsEntry("reports_read", 2);
    }

    /**
     * INTERNODE_TLS: DSE nodes that differ in internode_encryption (absent: none; case ignored) or, with encryption, in
     * ssl_storage_port (absent: 7001) warn; without encryption the port is not compared.
     */
    @Test
    public void internodeTlsSettingsMustAgree() throws IOException
    {
        Path reports = cluster(3);
        rewrite(reports.resolve("node1.json"), report -> {
            report.node.internodeEncryption = "none";
            report.node.sslStoragePort = "7001";
        });
        // without encryption ssl_storage_port is not used, so it may differ
        rewrite(reports.resolve("node3.json"), report -> report.node.sslStoragePort = "7011");
        Aggregate agreeing = aggregate(reports);
        assertThat(agreeing.exitCode).as(agreeing.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(agreeing.codes("WARNING")).doesNotContain("INTERNODE_TLS");
        assertThat(agreeing.codes("BLOCKING")).doesNotContain("MIXED_STORAGE_PORTS");

        // the same mode written in another case, the default port written out on one node only
        rewrite(reports.resolve("node1.json"), report -> report.node.internodeEncryption = "ALL");
        rewrite(reports.resolve("node2.json"), report -> report.node.internodeEncryption = "all");
        rewrite(reports.resolve("node3.json"), report -> {
            report.node.internodeEncryption = "all";
            report.node.sslStoragePort = null;
        });
        assertThat(aggregate(reports).codes("WARNING")).doesNotContain("INTERNODE_TLS");

        rewrite(reports.resolve("node1.json"), report -> report.node.internodeEncryption = null);
        rewrite(reports.resolve("node3.json"), report -> report.node.sslStoragePort = "7443");
        Aggregate differing = aggregate(reports);
        assertThat(differing.exitCode).as(differing.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(differing.codes("WARNING")).containsExactly("INTERNODE_TLS");
        assertThat(differing.messages("INTERNODE_TLS"))
        .isEqualTo("the DSE nodes differ in their internode TLS settings: internode_encryption all, ssl_storage_port 7001 on 10.0.0.2; " +
                   "internode_encryption all, ssl_storage_port 7443 on 10.0.0.3; internode_encryption none on 10.0.0.1");
    }

    /**
     * INTERNODE_TLS on a node of DSE 6.9.7+ without DSE's legacy TLS port is a blocking finding of that node, so the cluster
     * is not ready (NODE_BLOCKED names it); the same node with the setting true, a warning, leaves the cluster ready.
     */
    @Test
    public void aNodeWithoutDsesLegacyTlsPortBlocksTheCluster() throws IOException
    {
        Path nodeReports = temporaryFolder.newFolder().toPath();
        Path without = nodeReports.resolve("without.json");
        Path with = nodeReports.resolve("with.json");
        DseNodeFixture withoutPort = DsePreflightTest.withInternodeTls(DseNodeFixture.create(temporaryFolder.newFolder().toPath()), "6.9.26", "all", null);
        DseNodeFixture withPort = DsePreflightTest.withInternodeTls(DseNodeFixture.create(temporaryFolder.newFolder().toPath()), "6.9.26", "all", true);
        assertThat(DsePreflightTest.run(without, withoutPort.args()).exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(DsePreflightTest.run(with, withPort.args()).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        NodeReport blocked = read(without);
        NodeReport ready = read(with);
        assertThat(blocked.result).isEqualTo(NodeReport.BLOCKED);
        assertThat(ready.result).isEqualTo(NodeReport.READY);

        // node 2 of a three-node cluster takes the result and the INTERNODE_TLS finding of each run in turn
        Path reports = cluster(3);
        rewrite(reports.resolve("node2.json"), report -> {
            report.result = blocked.result;
            blocked.findings.stream().filter(f -> f.code.equals("INTERNODE_TLS")).forEach(report.findings::add);
        });
        Aggregate notReady = aggregate(reports);
        assertThat(notReady.exitCode).as(notReady.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(notReady.codes("BLOCKING")).containsExactly("NODE_BLOCKED");
        assertThat(notReady.messages("NODE_BLOCKED")).isEqualTo("nodes not ready: 10.0.0.2 [INTERNODE_TLS]");

        Path readyReports = cluster(3);
        rewrite(readyReports.resolve("node2.json"), report -> {
            report.result = ready.result;
            ready.findings.stream().filter(f -> f.code.equals("INTERNODE_TLS")).forEach(report.findings::add);
        });
        Aggregate readyCluster = aggregate(readyReports);
        assertThat(readyCluster.exitCode).as(readyCluster.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(readyCluster.codes("BLOCKING")).isEmpty();
    }

    /**
     * MIXED_STORAGE_PORTS: DSE nodes that differ in storage_port (absent: 7000, the default of both products;
     * compared as written, trimmed) block, with the value of each node; a report that could not read cassandra.yaml
     * is not compared.
     */
    @Test
    public void storagePortsMustAgree() throws IOException
    {
        Path reports = cluster(3);
        // the default written out on one node and left out on the others is no difference
        rewrite(reports.resolve("node1.json"), report -> report.node.storagePort = "7000");
        Aggregate agreeing = aggregate(reports);
        assertThat(agreeing.exitCode).as(agreeing.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(agreeing.codes("BLOCKING")).isEmpty();

        rewrite(reports.resolve("node3.json"), report -> report.node.storagePort = "7010");
        Aggregate differing = aggregate(reports);
        assertThat(differing.exitCode).as(differing.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(differing.codes("BLOCKING")).containsExactly("MIXED_STORAGE_PORTS");
        assertThat(differing.messages("MIXED_STORAGE_PORTS"))
        .isEqualTo("the DSE nodes differ in their storage_port: 7000 on 10.0.0.1, 10.0.0.2; 7010 on 10.0.0.3");

        // the same port other than the default everywhere, with internode encryption
        for (String file : List.of("node1.json", "node2.json", "node3.json"))
            rewrite(reports.resolve(file), report -> {
                report.node.internodeEncryption = "all";
                report.node.storagePort = "7010";
            });
        Aggregate sameOtherPort = aggregate(reports);
        assertThat(sameOtherPort.exitCode).as(sameOtherPort.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(sameOtherPort.codes("BLOCKING")).isEmpty();
        assertThat(sameOtherPort.codes("WARNING")).doesNotContain("INTERNODE_TLS");

        // one report without the key, the others on 7010: the default differs
        rewrite(reports.resolve("node1.json"), report -> report.node.storagePort = null);
        assertThat(aggregate(reports).messages("MIXED_STORAGE_PORTS"))
        .isEqualTo("the DSE nodes differ in their storage_port: 7000 on 10.0.0.1; 7010 on 10.0.0.2, 10.0.0.3");

        // the setting is compared as written: another form of the same number differs
        rewrite(reports.resolve("node1.json"), report -> report.node.storagePort = "0x1B62");
        assertThat(aggregate(reports).messages("MIXED_STORAGE_PORTS"))
        .isEqualTo("the DSE nodes differ in their storage_port: 0x1B62 on 10.0.0.1; 7010 on 10.0.0.2, 10.0.0.3");

        // a report that could not read cassandra.yaml (blocked for that already, with the finding the tool writes) is not
        // compared: its missing storage_port is not 7000, nor its missing internode_encryption none
        Path inspected = temporaryFolder.newFolder().toPath().resolve("unread.json");
        DseNodeFixture unreadable = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        Files.delete(unreadable.conf.resolve(NodeLayout.CASSANDRA_YAML));
        List<Finding> unreadInput = DsePreflightTest.run(inspected, unreadable.args()).report.findings.stream()
                                                    .filter(f -> f.code.equals("UNREADABLE_INPUT") && f.message.startsWith("cannot read "))
                                                    .collect(Collectors.toList());
        assertThat(unreadInput).hasSize(1).allMatch(f -> f.message.startsWith("cannot read cassandra.yaml: ") && f.severity == Finding.Severity.BLOCKING);
        rewrite(reports.resolve("node1.json"), report -> {
            report.node.storagePort = null;
            report.node.internodeEncryption = null;
            report.result = NodeReport.BLOCKED;
            report.findings.addAll(unreadInput);
        });
        Aggregate unread = aggregate(reports);
        assertThat(unread.exitCode).as(unread.out).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(unread.codes("BLOCKING")).containsExactly("NODE_BLOCKED");
        assertThat(unread.codes("WARNING")).doesNotContain("INTERNODE_TLS");
    }

    /** Two reports with different host ids at one broadcast address are of one node; two without a host id at two are not. */
    @Test
    public void duplicatesByHostIdOrBroadcastAddress() throws IOException
    {
        Path reports = cluster(3);
        Path stale = reports.resolve("node3-stale.json");
        Files.copy(reports.resolve("node3.json"), stale);
        rewrite(stale, report -> report.node.hostId = "00000000-0000-0000-0000-000000000033");
        assertThat(aggregate(reports).messages("DUPLICATE_REPORT"))
        .isEqualTo("more than one report for the same node: address 10.0.0.3: [10.0.0.3 (node3-stale.json), 10.0.0.3 (node3.json)]");

        reports = cluster(3);
        rewrite(reports.resolve("node1.json"), ClusterAggregateTest::withoutHostId);
        rewrite(reports.resolve("node2.json"), ClusterAggregateTest::withoutHostId);
        Aggregate apart = aggregate(reports);
        assertThat(apart.codes("BLOCKING")).doesNotContain("DUPLICATE_REPORT");

        // a copy of node 3's report without its host id, at node 3's address
        Path copy = reports.resolve("node3-copy.json");
        Files.copy(reports.resolve("node3.json"), copy);
        rewrite(copy, ClusterAggregateTest::withoutHostId);
        assertThat(aggregate(reports).messages("DUPLICATE_REPORT"))
        .isEqualTo("more than one report for the same node: address 10.0.0.3: [10.0.0.3 (node3-copy.json), 10.0.0.3 (node3.json)]");
    }

    /** Three hundred reports, one cluster: the aggregate reads them all and stays READY. */
    @Test
    public void threeHundredReports() throws IOException
    {
        int size = 300;
        Aggregate ready = aggregate(cluster(size));
        assertThat(ready.exitCode).as(ready.out).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(ready.json).containsEntry("reports_read", size);
    }

    /** The files are taken in the order of their paths, whatever the order the file system lists them in. */
    @Test
    public void theFilesAreTakenInTheOrderOfTheirPaths() throws IOException
    {
        Path reports = cluster(1);
        for (String name : List.of("c", "h", "a", "f", "b", "g", "e", "d"))
            Files.write(reports.resolve(name + ".json"), "{}".getBytes(StandardCharsets.UTF_8));
        String notANodeReport = " (not a node report of format " + NodeReport.FORMAT_VERSION + "), ";
        assertThat(aggregate(reports).messages("UNREADABLE_REPORT"))
        .isEqualTo("reports that cannot be read: a.json" + notANodeReport + "b.json" + notANodeReport + "c.json" + notANodeReport +
                   "d.json" + notANodeReport + "e.json" + notANodeReport + "f.json" + notANodeReport + "g.json" + notANodeReport +
                   "h.json (not a node report of format " + NodeReport.FORMAT_VERSION + ')');
    }

    /** Without --json the aggregate is printed only. */
    @Test
    public void withoutTheJsonOptionNothingIsWritten() throws IOException
    {
        Path reports = cluster(2);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream stream = new PrintStream(out, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(new String[]{ "--aggregate", reports.toString() }, stream, stream);
        }
        assertThat(exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(out.toString(StandardCharsets.UTF_8)).contains("Reports read: 2").contains("Result: READY");
        try (Stream<Path> files = Files.list(reports))
        {
            assertThat(files.map(f -> f.getFileName().toString())).containsExactlyInAnyOrder("node1.json", "node2.json");
        }
    }

    /** The launcher run with DSE_HOME exported, as on a DSE node: it does not pass --dse-home to --aggregate. */
    @Test
    public void theLauncherAggregatesWithDseHomeExported() throws IOException
    {
        Path reports = cluster(2);
        ToolRunner.ToolResult tool = ToolRunner.invoke(Map.of("DSE_HOME", temporaryFolder.getRoot().toString()),
                                                       List.of("tools/bin/dsepreflight", "--aggregate",
                                                               reports.toString()));
        assertThat(tool.getExitCode()).as("%s%s", tool.getStdout(), tool.getStderr())
                                      .isEqualTo(DsePreflight.EXIT_READY);
        assertThat(tool.getStdout()).contains("Result: READY");
    }

    /** A --json that cannot be written fails the run, after the findings are printed. */
    @Test
    public void aJsonFileThatCannotBeWrittenFailsTheRun() throws IOException
    {
        Path reports = cluster(2);
        Path json = temporaryFolder.getRoot().toPath().resolve("missing").resolve("aggregate.json");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream stream = new PrintStream(out, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(new String[]{ "--aggregate", reports.toString(), "--json", json.toString() }, stream, stream);
        }
        assertThat(exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(out.toString(StandardCharsets.UTF_8)).contains("Result: READY").contains("the aggregate failed: ");
        assertThat(json).doesNotExist();
    }

    // ---- helpers ----

    /** The reports of a ready cluster of {@code size} DSE nodes 10.0.0.1, 10.0.0.2, ..., each listing the others as DSE peers. */
    private Path cluster(int size) throws IOException
    {
        Path directory = temporaryFolder.newFolder().toPath();
        for (int i = 1; i <= size; i++)
        {
            NodeReport report = new NodeReport();
            report.result = NodeReport.READY;
            report.softwareVersion = FBUtilities.getReleaseVersionString();
            report.generatedAt = FBUtilities.now().toString();
            report.hostname = "host" + i;
            report.node.hostId = hostId(i);
            report.node.broadcastAddress = address(i);
            report.node.listenAddress = address(i);
            report.node.clusterName = "prod";
            report.node.releaseVersion = RELEASE;
            report.node.schemaVersion = SCHEMA;
            report.findings.add(Finding.warning("AUTH_CONFIG_CHANGE", "DSE security classes"));
            for (int j = 1; j <= size; j++)
            {
                if (j == i)
                    continue;
                NodeReport.Peer peer = new NodeReport.Peer();
                peer.address = address(j);
                peer.hostId = hostId(j);
                peer.releaseVersion = RELEASE;
                peer.schemaVersion = SCHEMA;
                report.peers.add(peer);
            }
            write(directory.resolve("node" + i + ".json"), report);
        }
        return directory;
    }

    /** The address of node {@code i}: 10.0.0.1 to 10.0.0.250, then 10.0.1.1 on. */
    private static String address(int i)
    {
        return i <= 250 ? "10.0.0." + i : "10.0.1." + (i - 250);
    }

    private static String hostId(int i)
    {
        return String.format("00000000-0000-0000-0000-%012d", i);
    }

    private static void write(Path file, NodeReport report) throws IOException
    {
        Files.write(file, JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
    }

    private static NodeReport read(Path file) throws IOException
    {
        return JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(file), NodeReport.class);
    }

    /** The report of a node whose nodes/local records no host id: blocked, and still aggregated. */
    private static void withoutHostId(NodeReport report)
    {
        report.node.hostId = null;
        report.result = NodeReport.BLOCKED;
        report.findings.add(Finding.blocking("UNREADABLE_INPUT", "nodes/local records no host id"));
    }

    /** Edits a report as a JSON map, to write what the tool never writes. */
    private static void editJson(Path file, Consumer<Map<String, Object>> edit) throws IOException
    {
        Map<String, Object> json = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(file), new TypeReference<Map<String, Object>>() {});
        edit.accept(json);
        Files.write(file, JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(json));
    }

    private static void rewrite(Path file, Consumer<NodeReport> edit) throws IOException
    {
        NodeReport report = read(file);
        edit.accept(report);
        write(file, report);
    }
}
