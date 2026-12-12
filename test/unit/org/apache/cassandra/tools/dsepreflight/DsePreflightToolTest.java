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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.tools.OfflineToolUtils;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.tools.ToolRunner.ToolResult;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The preflight inspection run as the operator runs it, through {@code main} in a JVM where nothing initialised the
 * configuration before (so with this software's default trie version, not DSE 6's): it initialises itself as a client,
 * exits with its exit code, and loads neither the schema, nor a keyspace, nor the commit log, nor the server.
 */
public class DsePreflightToolTest extends OfflineToolUtils
{
    /** The threads the tool may leave behind, most of them started by the read of the sstables. */
    private static final String[] OPTIONAL_THREADS = { "Reference-Reaper", "NonPeriodicTasks:[1-9]", "ScheduledTasks:[1-9]", "ScheduledFastTasks:[1-9]",
                                                       "OptionalTasks:[1-9]", "ForkJoinPool.commonPool-worker-[0-9]+",
                                                       "process reaper", "ObjectCleanerThread", "Strong-Reference-Leak-Detector:[1-9]",
                                                       "LocalPool-Cleaner(-networking|-chunk-cache)", "JNA Cleaner", "Attach Listener" };

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void theToolRunsAsAnOfflineClientThroughMain() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        Map<String, String> before = node.fingerprint();
        Path json = temporaryFolder.getRoot().toPath().resolve("report.json");
        ToolResult tool = ToolRunner.invokeClass(DsePreflight.class, node.args("--json", json.toString()));
        assertThat(tool.getExitCode()).as("%s%s", tool.getStdout(), tool.getStderr()).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(tool.getStdout()).contains("Result: READY").contains("storage_compatibility_mode to set: DSE_6_8");
        assertThat(node.fingerprint()).isEqualTo(before);

        NodeReport report = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json), NodeReport.class);
        assertThat(report.result).isEqualTo(NodeReport.READY);
        assertThat(report.findings).noneMatch(f -> f.code.equals("SSTABLE_FORMAT") || f.code.equals("UNREADABLE_SCHEMA"));

        assertSchemaNotLoaded();
        assertKeyspaceNotLoaded();
        assertSystemKSNotLoaded();
        assertCLSMNotLoaded();
        assertServerNotLoaded();
        assertNoUnexpectedThreadsStarted(OPTIONAL_THREADS, false);
    }

    /**
     * A DSE 5.1.51 node through {@code main}, in a JVM without the DSE 5.1 compatibility mode: its big me sstables are
     * read from scratch copies, its schema checked, its files stay unchanged, and nothing of the server is loaded.
     */
    @Test
    public void aDse51NodeIsInspectedAsAnOfflineClientThroughMain() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath());
        Map<String, String> before = node.fingerprint();
        Path json = temporaryFolder.getRoot().toPath().resolve("report-dse51.json");
        ToolResult tool = ToolRunner.invokeClass(DsePreflight.class, node.args("--json", json.toString()));
        // the node ran with Thrift on, as DSE installs it, and its schema holds what the schema checks block
        assertThat(tool.getExitCode()).as("%s%s", tool.getStdout(), tool.getStderr())
                                      .isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(tool.getStdout()).startsWith("DSE 5.1 preflight inspection").contains("[THRIFT]");
        assertThat(node.fingerprint()).isEqualTo(before);

        NodeReport report = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json), NodeReport.class);
        assertThat(report.findings).filteredOn(f -> f.severity == Finding.Severity.BLOCKING)
                                   .extracting(f -> f.code)
                                   .containsExactlyInAnyOrder("THRIFT", "COMPACT_STORAGE", "UNLOADABLE_CLASS",
                                                              "ROW_LEVEL_ACCESS", "MATERIALIZED_VIEW",
                                                              "VIEW_TABLE_ROW");
        assertThat(report.node.hostId).isEqualTo(Dse51Fixtures.HOST_IDS.get(0).toString());

        assertSchemaNotLoaded();
        assertKeyspaceNotLoaded();
        assertSystemKSNotLoaded();
        assertCLSMNotLoaded();
        assertServerNotLoaded();
        assertNoUnexpectedThreadsStarted(OPTIONAL_THREADS, false);
    }

    /** The aggregate mode through {@code main}, on the report of one fixture node: it blocks for the peers without one. */
    @Test
    public void theAggregateRunsAsAnOfflineClientThroughMain() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        Path reports = temporaryFolder.newFolder("reports").toPath();
        ToolResult inspection = ToolRunner.invokeClass(DsePreflight.class, node.args("--json", reports.resolve("node1.json").toString()));
        assertThat(inspection.getExitCode()).as("%s%s", inspection.getStdout(), inspection.getStderr()).isEqualTo(DsePreflight.EXIT_READY);

        Path json = temporaryFolder.getRoot().toPath().resolve("aggregate.json");
        ToolResult tool = ToolRunner.invokeClass(DsePreflight.class, "--aggregate", reports.toString(), "--json", json.toString());
        assertThat(tool.getExitCode()).as("%s%s", tool.getStdout(), tool.getStderr()).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(tool.getStdout()).contains("Reports read: 1").contains("Result: BLOCKED").contains("[MISSING_REPORT]");
        Map<String, Object> aggregate = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json), new TypeReference<Map<String, Object>>() {});
        assertThat(aggregate).containsEntry("kind", NodeReport.AGGREGATE).containsEntry("result", NodeReport.BLOCKED).containsEntry("reports_read", 1);

        assertSchemaNotLoaded();
        assertKeyspaceNotLoaded();
        assertSystemKSNotLoaded();
        assertCLSMNotLoaded();
        assertServerNotLoaded();
    }

    /**
     * The rollback check through {@code main}, on the node as DSE 5.1.51 left it with a segment of this software
     * holding writes: that segment is read and its entries counted without loading {@code CommitLogSegment}, and
     * nothing of the server is loaded.
     */
    @Test
    public void theRollbackCheckRunsAsAnOfflineClientThroughMain() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath());
        Path segment = Dse51RollbackInspectionTest.segmentWithMutations(node.commitLog,
                                                                        temporaryFolder.newFolder().toPath());
        Map<String, String> before = node.fingerprint();
        Path json = temporaryFolder.getRoot().toPath().resolve("rollback.json");
        ToolResult tool = ToolRunner.invokeClass(DsePreflight.class, node.rollbackCheckArgs("--json", json.toString()));
        // it has no snapshot; DSE 5.1.51's own segment is kept for DSE 5.1 to replay
        assertThat(tool.getExitCode()).as("%s%s", tool.getStdout(), tool.getStderr())
                                      .isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(tool.getStdout()).startsWith("DSE 5.1 rollback check of this node")
                                    .contains("[SNAPSHOT_MISSING]")
                                    .contains("[COMMITLOG_UNFLUSHED]")
                                    .contains(segment.getFileName() + " (")
                                    .doesNotContain("COMMITLOG_UNREADABLE")
                                    .doesNotContain("HINTS_TARGETS_UNKNOWN");
        assertThat(node.fingerprint()).isEqualTo(before);
        Map<String, Object> report = JsonUtils.JSON_OBJECT_MAPPER.readValue(Files.readAllBytes(json),
                                                                            new TypeReference<>() {});
        assertThat(report).containsEntry("kind", NodeReport.ROLLBACK_CHECK)
                          .containsEntry("result", NodeReport.BLOCKED)
                          .doesNotContainKey("peers");

        assertSchemaNotLoaded();
        assertKeyspaceNotLoaded();
        assertSystemKSNotLoaded();
        assertCLSMNotLoaded();
        assertClassNotLoaded("org.apache.cassandra.db.commitlog.CommitLogSegment");
        assertServerNotLoaded();
        assertNoUnexpectedThreadsStarted(OPTIONAL_THREADS, false);
    }

    @Test
    public void wrongUsageExitsWithTwoThroughMain()
    {
        ToolResult tool = ToolRunner.invokeClass(DsePreflight.class, "--no-such-option");
        assertThat(tool.getExitCode()).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(tool.getStderr()).contains("no-such-option");
    }
}
