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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The checks of the transaction logs of a DSE 5.1.51 node ({@link Dse51NodeFixture}), run in the mode of the tool as
 * {@code tools/bin/dsepreflight} starts it: {@code NONE}. In that mode this JVM cannot write the big {@code me}
 * sstables of the schema changes the upgrade requires, so the node keeps its schema as captured and the blocking
 * findings of that schema ({@link #CAPTURED_SCHEMA_CODES}) are left out of the assertions.
 */
public class Dse51TransactionLogsPreflightTest
{
    /** The blocking findings of the schema as captured, which the operator clears on DSE 5.1 before the upgrade. */
    private static final Set<String> CAPTURED_SCHEMA_CODES =
        Set.of("VIEW_TABLE_ROW", "MATERIALIZED_VIEW", "ROW_LEVEL_ACCESS", "COMPACT_STORAGE", "UNLOADABLE_CLASS");

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void initialise()
    {
        DatabaseDescriptor.clientInitialization();
        assertThat(DatabaseDescriptor.getConfiguredStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);
    }

    /** The node as it ran, with Thrift turned off in its cassandra.yaml. */
    private Dse51NodeFixture thriftOff() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath());
        node.replace(NodeLayout.CASSANDRA_YAML, "start_rpc: true", "start_rpc: false");
        return node;
    }

    private DsePreflightTest.Run run(Dse51NodeFixture node) throws IOException
    {
        Path json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        DsePreflightTest.Run run = DsePreflightTest.run(json, node.args());
        assertThat(DatabaseDescriptor.getConfiguredStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);
        return run;
    }

    private static DsePreflightTest.Run assertExit(DsePreflightTest.Run run, int exitCode)
    {
        assertThat(run.exitCode).as("exit code; output:\n%s%s", run.out, run.err).isEqualTo(exitCode);
        return run;
    }

    /** The blocking findings of a run but those of the schema as captured. */
    private static Set<String> blockingBesidesSchema(DsePreflightTest.Run run)
    {
        Set<String> codes = new LinkedHashSet<>(run.codes(Finding.Severity.BLOCKING));
        codes.removeAll(CAPTURED_SCHEMA_CODES);
        return codes;
    }

    /** A copy of the system.paxos sstables of the fixtures in the node, with a copy of {@code me-1-big} as me-2-big. */
    private static Path paxosWithACopy(Dse51NodeFixture node, List<Path> replaced) throws IOException
    {
        Path source = DseFixtures.dse51().paxosSSTableDirectory();
        Path paxos = node.data.resolve("system").resolve(source.getFileName().toString());
        Dse51NodeFixture.copyTree(source, paxos);
        try (Stream<Path> files = Files.list(paxos))
        {
            replaced.addAll(files.filter(f -> f.getFileName().toString().startsWith("me-1-big-"))
                                 .collect(Collectors.toList()));
        }
        for (Path file : replaced)
            Files.copy(file, paxos.resolve(file.getFileName().toString().replace("me-1-big-", "me-2-big-")));
        return paxos;
    }

    /** Writes the log of a committed rewrite of me-1-big into me-2-big, its remove record at {@code updateTime}. */
    private static void commitRewrite(Path paxos, int files, long updateTime) throws IOException
    {
        List<String> records = List.of(DsePreflightTest.logRecord("ADD", paxos.resolve("me-2-big").toString(), 0,
                                                                  files),
                                       DsePreflightTest.logRecord("REMOVE", paxos.resolve("me-1-big").toString(),
                                                                  updateTime, files),
                                       "COMMIT:[,0,0][2613697770]");
        Files.write(paxos.resolve("me_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log"), records);
    }

    /**
     * An encrypted system.paxos sstable a committed rewrite replaced, still on disk next to its plain replacement, is
     * not checked.
     */
    @Test
    public void anEncryptedSSTableACommittedRewriteReplacedIsLeftOut() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        List<Path> replaced = new ArrayList<>();
        Path paxos = paxosWithACopy(node, replaced);
        Dse51PreflightTest.encrypt(paxos.resolve("me-1-big-CompressionInfo.db"));
        assertThat(blockingBesidesSchema(assertExit(run(node), DsePreflight.EXIT_BLOCKED)))
        .containsExactly("TDE_TABLE");

        long updateTime = 0;
        for (Path file : replaced)
            updateTime = Math.max(updateTime, Files.getLastModifiedTime(file).toMillis());
        // a committed rewrite as DSE 5.1 logs it: the update time of the remove record is its sstable's newest file
        commitRewrite(paxos, replaced.size(), updateTime);
        DsePreflightTest.Run run = run(node);
        assertThat(blockingBesidesSchema(run)).as("output:\n%s", run.out).isEmpty();
        assertThat(run.findings("TDE_TABLE")).isEmpty();
        assertThat(run.findings("TXN_LOG_INVALID")).isEmpty();
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();
    }

    /**
     * A remove record whose time is between that of the sstable's other files and that of its Statistics.db, written
     * again since: the node accepts it in DSE_5_1 (CASSANDRA-18119), and so does the tool. A time after both fails.
     */
    @Test
    public void aRemoveRecordTheNodeAcceptsInItsModeIsValid() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        List<Path> replaced = new ArrayList<>();
        Path paxos = paxosWithACopy(node, replaced);
        long others = 1_700_000_000_000L;
        for (Path file : replaced)
        {
            boolean stats = file.getFileName().toString().endsWith("-Statistics.db");
            Files.setLastModifiedTime(file, FileTime.fromMillis(stats ? others + 20_000 : others));
        }
        commitRewrite(paxos, replaced.size(), others + 10_000);
        DsePreflightTest.Run run = run(node);
        assertThat(blockingBesidesSchema(run)).as("output:\n%s", run.out).isEmpty();
        assertThat(run.findings("TXN_LOG_INVALID")).isEmpty();
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();

        Dse51NodeFixture later = thriftOff();
        List<Path> laterReplaced = new ArrayList<>();
        Path laterPaxos = paxosWithACopy(later, laterReplaced);
        for (Path file : laterReplaced)
            Files.setLastModifiedTime(file, FileTime.fromMillis(others));
        commitRewrite(laterPaxos, laterReplaced.size(), others + 10_000);
        assertThat(assertExit(run(later), DsePreflight.EXIT_BLOCKED).messages("TXN_LOG_INVALID"))
        .contains(laterPaxos.toString());
    }

    /** The table directory of system_traces.events. */
    private static final String EVENTS = "events-8826e8e9e16a372887533bc1fc713c25";

    /**
     * A transaction log whose records fail verification blocks, one that cannot be read warns; the entry of each names
     * the sstables of its table directory without a TOC.txt, which SSTABLE_WITHOUT_TOC leaves out.
     */
    @Test
    public void aTransactionLogThatFailsVerificationBlocks() throws IOException
    {
        Dse51NodeFixture node = thriftOff();
        // a table whose rows the tool does not read: only the scan of the data directories sees its log
        Path table = Files.createDirectories(node.data.resolve("system_traces").resolve(EVENTS));
        String log = "me_txn_compaction_" + TimeUUID.Generator.nextTimeUUID() + ".log";
        Files.write(table.resolve(log), "not a record\nanother invalid record\n".getBytes(StandardCharsets.UTF_8));
        Files.write(table.resolve("me-800-big-Data.db"), new byte[0]);
        DsePreflightTest.Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(blockingBesidesSchema(run)).containsExactly("TXN_LOG_INVALID");
        assertThat(run.findings("TXN_LOG_UNREADABLE")).isEmpty();
        assertThat(run.messages("TXN_LOG_INVALID")).contains(table + " (" + log + ": Failed to parse [not a record]")
                                                   .endsWith("; without a TOC.txt: me-800-big-Data.db)");

        // a log of an operation this build does not know, next to a compatible sstable without TOC.txt
        Dse51NodeFixture unknown = thriftOff();
        Path unknownTable = Files.createDirectories(unknown.data.resolve("system_traces").resolve(EVENTS));
        Files.write(unknownTable.resolve("me_txn_dsenodesync_" + TimeUUID.Generator.nextTimeUUID() + ".log"),
                    "ADD:[x,0,1][2]\n".getBytes(StandardCharsets.UTF_8));
        Files.write(unknownTable.resolve("me-800-big-Data.db"), new byte[0]);
        DsePreflightTest.Run unknownRun = run(unknown);
        assertThat(blockingBesidesSchema(unknownRun)).as("output:\n%s", unknownRun.out).isEmpty();
        assertThat(unknownRun.messages("TXN_LOG_UNREADABLE")).contains(unknownTable.toString())
                                                             .endsWith("; without a TOC.txt: me-800-big-Data.db)");
        assertThat(unknownRun.findings("SSTABLE_WITHOUT_TOC")).isEmpty();
    }
}
