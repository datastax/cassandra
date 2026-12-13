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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.nodes.CC4NodesFileReader;
import org.apache.cassandra.nodes.Dse6TruncationRecords;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.TruncationRecord;
import org.apache.cassandra.service.CacheService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a node upgraded in place leaves on disk after running in the DSE 6 mode, and therefore what a rollback to DSE
 * has to do. The HCD 1.2 nodes write the same files as DSE nodes (trie {@code bb}, numeric generations); node 2 is
 * stopped while node 1 is down for its upgrade, which makes the upgraded node write hints, and the commit log segment
 * and a hints file for node 2 of the DSE 6.8.65 fixtures are put in place before the restart, as a node that was not
 * drained leaves them. After writes, a flush and a stop of the node (the harness stop flushes every table and fsyncs
 * hints and commit log, the state a drain followed by a stop leaves), every configured directory is compared with an
 * allowlist:
 * <ul>
 * <li>data directories: only {@code bb} sstable components with numeric generations, in every keyspace (system
 *     keyspaces included), and new ones written by this software; DSE reads them: keep; plus this software's paxos
 *     repair state {@code system/_paxos_repair_state/ballot.meta}: delete, in place as from the snapshot (DSE
 *     accepts LWT proposals without updating it, and a later upgrade that found it would not rebuild the record of
 *     the proposals left uncommitted that the Paxos repair before the switch to Paxos v2 relies on); a transaction
 *     log that a drain or a crash leaves, {@code bb_txn_<type>_<id>.log} with the remove records DSE 6 checks (the
 *     stop here leaves none): keep, DSE 6 completes it at its start
 *     ({@code DseTransactionLogs});</li>
 * <li>commit log: only this software's {@code CommitLog-6-*.log} segments (version 6, which DSE 6 replays): keep.
 *     Every DSE segment found at the start (one here) is replayed (its rows are in the data) and deleted, so that it
 *     is not replayed again (a later deletion stays deleted after a restart, tested); the writes it held to the
 *     tables this software does not know (in the fixture NodeSync's status and checkpoints, which NodeSync rebuilds;
 *     those of any other DSE-only table, which nothing rebuilds) are lost with it;</li>
 * <li>hints: only this software's {@code <host id>-<ts>-1.hints}, {@code .crc32} and {@code -1-Statistics.hints}
 *     (version 1, which DSE 6 delivers): keep. DSE's own {@code <host id>-<ts>-v1.hints} files and their companions
 *     are delivered in place and stay byte for byte as DSE wrote them until delivered: keep. Here every hint stays
 *     pending: the peer stays down, and the in-JVM instances never start the hints dispatch (no gossip, see
 *     {@link #startHintsDispatch});</li>
 * <li>metadata: {@code nodes/peers} byte-for-byte unchanged, {@code nodes/local} unchanged but for the truncation
 *     records of the tables this software truncated (here at its start), added to DSE's: keep; the import marker
 *     {@code nodes/.imported-by-hcd}: delete. A later upgrade of the node already imports again when DSE rewrote
 *     {@code nodes/local} or {@code nodes/peers} after the rollback (the marker records their size, modification time
 *     and CRC32); deleting it makes that upgrade a first import whatever DSE did, without relying on the fingerprint or
 *     on the host id check. Its temporary file {@code nodes/.hcd-import-marker.tmp}, left only by a crash while the
 *     marker is written: delete too; the upgrade marker {@code dse-upgrade-in-progress}: keep while the cluster is
 *     mixed (it is what refuses a start of this software without the mode);</li>
 * <li>saved caches: only cache files of this software, if any (none after a forced save here): delete.</li>
 * </ul>
 * A real first start also snapshots the local system keyspaces ({@code snapshots/upgrade-<old>-<new>-<ts>}, from
 * {@code SystemKeyspace.snapshotOnVersionChange}), which the in-JVM start skips; the snapshot is the restore point of
 * the system tables for a rollback: keep.
 * The content of the system tables and of {@code system_schema} written by this software cannot be checked by
 * a directory walk, and is not checked here. Last, a truncation record saved without its copy into DSE's
 * {@code nodes/local}, as a crash between the two leaves it, is copied by the next start.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6RollbackArtefactsTest extends DseDialectTestBase
{
    private static final String FIXTURE_KEYSPACE = DseFixtures.FIXTURE_KEYSPACE;

    /** {@code bb-<generation>-bti-<component>}, optionally below a keyspace/table directory. */
    private static final Pattern BB_COMPONENT = Pattern.compile("(?:.*/)?bb-([0-9]+)-bti-[A-Za-z+0-9_.-]+");
    private static final Pattern COMMIT_LOG_SEGMENT_V6 = Pattern.compile("CommitLog-6-[0-9]+\\.log");
    private static final Pattern HINTS_FILE_V1 =
        Pattern.compile("[0-9a-f-]{36}-[0-9]+-1(\\.hints|\\.crc32|-Statistics\\.hints)");
    private static final String PAXOS_REPAIR_STATE = "system/_paxos_repair_state/ballot.meta";
    /** DSE's key of the truncation records in {@code nodes/local}. */
    private static final String TRUNCATED_AT = "truncated_at";
    private static final Pattern SAVED_CACHE = Pattern.compile(".*(KeyCache|RowCache|CounterCache).*\\.(db|crc)");

    @Test
    public void rollbackKeepsCommitLogAndHintsAndDeletesCachesAndTheImportMarkerOnly() throws Throwable
    {
        AtomicInteger highestGenerationBeforeUpgrade = new AtomicInteger(-1);
        Map<String, byte[]> nodeFilesBeforeUpgrade = new HashMap<>();
        Map<String, byte[]> dseHintsBeforeUpgrade = new HashMap<>();
        String fixtureSegment = DseFixtures.commitLogSegmentGz(DseVersion.DSE_6_8_65).getFileName().toString()
                                           .replace(".gz", "");

        dse6TestCase(2)
        .nodesToUpgrade(1)
        .setup(cluster -> {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v text)");
            for (int i = 0; i < 20; i++)
                cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (?, ?)",
                                               ConsistencyLevel.ALL, i, "v" + i);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);
            // the fixture table with the id it had on the DSE node that wrote the segment
            for (String statement : fixtureSchema(DseVersion.DSE_6_8_65, 2))
                cluster.schemaChange(statement);
            cluster.schemaChange("ALTER TABLE " + FIXTURE_KEYSPACE + ".t WITH gc_grace_seconds = 0");
            highestGenerationBeforeUpgrade.set(highestGeneration(dataFiles(cluster.get(1).config()), KEYSPACE));
        })
        .runBeforeNodeRestart((cluster, node) -> {
            // node 2 goes down only now, while node 1 is stopped: the HCD 1.2 stand-in must not write hints of its own
            // (named with its messaging version, 11) that a real DSE node would have written as -v1 files instead
            try
            {
                cluster.get(2).shutdown().get();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
            // the harness has already configured the node for the DSE 6 mode
            IInstanceConfig config = cluster.get(node).config();
            Path nodes = Path.of(config.getString("metadata_directory")).resolve("nodes");
            for (String name : new String[]{ "local", "peers" })
                nodeFilesBeforeUpgrade.put(name, read(nodes.resolve(name)));
            try
            {
                DseFixtures.unpackCommitLogSegment(DseVersion.DSE_6_8_65,
                                                   Path.of(config.getString("commitlog_directory")));
                for (Path file : writeDseHintsFile(Path.of(config.getString("hints_directory")),
                                               cluster.get(2).config().hostId(), true))
                    dseHintsBeforeUpgrade.put(file.getFileName().toString(), read(file));
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        })
        .runAfterNodeUpgrade((cluster, node) -> {
            assertThat(compatStatus(cluster, node)).contains("Storage compatibility mode   : DSE_6_8");
            // the DSE segment was replayed at the start: the data set of the fixtures README
            assertThat(cluster.get(node).executeInternal("SELECT count(*) FROM " + FIXTURE_KEYSPACE + ".t")[0][0])
            .isEqualTo((long) DseFixtures.COLLECTION_TABLE_COUNT_STAR);
            String row25 = "SELECT v FROM " + FIXTURE_KEYSPACE + ".t WHERE id = 25 AND ck = 'ck2'";
            assertThat(cluster.get(node).executeInternal(row25)[0][0]).isEqualTo("val50");
            // and deleted, with one line naming it
            String deleted = "Deleted DataStax Enterprise 6 commit log segment .*" + fixtureSegment +
                             ", read at the start";
            assertThat(cluster.get(node).logs().grep(deleted).getResult()).hasSize(1);

            String downPeer = cluster.get(2).config().hostId().toString();
            // RF 2 and one replica down: every write at ONE leaves a hint for the down peer
            for (int i = 100; i < 120; i++)
                cluster.coordinator(node).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (?, ?)",
                                                  ConsistencyLevel.ONE, i, "v" + i);
            cluster.get(node).flush(KEYSPACE);
            invokable(cluster, node).runOnInstance(() -> {
                try
                {
                    CacheService.instance.saveCaches();
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            });

            // a deletion whose tombstone is purged (gc_grace_seconds 0, major compaction) must survive a restart: the
            // DSE segment is deleted after its replay, not replayed again at every start
            cluster.get(node).executeInternal("DELETE FROM " + FIXTURE_KEYSPACE + ".t WHERE id = 25");
            cluster.get(node).flush(FIXTURE_KEYSPACE);
            sleepMillis(1100); // the tombstone's deletion time must be in the past for gc_grace_seconds 0 to purge it
            // twice: the replay flush wrote one sstable spanning the ranges of every data directory, which the first
            // major compaction only splits per directory; the second merges the replayed rows and the tombstone, and
            // purges them
            cluster.get(node).nodetoolResult("compact", FIXTURE_KEYSPACE, "t").asserts().success();
            cluster.get(node).nodetoolResult("compact", FIXTURE_KEYSPACE, "t").asserts().success();
            assertThat(invokable(cluster, node).callOnInstance(Dse6RollbackArtefactsTest::partition25OnDisk))
            .as("partition 25 and its tombstone purged by the compaction").isEmpty();

            // the harness stop flushes every table, fsyncs the hints and closes the commit log, as a drain and a stop
            // do (a real drain cannot precede it here: the harness stop flushes the schema tables again)
            cluster.get(node).shutdown().get();

            IInstanceConfig config = cluster.get(node).config();

            List<String> data = dataFiles(config);
            assertThat(data).isNotEmpty();
            // the paxos repair state of this software (not written by the 4.0 line or DSE) is the one non-sstable file
            assertThat(data).contains(PAXOS_REPAIR_STATE);
            assertThat(data).allMatch(n -> n.equals(PAXOS_REPAIR_STATE) || BB_COMPONENT.matcher(n).matches(),
                                      "only trie bb components, numeric generations: " + data);
            assertThat(highestGeneration(data, KEYSPACE)).as("sstables written by this software")
                                                        .isGreaterThan(highestGenerationBeforeUpgrade.get());
            assertThat(data).anyMatch(n -> n.startsWith(FIXTURE_KEYSPACE + "/") && n.endsWith("-Data.db"));

            List<String> commitLog = walk(config.getString("commitlog_directory"));
            assertThat(commitLog).anyMatch(n -> COMMIT_LOG_SEGMENT_V6.matcher(n).matches());
            assertThat(commitLog).allMatch(n -> COMMIT_LOG_SEGMENT_V6.matcher(n).matches(),
                                           "commit log version 6 only: " + commitLog);

            List<String> hints = walk(config.getString("hints_directory"));
            assertThat(hints).anyMatch(n -> n.startsWith(downPeer) && n.endsWith("-1.hints"));
            assertThat(hints).allMatch(n -> HINTS_FILE_V1.matcher(n).matches() || dseHintsBeforeUpgrade.containsKey(n),
                                       "hints version 1 and the DSE file: " + hints);
            Path hintsDir = Path.of(config.getString("hints_directory"));
            for (Map.Entry<String, byte[]> file : dseHintsBeforeUpgrade.entrySet())
                assertThat(read(hintsDir.resolve(file.getKey()))).as(file.getKey() + " untouched")
                                                                 .isEqualTo(file.getValue());

            Path metadataDir = Path.of(config.getString("metadata_directory"));
            assertThat(walk(metadataDir.toString())).containsExactlyInAnyOrder("dse-upgrade-in-progress",
                                                                               "nodes/local",
                                                                               "nodes/peers",
                                                                               "nodes/.imported-by-hcd");
            Path nodesDir = metadataDir.resolve("nodes");
            assertThat(read(nodesDir.resolve("peers"))).as("nodes/peers untouched")
                                                      .isEqualTo(nodeFilesBeforeUpgrade.get("peers"));
            assertOnlyTruncationRecordsAdded(nodeFilesBeforeUpgrade.get("local"), nodesDir.resolve("local"));

            // even after a forced save no cache file is written here (trie tables do not use the key cache, the row and
            // counter caches are empty); whatever a real node saves is a cache file of this software
            List<String> caches = walk(config.getString("saved_caches_directory"));
            assertThat(caches).allMatch(n -> SAVED_CACHE.matcher(n).matches(), "saved caches only: " + caches);

            assertThat(walk(config.getString("cdc_raw_directory"))).as("no CDC segments").isEmpty();

            // restart: the DSE segment is gone, the purged partition stays deleted
            cluster.get(node).startup();
            // partition 25 held two regular rows (ck1, ck2)
            assertThat(cluster.get(node).executeInternal("SELECT count(*) FROM " + FIXTURE_KEYSPACE + ".t")[0][0])
            .isEqualTo((long) DseFixtures.COLLECTION_TABLE_COUNT_STAR - 2);
            assertThat(cluster.get(node).executeInternal("SELECT * FROM " + FIXTURE_KEYSPACE + ".t WHERE id = 25"))
            .isEmpty();

            // a truncation record saved without its copy into nodes/local, as a crash between the two leaves it: the
            // next start copies it
            Path local = metadataDir.resolve("nodes").resolve("local");
            UUID savedBeforeTheStart = UUID.randomUUID();
            saveWithoutCopy(cluster, node, savedBeforeTheStart, 1790300000100L);
            assertThat(Dse6TruncationRecords.read(local)).doesNotContainKey(savedBeforeTheStart);
            cluster.get(node).shutdown().get();
            cluster.get(node).startup();
            assertThat(Dse6TruncationRecords.read(local)).containsKey(savedBeforeTheStart);
            assertThat(local.resolveSibling("local.txn")).doesNotExist();
        })
        .run();
    }

    /** Saves a truncation record in the system tables of {@code node} only, as a crash right after the save. */
    private static void saveWithoutCopy(UpgradeableCluster cluster, int node, UUID table, long truncatedAt)
    {
        invokable(cluster, node).runOnInstance(() -> {
            TruncationRecord record = new TruncationRecord(new CommitLogPosition(truncatedAt, 1), truncatedAt);
            Nodes.local().update(info -> info.addTruncationRecord(table, record), true);
        });
    }

    /**
     * Runs in the instance: what the live sstables of the fixture table still hold for partition 25 (data or
     * tombstone), empty when nothing.
     */
    private static String partition25OnDisk()
    {
        ColumnFamilyStore cfs = Keyspace.open(FIXTURE_KEYSPACE).getColumnFamilyStore("t");
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(25));
        StringBuilder found = new StringBuilder();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        if (!partition.partitionKey().equals(key))
                            continue;
                        found.append(sstable.getFilename()).append(": deletion ")
                             .append(partition.partitionLevelDeletion());
                        while (partition.hasNext())
                            found.append(", ").append(partition.next().toString(cfs.metadata()));
                        found.append("; ");
                    }
                }
            }
        }
        return found.toString();
    }

    private static IInvokableInstance invokable(UpgradeableCluster cluster, int node)
    {
        // the upgradeable wrapper delegates to an invokable instance of the version it runs
        return (IInvokableInstance) cluster.get(node);
    }

    /** Every file of the data directories, relative to its data directory ({@code <keyspace>/<table dir>/<file>}). */
    private static List<String> dataFiles(IInstanceConfig config)
    {
        List<String> files = new ArrayList<>();
        for (String dir : (String[]) config.get("data_file_directories"))
            files.addAll(walk(dir));
        return files;
    }

    private static int highestGeneration(List<String> dataFiles, String keyspace)
    {
        int highest = -1;
        for (String file : dataFiles)
        {
            Matcher m = BB_COMPONENT.matcher(file);
            if (file.startsWith(keyspace + "/") && file.endsWith("-Data.db") && m.matches())
                highest = Math.max(highest, Integer.parseInt(m.group(1)));
        }
        return highest;
    }

    private static byte[] read(Path path)
    {
        try
        {
            return Files.readAllBytes(path);
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    /** Every regular file under the directory, relative to it and sorted; empty when the directory does not exist. */
    private static List<String> walk(String dir)
    {
        if (dir == null)
            return new ArrayList<>();
        Path root = Path.of(dir);
        if (!Files.isDirectory(root))
            return new ArrayList<>();
        try (Stream<Path> paths = Files.walk(root))
        {
            return paths.filter(Files::isRegularFile)
                        .map(p -> root.relativize(p).toString())
                        .sorted()
                        .collect(Collectors.toCollection(ArrayList::new));
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    /**
     * {@code local} holds what DSE wrote ({@code before}) but for its {@code truncated_at} map, which keeps DSE's
     * entries and may add others.
     */
    private static void assertOnlyTruncationRecordsAdded(byte[] before, Path local) throws IOException
    {
        ObjectMapper mapper = CC4NodesFileReader.createCC4ObjectMapper();
        ObjectNode dse = (ObjectNode) mapper.readTree(before);
        ObjectNode now = (ObjectNode) mapper.readTree(read(local));
        JsonNode dseRecords = dse.remove(TRUNCATED_AT);
        JsonNode records = now.remove(TRUNCATED_AT);
        assertThat(now).as("nodes/local but its truncation records").isEqualTo(dse);
        if (dseRecords != null)
            dseRecords.fields().forEachRemaining(entry -> assertThat(records.get(entry.getKey()))
                                                          .as("DSE's truncation record of " + entry.getKey())
                                                          .isEqualTo(entry.getValue()));
    }
}
