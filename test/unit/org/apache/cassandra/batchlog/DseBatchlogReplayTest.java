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

package org.apache.cassandra.batchlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.utils.TimeUUID.Generator.atUnixMillis;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The batches DSE 6 left in {@code system.batches} of a node before its upgrade are replayed by this software, with
 * and without the DSE 6 compatibility mode (the rows outlive the mode): DSE stores its own messaging version in the
 * {@code version} column (1024 on 6.8.1+, 1536 on 6.9.7+) and the mutations in the layout of its WRITES version DSE_68,
 * here the mutations of the DSE 6.8.65 and 6.9.26 hints fixtures. The batches this node receives are stored, in every
 * mode, as the batchlog replays them, also after a switch of the mode.
 */
@Category(SlowDseUpgradeTests.class)
public class DseBatchlogReplayTest extends CQLTester
{
    private static final String KS = DseFixtures.FIXTURE_KEYSPACE;
    /** The table of the 6.8.65 fixture (its id), the one of the 6.9.26 fixture, and the two the expected rows go to. */
    private static final String T68 = "t";
    private static final String T69 = "t69";
    private static final String EXPECTED68 = "expected68";
    private static final String EXPECTED69 = "expected69";
    private static final String COLUMNS = "(id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, " +
                                          "n bigint, s int static, tp frozen<tuple<int, text>>, u addr, v text, " +
                                          "PRIMARY KEY (id, ck))";
    /** The table of the batches of aReceivedBatchIsStoredAtTheStorageVersionAndReplayedInEveryMode. */
    private static final String RECEIVED_TABLE_ID = "5c1a0e20-0000-4000-8000-000000000001";
    /**
     * The mutation of such a batch as the batchlog stores it, {@code KKKKKKKK} its key: the same at 110 and 12, and at
     * 12 in a DSE mode with the LIVE complex deletion of {@code s2} in the form a 32-bit reader takes for LIVE
     * ({@code f01aac0eff}, {@code Integer.MAX_VALUE} less the minimum deletion time, where the others write the zero
     * delta {@code 00}). {@link #STORED_DSE} is also the serialization of DSE 5.1.51 for the same mutation, as checked
     * with its classes.
     */
    private static final String STORED =
        "015c1a0e2000004000800000000000000104KKKKKKKK10fffffadfb5522583e7ef535700f017d784" +
        "00030176027331027332024000000000010100000104010400000001ff7ffffffffffffc19000104" +
        "0104000000020c00000000020100f017d78400061a017801";
    private static final String STORED_DSE =
        "015c1a0e2000004000800000000000000104KKKKKKKK10fffffadfb5522583e7ef535700f017d784" +
        "00030176027331027332024000000000010100000104010400000001ff7ffffffffffffc19f01aac" +
        "0eff01040104000000020c00000000020100f017d78400061a017801";
    /** A messaging version of DSE's range that none of DSE 6 stores. */
    private static final int OTHER_DSE_VERSION = 7 << 8;

    private StorageCompatibilityMode modeBefore;

    @Before
    public void createFixtureTables() throws Throwable
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // the replay needs a ring: this node, owning every token
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        if (tokens.getSizeOfAllEndpoints() == 0)
        {
            tokens.updateNormalToken(Util.token("A"), FBUtilities.getBroadcastAddressAndPort());
            tokens.updateHostId(UUID.randomUUID(), FBUtilities.getBroadcastAddressAndPort());
        }
        // a fresh keyspace for every test: a truncation would make the replay skip the mutations of the older batches
        schemaChange("DROP KEYSPACE IF EXISTS " + KS);
        for (String statement : DseFixtures.fixtureSchema(DseVersion.DSE_6_8_65))
            schemaChange(statement);
        schemaChange("CREATE TABLE " + KS + '.' + T69 + ' ' + COLUMNS + " WITH ID = " +
                     DseFixtures.fixtureTableId(DseVersion.DSE_6_9_26));
        schemaChange("CREATE TABLE " + KS + '.' + EXPECTED68 + ' ' + COLUMNS);
        schemaChange("CREATE TABLE " + KS + '.' + EXPECTED69 + ' ' + COLUMNS);
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES)
                .truncateBlocking();
        // the batches of a test are an hour old: an earlier test's replay moved the start of the scan past them
        BatchlogManager.instance.resetLastReplayedUuid();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void replaysDseBatchesInNoneMode() throws Throwable
    {
        replaysDseBatches(StorageCompatibilityMode.NONE);
    }

    @Test
    public void replaysDseBatchesInDse6Mode() throws Throwable
    {
        replaysDseBatches(StorageCompatibilityMode.DSE_6_8);
    }

    /**
     * A batch DSE 6.8.65 stored (version 1024) and one DSE 6.9.26 stored (version 1536) are replayed: their mutations
     * are applied with the values DSE wrote, the batches are removed from the batchlog and counted as replayed.
     */
    private void replaysDseBatches(StorageCompatibilityMode mode) throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertEquals(DseCompat.DSE_681_VERSION, storedVersion(DseVersion.DSE_6_8_65));
        assertEquals(DseCompat.DSE_697_VERSION, storedVersion(DseVersion.DSE_6_9_26));

        long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
        long replaysBefore = StorageMetrics.batchlogReplays.getCount();
        long hintedReplaysBefore = StorageMetrics.hintedBatchlogReplays.getCount();
        storeBatch(batchId(0), storedVersion(DseVersion.DSE_6_8_65),
                   DseFixtures.fixtureHintMutations(DseVersion.DSE_6_8_65));
        storeBatch(batchId(1), storedVersion(DseVersion.DSE_6_9_26),
                   DseFixtures.fixtureHintMutations(DseVersion.DSE_6_9_26));

        BatchlogManager.instance.forceBatchlogReplay();

        assertEquals(Collections.emptySet(), storedBatchIds());
        assertEquals(2, BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
        // each replayed DSE batch is marked once, in the meter of the batches that wrote no hint (the replica is up)
        assertEquals(2, StorageMetrics.batchlogReplays.getCount() - replaysBefore);
        assertEquals(0, StorageMetrics.hintedBatchlogReplays.getCount() - hintedReplaysBefore);
        assertReplayed(DseVersion.DSE_6_8_65);
        assertReplayed(DseVersion.DSE_6_9_26);
    }

    /**
     * The batch DSE 6.9.26 stored in its batchlog (version 1536, a two-table batch) is replayed in the DSE 6 mode; a
     * batch this node stores there is at version 12, with mutations that decode to those DSE stored.
     */
    @Test
    public void theBatchDse69StoredIsReplayedAndTheDse6ModeStoresItAtVersion12() throws Throwable
    {
        schemaChange("DROP KEYSPACE IF EXISTS rl");
        schemaChange("CREATE KEYSPACE rl WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE rl.bt (k int PRIMARY KEY, v text) WITH ID = d37f3ed0-f659-11f1-9890-e15409b3256b");
        schemaChange("CREATE TABLE rl.kv (k int PRIMARY KEY, v text, src text) " +
                     "WITH ID = d1b9c110-f659-11f1-9890-e15409b3256b");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        String select = new String(Files.readAllBytes(DseFixtures.dse6926BatchesSelect()), StandardCharsets.UTF_8);
        Matcher version = Pattern.compile("\\|\\s+(\\d+)\\s+\\|").matcher(select);
        assertTrue(version.find());
        assertEquals(DseCompat.DSE_697_VERSION, Integer.parseInt(version.group(1)));
        List<ByteBuffer> dse = new ArrayList<>();
        Matcher blob = Pattern.compile("0x([0-9a-f]+)").matcher(select);
        while (blob.find())
            dse.add(ByteBufferUtil.hexToBytes(blob.group(1)));
        assertEquals(2, dse.size());

        storeBatch(batchId(0), DseCompat.DSE_697_VERSION, dse);
        BatchlogManager.instance.forceBatchlogReplay();
        assertEquals(Collections.emptySet(), storedBatchIds());
        assertRows(execute("SELECT k, v FROM rl.bt"), row(500, "dse-batch"));
        assertRows(execute("SELECT k, v, src FROM rl.kv"), row(501, "b", "dse-batch"));

        List<Mutation> decoded = new ArrayList<>();
        for (ByteBuffer mutation : dse)
            decoded.add(decode(mutation, MessagingService.VERSION_DSE_68));
        TimeUUID id = batchId(1);
        BatchlogManager.store(Batch.createLocal(id, id.unix(MILLISECONDS) * 1000, decoded));
        UntypedResultSet.Row stored = execute("SELECT version, mutations FROM system.batches WHERE id = ?", id).one();
        assertEquals(MessagingService.VERSION_40, stored.getInt("version"));
        List<ByteBuffer> mutations = stored.getList("mutations", BytesType.instance);
        assertEquals(decoded.size(), mutations.size());
        for (int n = 0; n < decoded.size(); n++)
            assertEquals(decoded.get(n).getPartitionUpdates().toString(),
                         decode(mutations.get(n), MessagingService.VERSION_40).getPartitionUpdates().toString());
    }

    private static Mutation decode(ByteBuffer mutation, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(mutation.duplicate(), true))
        {
            return Mutation.serializer.deserialize(in, version);
        }
    }

    /**
     * A DSE batch writing to a table this software does not have (DSE's {@code system_distributed.nodesync_status}) is
     * dropped with the warning the replay logs for a batch of a dropped table; the batch after it is replayed.
     */
    @Test
    public void dseBatchOfAnUnknownTableIsDropped() throws Throwable
    {
        TimeUUID unknownTable = batchId(0);
        storeBatch(unknownTable, storedVersion(DseVersion.DSE_6_8_65), nodesyncMutations());
        storeBatch(batchId(1), storedVersion(DseVersion.DSE_6_8_65),
                   DseFixtures.fixtureHintMutations(DseVersion.DSE_6_8_65));

        withLogAppender(BatchlogManager.class, appender -> {
            BatchlogManager.instance.forceBatchlogReplay();

            assertEquals(Collections.emptySet(), storedBatchIds());
            assertReplayed(DseVersion.DSE_6_8_65);
            String skipped = "Skipped batch replay of " + unknownTable + " due to Couldn't find table with id " +
                             DseFixtures.NODESYNC_STATUS_TABLE_ID + '.';
            int found = 0;
            for (ILoggingEvent event : appender.list)
                if (event.getLevel() == Level.WARN && event.getFormattedMessage().startsWith(skipped))
                    found++;
            assertEquals(appender.list.toString(), 1, found);
        });
    }

    /**
     * A batch this node receives is stored, under the storage messaging version of the mode, and replayed. Outside the
     * DSE 6 modes one that arrives at the current version (110) keeps its bytes, also where the storage version is 12
     * ({@code HCD_1}, {@code CASSANDRA_4}, {@code DSE_5_1}), as {@link #STORED}. In {@code HCD_1} and
     * {@code CASSANDRA_4} those are the bytes serialization at 12 gives: the layout of a mutation does not depend on
     * the version between 12 and 110 there, and those modes cap deletion times at 2038. In {@code DSE_5_1} they differ
     * from them only in the zero delta of the LIVE complex deletion, which DSE 5.1 reads as the LIVE form, so the kept
     * bytes are those DSE 5.1 accepts. A batch at another version (12, HCD 1.x's 101, DSE's 11 in the DSE modes) is
     * decoded and encoded again: in the DSE modes in the LIVE form DSE reads ({@link #STORED_DSE}). In a DSE 6 mode
     * one received at 12, the storage version, keeps its bytes (here from a sender in the same mode, so in that form),
     * and one received at any other version is encoded again in it.
     */
    @Test
    public void aReceivedBatchIsStoredAtTheStorageVersionAndReplayedInEveryMode() throws Throwable
    {
        TableMetadata metadata = createReceivedBatchTable();
        int n = 0;
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            boolean current = mode == StorageCompatibilityMode.NONE || mode == StorageCompatibilityMode.UPGRADING;
            int storage = current ? MessagingService.current_version : MessagingService.VERSION_40;
            assertEquals(mode.name(), storage, mode.storageMessagingVersion());
            int kept = mode.isDse6() ? storage : MessagingService.current_version;
            int k = mode.ordinal();
            Mutation mutation = receivedBatchMutation(metadata, k);
            List<Integer> versions = new ArrayList<>(List.of(MessagingService.current_version,
                                                             MessagingService.VERSION_40,
                                                             MessagingService.VERSION_DS_11));
            if (mode.isDse())
                versions.add(DseCompat.DSE_DIALECT);

            long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
            for (int version : versions)
            {
                TimeUUID id = batchId(n++);
                Batch received = received(Batch.createLocal(id, id.unix(MILLISECONDS) * 1000, List.of(mutation)),
                                          version);
                String what = mode + ", received at " + version;
                String expected = mode.isDse6() || (mode.isDse() && version != kept) ? STORED_DSE : STORED;
                assertEquals(what, version == kept, !received.isLocal());
                BatchlogManager.store(received);
                UntypedResultSet.Row row = execute("SELECT version, mutations FROM system.batches WHERE id = ?",
                                                   id).one();
                assertEquals(what, storage, row.getInt("version"));
                List<ByteBuffer> mutations = row.getList("mutations", BytesType.instance);
                assertEquals(what, 1, mutations.size());
                assertEquals(what, expected.replace("KKKKKKKK", String.format("%08x", k)),
                             ByteBufferUtil.bytesToHex(mutations.get(0)));
            }

            BatchlogManager.instance.resetLastReplayedUuid();
            BatchlogManager.instance.forceBatchlogReplay();
            assertEquals(mode.name(), Collections.emptySet(), storedBatchIds());
            assertEquals(mode.name(), versions.size(),
                         BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
            assertReceivedBatchReplayed(k);
        }
    }

    /**
     * The batches received and stored in {@code HCD_1}, {@code DSE_5_1}, {@code DSE_6_8} and {@code DSE_6_9} (at 12,
     * kept as received at 110 or encoded again for DSE) are replayed after the switch to {@code UPGRADING}, and to
     * {@code NONE}.
     */
    @Test
    public void receivedBatchesAreReplayedAfterTheSwitchOfTheMode() throws Throwable
    {
        TableMetadata metadata = createReceivedBatchTable();
        StorageCompatibilityMode[] stored = { StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.DSE_5_1,
                                              StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 };
        int n = 0;
        int k = 100;
        for (StorageCompatibilityMode after : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING,
                                                                             StorageCompatibilityMode.NONE })
        {
            List<Integer> keys = new ArrayList<>();
            for (StorageCompatibilityMode mode : stored)
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                TimeUUID id = batchId(n++);
                Mutation mutation = receivedBatchMutation(metadata, k);
                BatchlogManager.store(received(Batch.createLocal(id, id.unix(MILLISECONDS) * 1000, List.of(mutation)),
                                               MessagingService.current_version));
                assertEquals(mode.name(), MessagingService.VERSION_40,
                             execute("SELECT version FROM system.batches WHERE id = ?", id).one().getInt("version"));
                keys.add(k++);
            }

            DatabaseDescriptor.setStorageCompatibilityMode(after);
            long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
            BatchlogManager.instance.resetLastReplayedUuid();
            BatchlogManager.instance.forceBatchlogReplay();
            assertEquals(after.name(), Collections.emptySet(), storedBatchIds());
            assertEquals(after.name(), stored.length,
                         BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
            for (int key : keys)
                assertReceivedBatchReplayed(key);
        }
    }

    /**
     * In {@code DSE_5_1} a batch an earlier build stored at 12 with the zero delta of a LIVE complex deletion
     * ({@link #STORED}) is replayed as the one stored in the form DSE reads ({@link #STORED_DSE}): both decode to the
     * mutation of the batch, with the LIVE complex deletion of {@code s2}.
     */
    @Test
    public void aBatchStoredWithTheZeroDeltaIsReplayedInDse51() throws Throwable
    {
        TableMetadata metadata = createReceivedBatchTable();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        ColumnMetadata s2 = metadata.getColumn(ByteBufferUtil.bytes("s2"));
        int k = 200;
        for (String stored : List.of(STORED, STORED_DSE))
        {
            ByteBuffer bytes = ByteBufferUtil.hexToBytes(stored.replace("KKKKKKKK", String.format("%08x", k)));
            try (DataInputBuffer in = new DataInputBuffer(bytes, true))
            {
                PartitionUpdate decoded = Mutation.serializer.deserialize(in, MessagingService.VERSION_40)
                                                             .getPartitionUpdate(metadata);
                List<Unfiltered> expected = new ArrayList<>();
                receivedBatchMutation(metadata, k).getPartitionUpdate(metadata)
                                                  .unfilteredIterator().forEachRemaining(expected::add);
                List<Unfiltered> rows = new ArrayList<>();
                decoded.unfilteredIterator().forEachRemaining(rows::add);
                assertEquals(stored, expected, rows);
                Row row = decoded.getRow(Clustering.make(ByteBufferUtil.bytes(1)));
                assertTrue(stored, row.getComplexColumnData(s2).complexDeletion().isLive());
            }
            storeBatch(batchId(k), MessagingService.VERSION_40, List.of(bytes));
            k++;
        }
        long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
        BatchlogManager.instance.resetLastReplayedUuid();
        BatchlogManager.instance.forceBatchlogReplay();
        assertEquals(Collections.emptySet(), storedBatchIds());
        assertEquals(2, BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
        assertReceivedBatchReplayed(200);
        assertReceivedBatchReplayed(201);
    }

    private TableMetadata createReceivedBatchTable() throws Throwable
    {
        schemaChange("DROP KEYSPACE IF EXISTS rb");
        schemaChange("CREATE KEYSPACE rb WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE rb.t (k int, c int, s1 set<int>, s2 set<int>, v text, PRIMARY KEY (k, c)) " +
                     "WITH ID = " + RECEIVED_TABLE_ID);
        return Schema.instance.getTableMetadata("rb", "t");
    }

    /**
     * The mutation of a received batch for the key {@code k}: a row with a complex deletion of {@code s1} and none of
     * {@code s2} (LIVE), and a row whose cell expires in 2036 (a fixed time, for the literal bytes).
     */
    private static Mutation receivedBatchMutation(TableMetadata metadata, int k)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, k)
                                                               .timestamp(1000)
                                                               .nowInSec(1_700_000_000L);
        builder.row(1).noPrimaryKeyLivenessInfo()
               .add("s1", Collections.singleton(1))
               .appendAll("s2", Collections.singleton(2));
        builder.row(2).ttl(400_000_000).add("v", "x");
        return builder.buildAsMutation();
    }

    /**
     * The first row of the mutation of the key {@code k} was replayed; the second, whose cell expires in 2036, is
     * checked by the stored bytes only, so that the test does not depend on the day it runs.
     */
    private void assertReceivedBatchReplayed(int k) throws Throwable
    {
        assertRows(execute("SELECT s1, s2 FROM rb.t WHERE k = ? AND c = 1", k), row(set(1), set(2)));
    }

    /** {@code batch} serialized at {@code version} and deserialized as this node receives it. */
    private static Batch received(Batch batch, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Batch.serializer.serialize(batch, out, version);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                return Batch.serializer.deserialize(in, version);
            }
        }
    }

    /** The versions DSE 6 stored are supported in every mode; the rest of DSE's range is not. */
    @Test
    public void supportsTheVersionsDse6Stored()
    {
        for (int version : new int[]{ DseCompat.DSE_60_VERSION, DseCompat.DSE_603_VERSION, DseCompat.DSE_68_VERSION,
                                      DseCompat.DSE_681_VERSION, DseCompat.DSE_69_VERSION, DseCompat.DSE_697_VERSION })
            assertTrue(Integer.toString(version), BatchlogManager.isSupportedVersion(version));
        for (int version : new int[]{ DseCompat.DSE_60_VERSION + 1, OTHER_DSE_VERSION, Integer.MAX_VALUE })
            assertFalse(Integer.toString(version), BatchlogManager.isSupportedVersion(version));
    }

    /**
     * A batch at a version of DSE's range that none of DSE 6 stored is kept without being decoded, and a forced replay
     * and a decommission fail while it is there; the DSE 6.8.65 batch next to it is replayed, and a DSE 6 batch does
     * not make a decommission fail.
     */
    @Test
    public void keepsABatchOfAnotherDseVersion() throws Throwable
    {
        TimeUUID other = batchId(0);
        storeBatch(other, OTHER_DSE_VERSION, DseFixtures.fixtureHintMutations(DseVersion.DSE_6_8_65));
        storeBatch(batchId(1), storedVersion(DseVersion.DSE_6_8_65),
                   DseFixtures.fixtureHintMutations(DseVersion.DSE_6_8_65));

        try
        {
            BatchlogManager.instance.forceBatchlogReplay();
            fail("Expected the forced replay to fail while the batch is kept");
        }
        catch (ExecutionException e)
        {
            assertKeptBatchFailure(e.getCause(), other);
        }
        assertEquals(Collections.singleton(other), storedBatchIds());
        assertReplayed(DseVersion.DSE_6_8_65);
        try
        {
            BatchlogManager.instance.checkNoKeptBatches();
            fail("Expected the decommission check to fail while the batch is kept");
        }
        catch (IllegalStateException e)
        {
            assertKeptBatchFailure(e, other);
        }

        execute("DELETE FROM system.batches WHERE id = ?", other);
        TimeUUID dse68 = batchId(2);
        storeBatch(dse68, storedVersion(DseVersion.DSE_6_8_65),
                   DseFixtures.fixtureHintMutations(DseVersion.DSE_6_8_65));
        BatchlogManager.instance.checkNoKeptBatches();
        assertEquals(Collections.singleton(dse68), storedBatchIds());
    }

    private static void assertKeptBatchFailure(Throwable failure, TimeUUID id)
    {
        assertTrue(failure.toString(), failure instanceof IllegalStateException);
        assertTrue(failure.getMessage(), failure.getMessage().startsWith("1 batch of system.batches"));
        assertTrue(failure.getMessage(), failure.getMessage().contains(id.toString()));
    }

    /**
     * DSE 6.0 and 6.0.3 store 256 and 512 and write their mutations at OSS_30, the layout of DSE_68 without the maximum
     * timestamp after the table id: the 6.8.65 mutations without it stand for theirs, and are replayed.
     */
    @Test
    public void replaysDse60TaggedBatches() throws Throwable
    {
        List<ByteBuffer> oss30 = new ArrayList<>();
        for (ByteBuffer dse68 : DseFixtures.fixtureHintMutations(DseVersion.DSE_6_8_65))
            oss30.add(withoutMaxTimestamp(dse68));
        long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
        storeBatch(batchId(0), DseCompat.DSE_60_VERSION, oss30);
        storeBatch(batchId(1), DseCompat.DSE_603_VERSION, oss30);

        BatchlogManager.instance.forceBatchlogReplay();

        assertEquals(Collections.emptySet(), storedBatchIds());
        assertEquals(2, BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
        assertReplayed(DseVersion.DSE_6_8_65);
    }

    @Test
    public void replaysDse5151BatchesInDse51Mode() throws Throwable
    {
        replaysDse5151Batches(StorageCompatibilityMode.DSE_5_1);
    }

    @Test
    public void replaysDse5151BatchesAfterTheFlagDrop() throws Throwable
    {
        replaysDse5151Batches(StorageCompatibilityMode.NONE);
    }

    @Test
    public void replaysDse5151BatchesInDse6Mode() throws Throwable
    {
        replaysDse5151Batches(StorageCompatibilityMode.DSE_6_8);
    }

    /** The versions DSE 5.1 stored, 10 and 11, are supported in every mode; 9 and an unknown version are not. */
    @Test
    public void supportsTheVersionsDse51Stored()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                            StorageCompatibilityMode.DSE_5_1,
                                                                            StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertTrue(mode.toString(), BatchlogManager.isSupportedVersion(MessagingService.VERSION_30));
            assertTrue(mode.toString(), BatchlogManager.isSupportedVersion(MessagingService.VERSION_3014));
            assertFalse(mode.toString(), BatchlogManager.isSupportedVersion(MessagingService.VERSION_30 - 1));
            assertFalse(mode.toString(), BatchlogManager.isSupportedVersion(MessagingService.maximum_version + 1));
            assertFalse(mode.toString(), BatchlogManager.isSupportedVersion(OTHER_DSE_VERSION));
        }
    }

    /**
     * The two batches DSE 5.1.51 left in {@code system.batches} of a node of its test cluster
     * ({@link Dse51Fixtures#batchesSSTableDirectory()}), stored at version 11 with the mutations of
     * {@code test_ks.bt} in the 3.0 layout, are replayed in {@code DSE_5_1}, where their mutations decode at 4.0, and
     * after the flag drop, where they decode at 11 with the layout of 4.0. They are stored again under ids of this
     * test, so that their age does not depend on the day the test runs (the replay skips a batch older than the
     * gc_grace_seconds of its tables).
     */
    private void replaysDse5151Batches(StorageCompatibilityMode mode) throws Throwable
    {
        schemaChange("DROP KEYSPACE IF EXISTS test_ks");
        schemaChange("CREATE KEYSPACE test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE test_ks.bt (id int PRIMARY KEY, v text) WITH ID = " + Dse51Fixtures.BATCH_TABLE_ID);
        ColumnFamilyStore batches = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                                            .getColumnFamilyStore(SystemKeyspace.BATCHES);
        List<Pair<List<ByteBuffer>, Integer>> stored = new ArrayList<>();
        batches.disableAutoCompaction();
        try
        {
            Dse51Fixtures dse51 = DseFixtures.dse51();
            importSSTable(batches, dse51.sstableComponents(dse51.batchesSSTableDirectory()));
            for (UntypedResultSet.Row row : execute("SELECT mutations, version FROM system.batches"))
                stored.add(Pair.create(row.getList("mutations", BytesType.instance), row.getInt("version")));
            batches.truncateBlocking();
        }
        finally
        {
            batches.enableAutoCompaction();
        }
        assertEquals(2, stored.size());
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        long replayedBefore = BatchlogManager.instance.getTotalBatchesReplayed();
        for (int n = 0; n < stored.size(); n++)
        {
            assertEquals(Dse51Fixtures.MESSAGING_VERSION, (int) stored.get(n).right);
            storeBatch(batchId(n), stored.get(n).right, stored.get(n).left);
        }

        BatchlogManager.instance.forceBatchlogReplay();

        assertEquals(Collections.emptySet(), storedBatchIds());
        assertEquals(2, BatchlogManager.instance.getTotalBatchesReplayed() - replayedBefore);
        // the batch of the capture: INSERT INTO test_ks.bt (id, v) VALUES (1, 'b1'); ... (2, 'b2'), stored twice
        assertRowsIgnoringOrder(execute("SELECT id, v FROM test_ks.bt"), row(1, "b1"), row(2, "b2"));
    }

    /** Imports the sstable of {@code components}, a copy, into {@code table}. */
    private static void importSSTable(ColumnFamilyStore table, List<Path> components) throws IOException
    {
        Path root = Files.createTempDirectory("dse-5.1.51-" + table.name);
        try
        {
            Path directory = root.resolve(table.keyspace.getName())
                                 .resolve(table.name + '-' + table.metadata.id.toHexString());
            Files.createDirectories(directory);
            for (Path component : components)
                Files.copy(component, directory.resolve(component.getFileName()));
            List<String> failed = table.importNewSSTables(Collections.singleton(directory.toString()), false, false,
                                                          false, false, false, false, false);
            assertEquals(Collections.emptyList(), failed);
        }
        finally
        {
            FileUtils.deleteRecursive(new File(root));
        }
    }

    /**
     * The messaging version a DSE node of {@code version} stores in {@code system.batches}: its relative version
     * shifted by 8.
     */
    private static int storedVersion(DseVersion version)
    {
        return version.relativeMessagingVersion << 8;
    }

    /**
     * The id of the {@code n}-th batch of a test, old enough for the replay to take it (older than the batchlog
     * timeout) and young enough not to be expired by the gc grace seconds of the fixture table; the ids sort in
     * {@code n} order.
     */
    private static TimeUUID batchId(int n)
    {
        long millis = FBUtilities.now().toEpochMilli() - BatchlogManager.getBatchlogTimeout()
                      - TimeUnit.HOURS.toMillis(1);
        return atUnixMillis(millis + n, 0);
    }

    /**
     * Writes a batch into {@code system.batches} as the node of {@code version} wrote it: the version next to the
     * mutations.
     */
    private void storeBatch(TimeUUID id, int version, List<ByteBuffer> mutations) throws Throwable
    {
        execute("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?) USING TIMESTAMP ?",
                id, mutations, version, id.unix(MILLISECONDS) * 1000);
    }

    private Set<TimeUUID> storedBatchIds() throws Throwable
    {
        Set<TimeUUID> ids = new HashSet<>();
        execute("SELECT id FROM system.batches").forEach(row -> ids.add(row.getTimeUUID("id")));
        return ids;
    }

    /** The mutations of the DSE 6.8.65 hints fixture that write to DSE's {@code system_distributed.nodesync_status}. */
    private static List<ByteBuffer> nodesyncMutations() throws IOException
    {
        List<ByteBuffer> nodesync = new ArrayList<>();
        for (byte[] hint : DseFixtures.hintsRecords(DseVersion.DSE_6_8_65))
            if (DseFixtures.hintTableId(hint).equals(DseFixtures.NODESYNC_STATUS_TABLE_ID))
                nodesync.add(DseFixtures.hintMutation(hint));
        assertFalse("nodesync hints in the 6.8.65 fixture", nodesync.isEmpty());
        return nodesync;
    }

    /**
     * A mutation of the fixture in DSE's DSE_68 layout, without the maximum timestamp after its table id: the OSS_30
     * layout.
     */
    private static ByteBuffer withoutMaxTimestamp(ByteBuffer dse68)
    {
        byte[] bytes = new byte[dse68.remaining()];
        dse68.duplicate().get(bytes);
        assertEquals("partition updates of a fixture mutation", 1, bytes[0]);
        // one partition update (1 byte) and its table id (16 bytes), then the maximum timestamp (8 bytes) only DSE_68
        // writes
        byte[] oss30 = new byte[bytes.length - 8];
        System.arraycopy(bytes, 0, oss30, 0, 1 + 16);
        System.arraycopy(bytes, 1 + 16 + 8, oss30, 1 + 16, bytes.length - (1 + 16 + 8));
        return ByteBuffer.wrap(oss30);
    }

    /**
     * The table of the fixture of {@code version} holds what its mutations write: the rows of the same mutations,
     * decoded here and applied to a table of the same columns without the batchlog.
     */
    private void assertReplayed(DseVersion version) throws Throwable
    {
        String table = version == DseVersion.DSE_6_8_65 ? T68 : T69;
        String expected = version == DseVersion.DSE_6_8_65 ? EXPECTED68 : EXPECTED69;
        UUID expectedId = Schema.instance.getTableMetadata(KS, expected).id.asUUID();
        for (ByteBuffer dse : DseFixtures.fixtureHintMutations(version))
            retarget(dse, expectedId).apply();

        Object[][] rows = getRows(execute("SELECT * FROM " + KS + '.' + expected));
        assertTrue("rows of the fixture of " + version, rows.length > 0);
        assertRows(execute("SELECT * FROM " + KS + '.' + table), rows);

        // what the fixture data set wrote (test/data/dse-compat/README.md): the 200 inserts and the three deletions
        assertRows(execute("SELECT count(*) FROM " + KS + '.' + table),
                   row((long) DseFixtures.COLLECTION_TABLE_COUNT_STAR));
        assertRows(execute("SELECT l, m, n, s, tp, v FROM " + KS + '.' + table + " WHERE id = 25 AND ck = 'ck2'"),
                   row(list(25, 26, 27), map("m", 25), 5000L, 250, tuple(25, "tuple25"), "val50"));
        assertRows(execute("SELECT fu.street, u.street FROM " + KS + '.' + table + " WHERE id = 25 AND ck = 'ck2'"),
                   row("Street25", "Avenue25"));
        assertRows(execute("SELECT v FROM " + KS + '.' + table + " WHERE id = 2 AND ck = 'ck1'"), row((String) null));
        assertEmpty(execute("SELECT * FROM " + KS + '.' + table + " WHERE id = 1"));
        assertRows(execute("SELECT ck, s FROM " + KS + '.' + table + " WHERE id = 3"), row(null, 30));
    }

    /** A mutation of the fixture, decoded with DSE's layout, as a mutation of the table {@code tableId}. */
    private static Mutation retarget(ByteBuffer dse, UUID tableId) throws IOException
    {
        Mutation decoded;
        try (DataInputBuffer in = new DataInputBuffer(dse.duplicate(), true))
        {
            decoded = Mutation.serializer.deserialize(in, MessagingService.VERSION_DSE_68);
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(decoded, out, MessagingService.current_version);
            byte[] bytes = out.toByteArray();
            assertEquals("partition updates of a fixture mutation", 1, bytes[0]);
            ByteBuffer.wrap(bytes, 1, 16).putLong(tableId.getMostSignificantBits())
                                         .putLong(tableId.getLeastSignificantBits());
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                return Mutation.serializer.deserialize(in, MessagingService.current_version);
            }
        }
    }
}
