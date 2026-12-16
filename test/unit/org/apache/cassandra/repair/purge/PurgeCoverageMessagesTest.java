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

package org.apache.cassandra.repair.purge;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import com.google.common.collect.ImmutableSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.messages.PurgeCoverageRecord;
import org.apache.cassandra.repair.messages.PurgeCoverageRequest;
import org.apache.cassandra.repair.messages.PurgeCoverageResponse;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.TimeUUID;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.fromThisNode;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.range;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.t;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * The messages with which a repair's coordinator asks the participants what their validations of a job showed, and
 * records a covering repair with them, and the participant's side of both: delivered through the verbs' handlers, with
 * the replies this node sends captured.
 */
@RunWith(BMUnitRunner.class)
public class PurgeCoverageMessagesTest extends CQLTester
{
    private static final Collection<Range<Token>> RANGES = Collections.singletonList(range(0, 100));
    private static final Token IN_RANGE = t(50);
    private static final Token OUT_OF_RANGE = t(200);
    private static final Set<UUID> PARTICIPANTS = ImmutableSet.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
    private static final long DATA_FIXED_AT_SEC = 2000;
    private static final long REPAIRED_BEFORE_SEC = 1000;

    @Rule
    public final ExternalResource flag = flagOn();

    private final List<TimeUUID> parentSessions = new ArrayList<>();
    // what any thread sends while a test runs
    private final List<Message<?>> sent = new CopyOnWriteArrayList<>();
    // the table the Byteman rule of a test drops as the repair session is next looked up
    private static volatile String tableToDropOnSessionLookup;
    // the parent session the Byteman rule of a test removes once it has next been looked up
    private static volatile TimeUUID sessionToRemoveOnLookup;

    @Before
    public void captureOutgoingMessages()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            sent.add(message);
            return false;
        });
    }

    @After
    public void removeParentSessionsAndRestore()
    {
        tableToDropOnSessionLookup = null;
        sessionToRemoveOnLookup = null;
        parentSessions.forEach(ActiveRepairService.instance()::removeParentRepairSession);
        MessagingService.instance().outboundSink.clear();
    }

    public static boolean dropsTableOnSessionLookup()
    {
        return tableToDropOnSessionLookup != null;
    }

    public static void dropTableOnSessionLookup()
    {
        String table = tableToDropOnSessionLookup;
        tableToDropOnSessionLookup = null;
        schemaChange("DROP TABLE " + table);
    }

    public static boolean removesSessionOnLookup()
    {
        return sessionToRemoveOnLookup != null;
    }

    public static void removeSessionOnLookup()
    {
        TimeUUID parentId = sessionToRemoveOnLookup;
        sessionToRemoveOnLookup = null;
        ActiveRepairService.instance().removeParentRepairSession(parentId);
    }

    private ColumnFamilyStore createTable(boolean onlyPurgeRepairCovered)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(onlyPurgeRepairCovered));
        return getCurrentColumnFamilyStore();
    }

    private ColumnFamilyStore createTableInOwnKeyspace()
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(true));
        return getCurrentColumnFamilyStore(keyspace);
    }

    /**
     * As {@link RepairCoveredPurgeTestUtil#registerFullRepair}, the session removed after the test.
     */
    private TimeUUID registerFullRepair(ColumnFamilyStore cfs)
    {
        TimeUUID parentId = RepairCoveredPurgeTestUtil.registerFullRepair(cfs, RANGES);
        parentSessions.add(parentId);
        return parentId;
    }

    private static RepairJobDesc desc(TimeUUID parentId, ColumnFamilyStore cfs)
    {
        return new RepairJobDesc(parentId, nextTimeUUID(), cfs.getKeyspaceName(), cfs.getTableName(), RANGES);
    }

    /**
     * A job of the session that this node validated with the repair purge rule applied, its data fixed at
     * {@link #DATA_FIXED_AT_SEC}.
     */
    private static RepairJobDesc validatedJob(TimeUUID parentId, ColumnFamilyStore cfs)
    {
        RepairJobDesc desc = desc(parentId, cfs);
        ActiveRepairService.instance().recordPurgeCoverage(desc, DATA_FIXED_AT_SEC);
        return desc;
    }

    /**
     * Serializes the message as the verb does, checks the size it tells and that the whole of it is read back, and
     * returns what is read.
     */
    private static <T> T roundTrip(Verb verb, T message, int version, long expectedSize) throws IOException
    {
        IVersionedAsymmetricSerializer<T, T> serializer = verb.serializer();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(message, out, version);
            assertEquals(expectedSize, out.getLength());
            assertEquals(expectedSize, serializer.serializedSize(message, version));
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                T received = serializer.deserialize(in, version);
                assertEquals(0, in.available());
                assertEquals(message, received);
                assertEquals(message.hashCode(), received.hashCode());
                return received;
            }
        }
    }

    /**
     * Delivers the payload, as received over the wire, to the verb's handler on this node.
     *
     * @return the one reply sent to it
     */
    private <T> Message<?> deliver(Verb verb, T payload) throws IOException
    {
        T received = roundTrip(verb, payload, MessagingService.current_version,
                               verb.serializer().serializedSize(payload, MessagingService.current_version));
        Message<T> message = fromThisNode(verb, received);
        sent.clear();
        verb.<T>handler().doVerb(message);

        List<Message<?>> replies = new ArrayList<>();
        for (Message<?> m : sent)
            if (m.id() == message.id())
                replies.add(m);
        assertEquals(1, replies.size());
        assertSame(verb.responseVerb, replies.get(0).verb());
        return replies.get(0);
    }

    private PurgeCoverageResponse ask(RepairJobDesc desc) throws IOException
    {
        return (PurgeCoverageResponse) deliver(Verb.PURGE_COVERAGE_REQ, new PurgeCoverageRequest(desc)).payload;
    }

    private void record(RepairJobDesc desc, long repairedBeforeSec) throws IOException
    {
        Message<?> ack = deliver(Verb.PURGE_COVERAGE_RECORD_REQ, new PurgeCoverageRecord(desc, repairedBeforeSec, PARTICIPANTS));
        assertSame(NoPayload.noPayload, ack.payload);
    }

    @Test
    public void requestRoundTrip() throws IOException
    {
        RepairJobDesc desc = new RepairJobDesc(nextTimeUUID(), nextTimeUUID(), "ks", "tbl", RANGES);
        for (MessagingService.Version version : MessagingService.Version.supportedVersions())
            roundTrip(Verb.PURGE_COVERAGE_REQ, new PurgeCoverageRequest(desc), version.value,
                      RepairJobDesc.serializer.serializedSize(desc, version.value));
    }

    @Test
    public void responseRoundTrip() throws IOException
    {
        long size = TypeSizes.BOOL_SIZE + TypeSizes.LONG_SIZE;
        for (MessagingService.Version version : MessagingService.Version.supportedVersions())
        {
            PurgeCoverageResponse applied = roundTrip(Verb.PURGE_COVERAGE_RSP, new PurgeCoverageResponse(true, 123), version.value, size);
            assertTrue(applied.ruleApplied);
            assertEquals(123, applied.dataFixedAtSec);
            assertFalse(roundTrip(Verb.PURGE_COVERAGE_RSP, PurgeCoverageResponse.NOT_APPLIED, version.value, size).ruleApplied);
        }
    }

    @Test
    public void recordRoundTrip() throws IOException
    {
        RepairJobDesc desc = new RepairJobDesc(nextTimeUUID(), nextTimeUUID(), "ks", "tbl",
                                               Arrays.asList(range(0, 100), range(200, 300)));
        PurgeCoverageRecord record = new PurgeCoverageRecord(desc, 1000, PARTICIPANTS);
        for (MessagingService.Version version : MessagingService.Version.supportedVersions())
        {
            long size = RepairJobDesc.serializer.serializedSize(desc, version.value)
                        + TypeSizes.LONG_SIZE + TypeSizes.INT_SIZE + PARTICIPANTS.size() * 16L;
            PurgeCoverageRecord received = roundTrip(Verb.PURGE_COVERAGE_RECORD_REQ, record, version.value, size);
            assertEquals(1000, received.repairedBeforeSec);
            assertEquals(PARTICIPANTS, received.participants);
        }
    }

    /**
     * The participant count is read off the wire, so a corrupt one must not have the receiver allocate for that many.
     */
    @Test
    public void recordWithCorruptParticipantCountFailsToDeserialize() throws IOException
    {
        RepairJobDesc desc = new RepairJobDesc(nextTimeUUID(), nextTimeUUID(), "ks", "tbl", RANGES);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RepairJobDesc.serializer.serialize(desc, out, MessagingService.current_version);
            out.writeLong(1000);
            out.writeInt(Integer.MAX_VALUE);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                assertThatThrownBy(() -> PurgeCoverageRecord.serializer.deserialize(in, MessagingService.current_version))
                .isInstanceOf(EOFException.class);
            }
        }
    }

    @Test
    public void askAnswersRecordedPurgeCoverage() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc desc = desc(registerFullRepair(cfs), cfs);
        ActiveRepairService.instance().recordPurgeCoverage(desc, 123);

        PurgeCoverageResponse response = ask(desc);

        assertTrue(response.ruleApplied);
        assertEquals(123, response.dataFixedAtSec);
    }

    @Test
    public void askUnknownJobAnswersNotApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = registerFullRepair(cfs);
        ActiveRepairService.instance().recordPurgeCoverage(desc(parentId, cfs), 123);

        // another job of the same session; one of a session this node does not know, as after a restart; one without
        assertFalse(ask(desc(parentId, cfs)).ruleApplied);
        assertFalse(ask(desc(nextTimeUUID(), cfs)).ruleApplied);
        assertFalse(ask(desc(null, cfs)).ruleApplied);
    }

    @Test
    public void askAnswersNotAppliedWhenFlagOff() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc desc = desc(registerFullRepair(cfs), cfs);
        ActiveRepairService.instance().recordPurgeCoverage(desc, 123);

        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        assertFalse(ask(desc).ruleApplied);
    }

    /**
     * The flag is read by each statement and each ask, so a switch over JMX applies to the next ones, both ways.
     */
    @Test
    public void flagSwitchedOverJmxAppliesAtOnce() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc desc = validatedJob(registerFullRepair(cfs), cfs);

        StorageService.instance.setRepairCoveredTombstonePurgeEnabled(false);
        assertFalse(StorageService.instance.getRepairCoveredTombstonePurgeEnabled());
        assertFalse(ask(desc).ruleApplied);
        assertThatThrownBy(() -> alterTableMayThrow("ALTER TABLE %s WITH " + compaction(false)))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("repair_covered_tombstone_purge_enabled")
            .hasMessageContaining("RepairCoveredTombstonePurgeEnabled");
        assertTrue(cfs.onlyPurgeRepairCoveredTombstones());

        StorageService.instance.setRepairCoveredTombstonePurgeEnabled(true);
        assertTrue(StorageService.instance.getRepairCoveredTombstonePurgeEnabled());
        PurgeCoverageResponse response = ask(desc);
        assertTrue(response.ruleApplied);
        assertEquals(DATA_FIXED_AT_SEC, response.dataFixedAtSec);
        alterTable("ALTER TABLE %s WITH " + compaction(false));
        assertFalse(cfs.onlyPurgeRepairCoveredTombstones());
    }

    /**
     * A node with the flag off records no job, not even one it confirmed before the flag was switched off over JMX: the
     * record is acknowledged as one not applied.
     */
    @Test
    public void recordAckedNotAppliedOnceFlagSwitchedOff() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc desc = validatedJob(registerFullRepair(cfs), cfs);
        assertTrue(ask(desc).ruleApplied);

        StorageService.instance.setRepairCoveredTombstonePurgeEnabled(false);
        record(desc, REPAIRED_BEFORE_SEC);

        assertEquals(RepairPurgeHistory.EMPTY, cfs.getRepairPurgeHistory());
        assertEquals(RepairPurgeHistory.EMPTY, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void askForDroppedTableOrKeyspaceAnswersNotApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc ofDroppedTable = validatedJob(registerFullRepair(cfs), cfs);
        dropTable("DROP TABLE %s");
        assertFalse("dropped table", ask(ofDroppedTable).ruleApplied);

        ColumnFamilyStore inOwnKeyspace = createTableInOwnKeyspace();
        RepairJobDesc ofDroppedKeyspace = validatedJob(registerFullRepair(inOwnKeyspace), inOwnKeyspace);
        schemaChange("DROP KEYSPACE " + inOwnKeyspace.getKeyspaceName());
        assertFalse("dropped keyspace", ask(ofDroppedKeyspace).ruleApplied);
    }

    @Test
    public void recordAdvancesHistory() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);

        record(validatedJob(registerFullRepair(cfs), cfs), REPAIRED_BEFORE_SEC);

        assertEquals(REPAIRED_BEFORE_SEC, cfs.getRepairPurgeHistory().repairedBefore(IN_RANGE));
        assertEquals(RepairPurgeHistory.NEVER, cfs.getRepairPurgeHistory().repairedBefore(OUT_OF_RANGE));
        assertEquals(cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void recordUpToOwnDataFixedTimeIsApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc desc = validatedJob(registerFullRepair(cfs), cfs);

        record(desc, DATA_FIXED_AT_SEC - 1);
        assertEquals(DATA_FIXED_AT_SEC - 1, cfs.getRepairPurgeHistory().repairedBefore(IN_RANGE));

        record(desc, DATA_FIXED_AT_SEC);
        assertEquals(DATA_FIXED_AT_SEC, cfs.getRepairPurgeHistory().repairedBefore(IN_RANGE));
    }

    /**
     * The coordinator records at most the earliest time its participants told; a later time would cover deletions this
     * node's validation did not see.
     */
    @Test
    public void olderRecordArrivingLaterDoesNotLowerHistory() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc older = validatedJob(registerFullRepair(cfs), cfs);
        RepairJobDesc newer = validatedJob(registerFullRepair(cfs), cfs);

        record(newer, REPAIRED_BEFORE_SEC + 1);
        record(older, REPAIRED_BEFORE_SEC);

        assertEquals(REPAIRED_BEFORE_SEC + 1, cfs.getRepairPurgeHistory().repairedBefore(IN_RANGE));
        assertEquals(cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void recordLaterThanOwnDataFixedTimeIsAckedNotApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);

        record(validatedJob(registerFullRepair(cfs), cfs), DATA_FIXED_AT_SEC + 1);

        assertEquals(RepairPurgeHistory.EMPTY, cfs.getRepairPurgeHistory());
    }

    @Test
    public void recordOfJobNotValidatedHereIsAckedNotApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);

        record(desc(registerFullRepair(cfs), cfs), REPAIRED_BEFORE_SEC);

        assertEquals(RepairPurgeHistory.EMPTY, cfs.getRepairPurgeHistory());
    }

    @Test
    public void recordIgnoredWhenOptionOff() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(false);

        record(validatedJob(registerFullRepair(cfs), cfs), REPAIRED_BEFORE_SEC);

        assertEquals(RepairPurgeHistory.EMPTY, cfs.getRepairPurgeHistory());
        assertEquals(RepairPurgeHistory.EMPTY, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void recordForDroppedTableOrKeyspaceIsAcked() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc ofDroppedTable = validatedJob(registerFullRepair(cfs), cfs);
        dropTable("DROP TABLE %s");
        record(ofDroppedTable, REPAIRED_BEFORE_SEC);
        assertEquals("dropped table", RepairPurgeHistory.EMPTY, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));

        ColumnFamilyStore inOwnKeyspace = createTableInOwnKeyspace();
        RepairJobDesc ofDroppedKeyspace = validatedJob(registerFullRepair(inOwnKeyspace), inOwnKeyspace);
        schemaChange("DROP KEYSPACE " + inOwnKeyspace.getKeyspaceName());
        record(ofDroppedKeyspace, REPAIRED_BEFORE_SEC);
        assertEquals("dropped keyspace", RepairPurgeHistory.EMPTY, SystemKeyspace.loadRepairPurgeHistory(inOwnKeyspace.metadata.id));
    }

    /**
     * Removing a session takes with it what this node's validations of its jobs showed: a record of such a job, as one
     * of a session this node never knew or of a job without one, finds no registered session.
     */
    @Test
    public void recordWithoutParentSessionIsAckedNotApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID removed = registerFullRepair(cfs);
        RepairJobDesc ofRemoved = validatedJob(removed, cfs);
        ActiveRepairService.instance().removeParentRepairSession(removed);

        // of a session removed since, of one this node never knew, and without one
        record(ofRemoved, REPAIRED_BEFORE_SEC);
        record(desc(nextTimeUUID(), cfs), REPAIRED_BEFORE_SEC);
        record(desc(null, cfs), REPAIRED_BEFORE_SEC);

        assertEquals(RepairPurgeHistory.EMPTY, cfs.getRepairPurgeHistory());
    }

    /**
     * The handler looks the session up once, and checks the record against the session it found: one removed after
     * that still has the record applied, as it keeps what this node's validation of the job showed and its stores.
     */
    @Test
    @BMRule(name = "remove the repair session just after the record handler looks it up",
            targetClass = "org.apache.cassandra.service.ActiveRepairService",
            targetMethod = "registeredParentSession",
            targetLocation = "AT EXIT",
            condition = "org.apache.cassandra.repair.purge.PurgeCoverageMessagesTest.removesSessionOnLookup()",
            action = "org.apache.cassandra.repair.purge.PurgeCoverageMessagesTest.removeSessionOnLookup()")
    public void recordForSessionRemovedAfterItsLookupIsApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = registerFullRepair(cfs);
        RepairJobDesc desc = validatedJob(parentId, cfs);
        sessionToRemoveOnLookup = parentId;

        record(desc, REPAIRED_BEFORE_SEC);

        assertNull("the session was not removed", sessionToRemoveOnLookup);
        assertNull(ActiveRepairService.instance().registeredParentSession(desc));
        assertEquals(REPAIRED_BEFORE_SEC, cfs.getRepairPurgeHistory().repairedBefore(IN_RANGE));
        assertEquals(cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    /**
     * A record that arrives late, for a table dropped and created again since the repair started, is not for the table
     * there now: the session holds the dropped table's store.
     */
    @Test
    public void recordForTableCreatedAgainIsAckedNotApplied() throws Throwable
    {
        ColumnFamilyStore dropped = createTable(true);
        TimeUUID parentId = registerFullRepair(dropped);
        dropTable("DROP TABLE %s");
        createTable(KEYSPACE, "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(true), dropped.getTableName());
        ColumnFamilyStore created = getCurrentColumnFamilyStore();
        assertNotEquals(dropped.metadata.id, created.metadata.id);
        assertNotNull(ActiveRepairService.instance().getParentRepairSession(parentId));

        record(validatedJob(parentId, created), REPAIRED_BEFORE_SEC);

        assertEquals(RepairPurgeHistory.EMPTY, created.getRepairPurgeHistory());
    }

    @Test
    public void recordForTableCreatedAgainUnderSameIdIsAckedNotApplied() throws Throwable
    {
        ColumnFamilyStore dropped = createTable(true);
        TimeUUID parentId = registerFullRepair(dropped);
        dropTable("DROP TABLE %s");
        createTable(KEYSPACE, "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + dropped.metadata.id + " AND " + compaction(true),
                    dropped.getTableName());
        ColumnFamilyStore created = getCurrentColumnFamilyStore();
        assertEquals(dropped.metadata.id, created.metadata.id);
        assertNotSame(dropped, created);
        assertFalse(dropped.isValid());
        assertNotNull(ActiveRepairService.instance().getParentRepairSession(parentId));

        record(validatedJob(parentId, created), REPAIRED_BEFORE_SEC);

        assertEquals(RepairPurgeHistory.EMPTY, created.getRepairPurgeHistory());
    }

    /**
     * A table dropped while the record is handled leaves the store already found invalidated, and still held by the
     * session.
     */
    @Test
    @BMRule(name = "drop the table as the record handler looks up the repair session",
            targetClass = "org.apache.cassandra.service.ActiveRepairService",
            targetMethod = "registeredParentSession",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.repair.purge.PurgeCoverageMessagesTest.dropsTableOnSessionLookup()",
            action = "org.apache.cassandra.repair.purge.PurgeCoverageMessagesTest.dropTableOnSessionLookup()")
    public void recordForTableDroppedWhileHandledIsAckedNotApplied() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        RepairJobDesc desc = validatedJob(registerFullRepair(cfs), cfs);
        tableToDropOnSessionLookup = cfs.getKeyspaceName() + '.' + cfs.getTableName();

        record(desc, REPAIRED_BEFORE_SEC);

        assertNull("the table was not dropped", tableToDropOnSessionLookup);
        assertFalse(cfs.isValid());
        assertEquals(RepairPurgeHistory.EMPTY, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void verbIdsAreUnique()
    {
        // the ids go on the wire, so they are fixed; the record is acknowledged as the other repair messages are
        assertVerb(Verb.PURGE_COVERAGE_RSP, 116, null);
        assertVerb(Verb.PURGE_COVERAGE_REQ, 117, Verb.PURGE_COVERAGE_RSP);
        assertVerb(Verb.PURGE_COVERAGE_RECORD_REQ, 118, Verb.REPAIR_RSP);
    }

    private static void assertVerb(Verb verb, int id, Verb responseVerb)
    {
        assertEquals(id, verb.id);
        assertSame(verb, Verb.fromId(id));
        for (Verb other : Verb.getValues())
            if (other != verb)
                assertNotEquals(other + " has the id of " + verb, id, other.id);
        assertSame(responseVerb, verb.responseVerb);
        assertEquals(responseVerb == null, verb.isResponse());
    }
}
