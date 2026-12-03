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

package org.apache.cassandra.db.partitions;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

/// Tests of [TriePartitionUpdaterLegacyIndex], the updater that trie memtables merge updates with when the table has
/// indexes. It must leave the same content in the memtable as the updater for tables without indexes, and must give
/// the index transaction valid calls for every combination of existing and incoming data and deletions.
public class TriePartitionUpdaterLegacyIndexTest extends CQLTester
{
    private static final String[] INDEXES = { "CREATE INDEX ON %s(v)",
                                              "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" };

    private void createIndexedTable(String index)
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        createIndex(index);
        assertTrue(getCurrentColumnFamilyStore().getCurrentMemtable() instanceof TrieMemtable);
    }

    /// Deleting a row whose cells are in the memtable: the deletion of the row is merged after its live content is.
    @Test
    public void testDeleteIndexedRow() throws Throwable
    {
        for (String index : INDEXES)
        {
            createIndexedTable(index);
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20)");
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, 2, 10, 20)");
            execute("DELETE FROM %s WHERE pk = 0 AND ck = 1");
            assertRows(execute("SELECT ck FROM %s WHERE v = 10"), row(2));
        }
    }

    /// Deleting a cell of an indexed row.
    @Test
    public void testDeleteIndexedCell() throws Throwable
    {
        for (String index : INDEXES)
        {
            createIndexedTable(index);
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20)");
            execute("DELETE v FROM %s WHERE pk = 0 AND ck = 1");
            assertEmpty(execute("SELECT ck FROM %s WHERE v = 10"));
            assertRows(execute("SELECT w FROM %s WHERE pk = 0 AND ck = 1"), row(20));
        }
    }

    /// A range deletion that covers some of the indexed rows in the memtable.
    @Test
    public void testDeleteRangeOfIndexedRows() throws Throwable
    {
        for (String index : INDEXES)
        {
            createIndexedTable(index);
            for (int ck = 0; ck < 5; ++ck)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, ?, 10, 20)", ck);
            execute("DELETE FROM %s WHERE pk = 0 AND ck >= 1 AND ck <= 3");
            assertRows(execute("SELECT ck FROM %s WHERE v = 10"), row(0), row(4));
        }
    }

    /// A partition deletion of indexed rows in the memtable.
    @Test
    public void testDeleteIndexedPartition() throws Throwable
    {
        for (String index : INDEXES)
        {
            createIndexedTable(index);
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20)");
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (1, 1, 10, 20)");
            execute("DELETE FROM %s WHERE pk = 0");
            assertRows(execute("SELECT pk FROM %s WHERE v = 10"), row(1));
        }
    }

    /// Writes that a deletion in the memtable shadows, into rows that have no data in the memtable.
    @Test
    public void testWriteShadowedByExistingDeletion() throws Throwable
    {
        String[] deletions = { "DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 0 AND ck = 1",
                               "DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 0 AND ck >= 0 AND ck <= 2",
                               "DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 0" };
        for (String index : INDEXES)
        {
            for (String deletion : deletions)
            {
                createIndexedTable(index);
                execute(deletion);
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20) USING TIMESTAMP 50");
                execute("UPDATE %s USING TIMESTAMP 60 SET v = 10 WHERE pk = 0 AND ck = 1");
                assertEmpty(execute("SELECT ck FROM %s WHERE v = 10"));
                assertEmpty(execute("SELECT ck FROM %s WHERE pk = 0"));
            }
        }
    }

    /// The index must be told of the partition deletion and the range tombstones of an update, as the b-tree updater
    /// does, whatever deletions the memtable already has.
    @Test
    public void testIndexIsToldOfUpdateDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(v) USING '" + StubIndex.class.getName() + "'");
        StubIndex index = (StubIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);

        execute("INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20) USING TIMESTAMP 5");
        index.reset();
        execute("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0");
        assertEquals(Collections.singletonList(10L), timestamps(index.partitionDeletions));

        // An existing range deletion that an incoming one ends in, followed by another incoming range.
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE pk = 1 AND ck >= 2 AND ck <= 6");
        index.reset();
        execute("BEGIN UNLOGGED BATCH " +
                "DELETE FROM %1$s USING TIMESTAMP 20 WHERE pk = 1 AND ck >= 0 AND ck <= 4; " +
                "DELETE FROM %1$s USING TIMESTAMP 20 WHERE pk = 1 AND ck >= 8 AND ck <= 9; " +
                "APPLY BATCH");
        assertEquals(Arrays.asList(20L, 20L),
                     index.rangeTombstones.stream().map(rt -> rt.deletionTime().markedForDeleteAt()).collect(Collectors.toList()));
        assertEquals(Collections.emptyList(), timestamps(index.partitionDeletions));
    }

    private static List<Long> timestamps(List<DeletionTime> deletions)
    {
        return deletions.stream().map(DeletionTime::markedForDeleteAt).collect(Collectors.toList());
    }

    @Test
    public void testRandomTrieUpdates()
    {
        testRandomUpdates(TriePartitionUpdate.FACTORY);
    }

    /// Updates that are not trie updates are merged through [PartitionUpdateTrieView].
    @Test
    public void testRandomStage2Updates()
    {
        testRandomUpdates(TriePartitionUpdateStage2.FACTORY);
    }

    /// Applies random updates to two memtables of a table with indexes, one without and one with an index transaction,
    /// and compares the results.
    private void testRandomUpdates(PartitionUpdate.Factory factory)
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ")");
        createIndex("CREATE INDEX ON %s(r2)");
        createIndex("CREATE CUSTOM INDEX ON %s(r1) USING 'StorageAttachedIndex'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, new Random(1), true, true);

        for (int round = 0; round < 10; ++round)
        {
            Memtable plain = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            Memtable indexed = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            try
            {
                for (int i = 0; i < 100; ++i)
                {
                    PartitionUpdate update = generator.update();
                    try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
                    {
                        plain.put(update, UpdateTransaction.NO_OP, opGroup);
                        UpdateTransaction transaction = cfs.indexManager.newUpdateTransaction(update,
                                                                                              new CassandraWriteContext(opGroup, CommitLogPosition.NONE),
                                                                                              FBUtilities.nowInSeconds(),
                                                                                              indexed);
                        assertNotSame(UpdateTransaction.NO_OP, transaction);
                        indexed.put(update, transaction, opGroup);
                    }
                }
                PartitionUpdateTrieViewMemtableTest.compare(metadata, plain, indexed, true);
            }
            finally
            {
                PartitionUpdateTrieViewMemtableTest.discard(plain);
                PartitionUpdateTrieViewMemtableTest.discard(indexed);
            }
        }
    }
}
