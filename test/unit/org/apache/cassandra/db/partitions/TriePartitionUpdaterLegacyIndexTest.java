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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.CassandraWriteContext;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionInfo;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.SkipListMemtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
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

    /// Row-level markers are on both the descent and the return path of a row, and the view of a non-trie update also
    /// places them for rows with expiring data. The index must be told of each row once, as the b-tree memtable tells it.
    @Test
    public void testIndexIsToldOfEachRowOnce() throws Throwable
    {
        String[][] sequences = {
            { "INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20) USING TIMESTAMP 10 AND TTL 1000" },
            { "DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 1" },
            { "INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20) USING TIMESTAMP 10",
              "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 1",
              "INSERT INTO %s (pk, ck, v) VALUES (0, 1, 11) USING TIMESTAMP 30 AND TTL 1000" },
            { "BEGIN UNLOGGED BATCH " +
              "DELETE FROM %1$s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 1; " +
              "INSERT INTO %1$s (pk, ck, v) VALUES (0, 1, 10) USING TIMESTAMP 11; " +
              "APPLY BATCH" },
        };
        for (String[] sequence : sequences)
            assertEquals(String.join("; ", sequence), indexCalls("skiplist", sequence), indexCalls("trie", sequence));
    }

    /// The rows the index is told of by each of the statements, made on a new table with the given memtable.
    private String indexCalls(String memtable, String[] statements) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(v) USING '" + StubIndex.class.getName() + "'");
        StubIndex index = (StubIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        List<String> calls = new ArrayList<>();
        for (String statement : statements)
        {
            index.reset();
            execute(statement);
            calls.add(String.format("%s: inserted %s, updated %s, removed %s, partition deletions %s, range tombstones %s",
                                    statement,
                                    index.rowsInserted.stream().map(r -> r.clustering().toString(currentTableMetadata())).collect(Collectors.toList()),
                                    index.rowsUpdated.stream().map(p -> p.right.clustering().toString(currentTableMetadata())).collect(Collectors.toList()),
                                    index.rowsDeleted.stream().map(r -> r.clustering().toString(currentTableMetadata())).collect(Collectors.toList()),
                                    timestamps(index.partitionDeletions),
                                    index.rangeTombstones.stream().map(rt -> rt.toString(currentTableMetadata().comparator)).collect(Collectors.toList())));
        }
        return String.join("\n", calls);
    }

    /// A partition deletion must be reported to the index whether or not the partition is in the memtable, as the
    /// b-tree memtable reports it. This includes the stage-3 trie memtable, whose updater applies the deletion to the
    /// partition's metadata with the deleter it gives the mutator, and is thus not called for a partition the memtable
    /// does not have unless the deletion is applied after the partition's metadata is merged.
    @Test
    public void testIndexIsToldOfPartitionDeletions() throws Throwable
    {
        String[][] sequences = {
            { "DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0" },
            { "INSERT INTO %s (pk, ck, v, w) VALUES (0, 1, 10, 20) USING TIMESTAMP 5",
              "DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0",
              "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 1" },
            { "BEGIN UNLOGGED BATCH " +
              "DELETE FROM %1$s USING TIMESTAMP 10 WHERE pk = 0; " +
              "INSERT INTO %1$s (pk, ck, v) VALUES (0, 1, 10) USING TIMESTAMP 11; " +
              "APPLY BATCH" },
        };
        for (String[] sequence : sequences)
        {
            String expected = indexCalls("skiplist", sequence);
            assertEquals(String.join("; ", sequence), expected, indexCalls("trie", sequence));
            assertEquals(String.join("; ", sequence), expected, indexCalls("trie_stage3", sequence));
        }
    }

    /// The calls an index is given when random updates are merged into a trie memtable must be the same as when they
    /// are merged into a b-tree (skiplist) memtable, which is the reference for how indexes are told of changes, once
    /// the differences between the memtables that indexes cannot see are taken out (see the comments below and in
    /// [RecordingIndex]). The updates are made with the trie, view and b-tree factories, also passed through
    /// serialization, in tables with ascending and descending clustering order. The trie memtable must also start
    /// each row at most once and never report a cell that does not change; for updates with deletions that can have
    /// the timestamps of data, only this is checked.
    @Test
    public void testIndexCallsMatchSkipList() throws Throwable
    {
        for (String tableOptions : new String[] { "", " AND CLUSTERING ORDER BY (ck1 DESC, ck2 ASC)" })
            for (PartitionUpdate.Factory factory : Arrays.asList(TriePartitionUpdate.FACTORY,
                                                                 TriePartitionUpdateStage2.FACTORY,
                                                                 BTreePartitionUpdate.FACTORY))
                for (boolean distinctDeletions : new boolean[] { true, false })
                    for (boolean serialized : new boolean[] { false, true })
                        testIndexCallsMatchSkipList(tableOptions, factory, distinctDeletions, serialized);
    }

    private void testIndexCallsMatchSkipList(String tableOptions, PartitionUpdate.Factory factory, boolean distinctDeletions, boolean serialized) throws Throwable
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ") WITH memtable = 'trie'" + tableOptions);
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(r1) USING '" + RecordingIndex.class.getName() + "'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        RecordingIndex index = (RecordingIndex) cfs.indexManager.getIndexByName(indexName);
        TableMetadata metadata = cfs.metadata();
        RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, new Random(1), distinctDeletions, true);
        // Deletions with the timestamps of data delete only some of what they cover, including in the update that
        // has them, and the b-tree memtable keeps and reports what they shadow in ways that cannot be told apart from
        // the calls (e.g. the cells of an update of a row are given without the complex deletion that shadows them).
        // Trie updates with such deletions can also have boundaries that they fail to convert to range tombstone
        // markers (see PartitionUpdateTrieViewMemtableTest.compare), which the b-tree memtable needs. For them, only
        // check the calls the trie memtable gives.
        boolean compare = distinctDeletions;
        String description = String.format("%s%s, %s deletion timestamps%s",
                                           factory.getClass().getName().substring(factory.getClass().getName().lastIndexOf('.') + 1),
                                           serialized ? " serialized" : "",
                                           distinctDeletions ? "distinct" : "equal",
                                           tableOptions);

        for (int round = 0; round < 5; ++round)
        {
            Memtable skipList = SkipListMemtable.FACTORY.create(new AtomicReference<>(CommitLogPosition.NONE), cfs.metadata, cfs);
            Memtable trie = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            assertTrue(trie instanceof TrieMemtable);
            try
            {
                for (int i = 0; i < 100; ++i)
                {
                    PartitionUpdate update = generator.update();
                    if (serialized)
                        update = PartitionUpdateTrieViewTest.roundTrip(update, factory);
                    if (!compare)
                    {
                        index.calls(cfs, trie, update, true, Function.identity(), null, true);
                        continue;
                    }
                    if (hidesStaticRow(update))
                        continue;
                    // The trie memtable applies its deletions and the update's range and partition deletions to
                    // the data, and tells the index of the cells they delete. The b-tree memtable leaves this to
                    // reads, and only tells the index of the rows the update has. Apply the deletions to the rows
                    // both give, and only record the trie memtable's calls for the rows of the update.
                    // The b-tree memtable also does not tell the index of the update's deletions if they cannot
                    // change the ones it has, and the trie memtables always do.
                    MutableDeletionInfo deletions = deletionInfo(skipList, update.partitionKey());
                    boolean deletionsReported = update.deletionInfo().mayModify(deletions);
                    deletions.add(update.deletionInfo());
                    Function<Row, Row> applyDeletions = applying(deletions);
                    List<String> expected = index.calls(cfs, skipList, update, false, applyDeletions, null, true);
                    List<String> actual = index.calls(cfs, trie, update, true, applyDeletions, rowsOf(update), deletionsReported);
                    assertEquals(description + ", round " + round + ", update " + i + ": " + update + "\ntransaction calls:\n" + String.join("\n", index.lastTrace) + "\n",
                                 expected, actual);
                }
            }
            finally
            {
                PartitionUpdateTrieViewMemtableTest.discard(skipList);
                PartitionUpdateTrieViewMemtableTest.discard(trie);
            }
        }
    }

    /// A trie-backed update whose static row only has deletions does not present it through [Partition#staticRow]
    /// (it is only looked for in the live trie), and a b-tree memtable does not see it.
    private static boolean hidesStaticRow(PartitionUpdate update)
    {
        return update instanceof TrieBackedPartition
               && update.staticRow().isEmpty()
               && ((TrieBackedPartition) update).trie.tailTrie(TrieBackedPartition.STATIC_CLUSTERING_PATH, false) != null;
    }

    private static Set<Clustering<?>> rowsOf(PartitionUpdate update)
    {
        Set<Clustering<?>> rows = new HashSet<>();
        if (!update.staticRow().isEmpty())
            rows.add(Clustering.STATIC_CLUSTERING);
        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            while (iterator.hasNext())
            {
                Unfiltered unfiltered = iterator.next();
                if (unfiltered.isRow())
                    rows.add(((Row) unfiltered).clustering());
            }
        }
        return rows;
    }

    /// The deletions the given b-tree memtable has for the partition.
    private static MutableDeletionInfo deletionInfo(Memtable memtable, DecoratedKey key)
    {
        Partition partition = memtable.getPartition(key);
        return partition != null ? ((AbstractBTreePartition) partition).deletionInfo().mutableCopy() : MutableDeletionInfo.live();
    }

    /// Removes from a row what the given partition and range deletions and the row's own deletions shadow,
    /// including the row's deletion if a covering deletion shadows it.
    private static Function<Row, Row> applying(DeletionInfo deletions)
    {
        return row -> applyDeletions(row, deletionAt(deletions, row.clustering()));
    }

    private static Row applyDeletions(Row row, DeletionTime covering)
    {
        DeletionTime rowDeletion = row.deletion().time();
        boolean rowDeletionSurvives = rowDeletion.supersedes(covering);
        DeletionTime active = rowDeletionSurvives ? rowDeletion : covering;
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(row.clustering());
        if (!active.deletes(row.primaryKeyLivenessInfo()))
            builder.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
        if (rowDeletionSurvives)
            builder.addRowDeletion(row.deletion());
        for (ColumnData data : row)
        {
            if (data.column().isSimple())
            {
                Cell<?> cell = (Cell<?>) data;
                if (!active.deletes(cell))
                    builder.addCell(cell);
            }
            else
            {
                ComplexColumnData complexData = (ComplexColumnData) data;
                DeletionTime complexDeletion = complexData.complexDeletion();
                boolean complexDeletionSurvives = complexDeletion.supersedes(active);
                if (complexDeletionSurvives)
                    builder.addComplexDeletion(complexData.column(), complexDeletion);
                DeletionTime columnActive = complexDeletionSurvives ? complexDeletion : active;
                for (Cell<?> cell : complexData)
                    if (!columnActive.deletes(cell))
                        builder.addCell(cell);
            }
        }
        return builder.build();
    }

    private static DeletionTime deletionAt(DeletionInfo deletions, Clustering<?> clustering)
    {
        DeletionTime deletion = deletions.getPartitionDeletion();
        RangeTombstone covering = clustering != Clustering.STATIC_CLUSTERING ? deletions.rangeCovering(clustering) : null;
        return covering != null && covering.deletionTime().supersedes(deletion) ? covering.deletionTime() : deletion;
    }

    /// An index that records the calls its indexers are given, in order. The b-tree memtable tells the index of the
    /// update's deletions before its rows, and the trie memtables in the order of the walk, thus the deletions and the
    /// rows are recorded separately. The deletion times of trie updates and memtables print their kind, which is
    /// dropped.
    public static class RecordingIndex extends StubIndex
    {
        final List<String> deletionCalls = new ArrayList<>();
        final List<String> rowCalls = new ArrayList<>();
        /// The calls the transaction was given in the last checked `calls`.
        List<String> lastTrace;
        /// The rows whose calls are recorded, all if null.
        Set<Clustering<?>> recordedRows;
        /// Applied to the rows given to the index before recording them.
        Function<Row, Row> rowTransformation = Function.identity();
        private final TableMetadata metadata;

        public RecordingIndex(ColumnFamilyStore baseCfs, IndexMetadata indexMetadata)
        {
            super(baseCfs, indexMetadata);
            this.metadata = baseCfs.metadata();
        }

        /// Merges the update into the memtable with the table's index transaction and returns the calls this index is
        /// given. If `check` is true, the memtable must start each row at most once, and must not report cells that do
        /// not change.
        List<String> calls(ColumnFamilyStore cfs, Memtable memtable, PartitionUpdate update, boolean check,
                           Function<Row, Row> rowTransformation, Set<Clustering<?>> recordedRows, boolean recordDeletions)
        {
            this.recordedRows = recordedRows;
            this.rowTransformation = rowTransformation;
            deletionCalls.clear();
            rowCalls.clear();
            try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
            {
                UpdateTransaction transaction = cfs.indexManager.newUpdateTransaction(update,
                                                                                      new CassandraWriteContext(opGroup, CommitLogPosition.NONE),
                                                                                      RandomPartitionUpdates.NOW,
                                                                                      memtable);
                CheckingTransaction checking = check ? new CheckingTransaction(transaction, metadata) : null;
                memtable.put(update, check ? checking : transaction, opGroup);
                if (check)
                    lastTrace = checking.trace;
            }
            List<String> calls = new ArrayList<>(recordDeletions ? deletionCalls : Collections.emptyList());
            calls.add("--");
            calls.addAll(rowCalls);
            return calls.stream().map(c -> c.replaceAll("\\[(PARTITION|RANGE|ROW|COLUMN)\\]", "")).collect(Collectors.toList());
        }

        @Override
        public Indexer indexerFor(DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  long nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType,
                                  Memtable memtable)
        {
            return new Indexer()
            {
                @Override
                public void partitionDelete(DeletionTime deletionTime)
                {
                    deletionCalls.add("partitionDelete " + deletionTime);
                }

                @Override
                public void rangeTombstone(RangeTombstone tombstone)
                {
                    deletionCalls.add("rangeTombstone " + tombstone.toString(metadata.comparator));
                }

                @Override
                public void insertRow(Row row)
                {
                    if (isRecorded(row) && !isEmpty(transform(row, rowTransformation)))
                        rowCalls.add("insertRow " + describe(row, rowTransformation));
                }

                @Override
                public void updateRow(Row oldRowData, Row newRowData)
                {
                    if (!isRecorded(newRowData) || isEmpty(transform(newRowData, rowTransformation)))
                        return;
                    // The b-tree memtable keeps rows that its deletions shadow, and rows that only have a deletion;
                    // the trie memtable has no row for either.
                    if (hasNoData(rowTransformation.apply(oldRowData)))
                        rowCalls.add("insertRow " + describe(newRowData, rowTransformation));
                    else
                        rowCalls.add("updateRow " + describe(oldRowData, rowTransformation) + " -> " + describe(newRowData, rowTransformation));
                }

                @Override
                public void removeRow(Row row)
                {
                    if (isRecorded(row))
                        rowCalls.add("removeRow " + describe(row, rowTransformation));
                }
            };
        }

        /// Describes the row after the transformation, without complex deletions. Indexes do not use complex
        /// deletions when they are told of writes, and the memtables differ in which ones they give: the b-tree
        /// memtable's transaction diffs rows and leaves them out of updates, and the trie memtables give the update's
        /// even when an existing deletion shadows them. Rows that are then empty are not recorded: they tell indexes
        /// nothing, and which of them the memtables give depends on whether they keep rows that deletions shadow.
        private boolean isRecorded(Row row)
        {
            return recordedRows == null || recordedRows.contains(row.clustering());
        }

        private String describe(Row row, Function<Row, Row> transformation)
        {
            Row transformed = transform(row, transformation);
            return !isEmpty(transformed) ? transformed.toString(metadata, true)
                                         : row.clustering().toString(metadata) + " empty";
        }

        private static Row transform(Row row, Function<Row, Row> transformation)
        {
            Row transformed = transformation.apply(row);
            return transformed != null ? withoutComplexDeletions(transformed) : null;
        }

        private static boolean isEmpty(Row row)
        {
            return row == null || row.isEmpty();
        }

        private static boolean hasNoData(Row row)
        {
            return row == null || row.primaryKeyLivenessInfo().isEmpty() && !row.cells().iterator().hasNext();
        }
    }

    private static Row withoutComplexDeletions(Row row)
    {
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(row.clustering());
        builder.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
        builder.addRowDeletion(row.deletion());
        for (Cell<?> cell : row.cells())
            builder.addCell(cell);
        return builder.build();
    }

    /// An update transaction that checks that rows are started at most once and that no cell is reported that does
    /// not change, and passes the calls on.
    static class CheckingTransaction implements UpdateTransaction
    {
        final UpdateTransaction delegate;
        final Set<Clustering<?>> startedRows = new HashSet<>();
        /// The calls given to the transaction, to show when the comparison fails.
        final List<String> trace = new ArrayList<>();

        final TableMetadata metadata;

        CheckingTransaction(UpdateTransaction delegate, TableMetadata metadata)
        {
            this.delegate = delegate;
            this.metadata = metadata;
        }

        @Override
        public void start()
        {
            startedRows.clear();
            delegate.start();
        }

        @Override
        public void onPartitionDeletion(DeletionTime deletionTime)
        {
            trace.add("onPartitionDeletion " + deletionTime);
            delegate.onPartitionDeletion(deletionTime);
        }

        @Override
        public void onRangeTombstone(RangeTombstone rangeTombstone)
        {
            trace.add("onRangeTombstone " + rangeTombstone);
            delegate.onRangeTombstone(rangeTombstone);
        }

        @Override
        public void onInserted(Row row)
        {
            assertTrue("Row " + row.clustering() + " started more than once", startedRows.add(row.clustering()));
            delegate.onInserted(row);
        }

        @Override
        public void onUpdated(Row existing, Row updated)
        {
            assertTrue("Row " + updated.clustering() + " started more than once", startedRows.add(updated.clustering()));
            delegate.onUpdated(existing, updated);
        }

        @Override
        public void startRow(Clustering clustering, LivenessInfo existingLiveness, Row.Deletion existingDeletion, LivenessInfo updatedLiveness, Row.Deletion updatedDeletion)
        {
            trace.add("startRow " + clustering.toString(metadata) + " " + existingLiveness + " " + existingDeletion + " -> " + updatedLiveness + " " + updatedDeletion);
            assertTrue("Row " + clustering.toString(metadata) + " started more than once", startedRows.add(clustering));
            delegate.startRow(clustering, existingLiveness, existingDeletion, updatedLiveness, updatedDeletion);
        }

        @Override
        public void onCellUpdate(Cell<?> original, Cell<?> merged)
        {
            trace.add("onCellUpdate " + original + " -> " + merged);
            assertFalse("Cell reported without a change: " + original, original != null && original.equals(merged));
            delegate.onCellUpdate(original, merged);
        }

        @Override
        public void onComplexColumnDeletion(ColumnMetadata column, DeletionTime deletionTime)
        {
            trace.add("onComplexColumnDeletion " + column + " " + deletionTime);
            delegate.onComplexColumnDeletion(column, deletionTime);
        }

        @Override
        public void commit()
        {
            delegate.commit();
        }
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
