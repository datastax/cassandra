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

package org.apache.cassandra.cql3;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Date;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * CQL doesn't show the hidden columns of a view in DSE's format, and the reads of its rows query its hidden and
 * required columns, as DSE does.
 */
public class DseFormatViewTest extends ViewAbstractTest
{
    @Test
    public void testHiddenColumnsNotInCql() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s " +
                                 "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        ColumnMetadata hiddenV = Schema.instance.getTableMetadata(KEYSPACE, view)
                                                .getColumn(ColumnIdentifier.getInterned(".v", true));
        assertThat(hiddenV.isHidden()).isTrue();

        execute("INSERT INTO %s (k, c, v, a) VALUES (1, 2, 3, 4)");
        UntypedResultSet all = execute("SELECT * FROM " + KEYSPACE + '.' + view);
        assertRows(all, row(2, 1));
        assertColumnNames(all, "c", "k");
        assertRows(execute("SELECT JSON * FROM " + KEYSPACE + '.' + view), row("{\"c\": 2, \"k\": 1}"));
        for (String query : Arrays.asList("SELECT \".v\" FROM %s",
                                          "SELECT * FROM %s WHERE \".v\" = 3 ALLOW FILTERING",
                                          "SELECT * FROM %s WHERE c = 2 ORDER BY \".v\" DESC"))
            assertInvalidMessage("Undefined column name \".v\"", String.format(query, KEYSPACE + '.' + view));

        String create = Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable(view).toCqlString(false, false);
        assertThat(create).contains("AS\n    SELECT c, k\n    FROM " + KEYSPACE + '.' + currentTable() +
                                    "\n    WHERE k IS NOT NULL AND c IS NOT NULL\n")
                          .doesNotContain("\".");
    }

    /**
     * The view builder gives a view in DSE's format the hidden cells of base columns it doesn't select, also those
     * older than the base row's marker.
     */
    @Test
    public void testBuildHiddenCellOlderThanRowMarker() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, a) VALUES (1, 1, 1) USING TIMESTAMP 10");
        execute("UPDATE %s USING TIMESTAMP 5 SET b = 1 WHERE k = 1 AND c = 1");
        flush();
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, a FROM %s " +
                                 "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, view);

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore viewCfs = keyspace.getColumnFamilyStore(view);
        viewCfs.truncateBlocking();
        SystemKeyspace.setViewRemoved(KEYSPACE, view);
        keyspace.viewManager.getByName(view).build();
        waitForViewBuild(view);
        Row row = Util.getOnlyRowUnfiltered(Util.cmd(viewCfs, 1).build());
        assertThat(row.getCell(viewCfs.metadata().getColumn(ColumnIdentifier.getInterned(".b", true)))).isNotNull();
    }

    /**
     * A row of a view in DSE's format with live cells and without its required cell, as a read repair writes it, once
     * the rest of its row is gone: reads outside the DSE modes leave it out; DSE, and this release in a DSE mode,
     * return it.
     */
    @Test
    public void testRowWithoutRequiredCell() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, a, b FROM %s WHERE k IS NOT NULL " +
                                 "AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, view);
        Row.Builder fragment = BTreeRow.unsortedBuilder();
        fragment.newRow(Clustering.make(Int32Type.instance.decompose(1), Int32Type.instance.decompose(1)));
        fragment.addCell(BufferCell.live(metadata.getColumn(ColumnIdentifier.getInterned("a", false)),
                                         FBUtilities.timestampMicros(), Int32Type.instance.decompose(2)));
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        new Mutation(PartitionUpdate.singleRowUpdate(metadata, key, fragment.build())).apply();

        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertEmpty(execute("SELECT * FROM " + KEYSPACE + '.' + view + " WHERE k = 1"));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
            assertEmpty(execute("SELECT * FROM " + KEYSPACE + '.' + view + " WHERE k = 1"));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertRows(execute("SELECT k, c, v, a FROM " + KEYSPACE + '.' + view + " WHERE k = 1"), row(1, 1, 1, 2));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A row of a view in DSE's format whose required hidden cell is deleted, with a live selected cell, before a row of
     * the same partition whose required cell is live: reads of a projection, of the key only, a count and a read with
     * LIMIT 1 return only the latter.
     */
    @Test
    public void testReadsWithoutRequiredCell() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c))");
        String view;
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, b FROM %s " +
                              "WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (k, c)");
        }
        DseFormatViews.toDseFormat(KEYSPACE, view);
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, view);
        ColumnMetadata a = metadata.getColumn(ColumnIdentifier.getInterned(".a", true));
        long timestamp = FBUtilities.timestampMicros();
        for (int c = 1; c <= 2; c++)
        {
            Row.Builder row = BTreeRow.unsortedBuilder();
            row.newRow(Clustering.make(Int32Type.instance.decompose(c)));
            row.addPrimaryKeyLivenessInfo(LivenessInfo.create(timestamp, FBUtilities.nowInSeconds()));
            row.addCell(c == 2
                        ? BufferCell.live(a, timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER)
                        : BufferCell.tombstone(a, timestamp, FBUtilities.nowInSeconds()));
            row.addCell(BufferCell.live(metadata.getColumn(ColumnIdentifier.getInterned("b", false)), timestamp,
                                        Int32Type.instance.decompose(c)));
            DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
            new Mutation(PartitionUpdate.singleRowUpdate(metadata, key, row.build())).apply();
        }

        assertRows(execute("SELECT b FROM " + KEYSPACE + '.' + view), row(2));
        assertRows(execute("SELECT k, c FROM " + KEYSPACE + '.' + view), row(1, 2));
        assertRows(execute("SELECT COUNT(*) FROM " + KEYSPACE + '.' + view), row(1L));
        assertRows(execute("SELECT b FROM " + KEYSPACE + '.' + view + " LIMIT 1"), row(2));
    }

    /**
     * A view of DSE's format with two regular base columns in its key, in either order, has an entry for a base row
     * with both and none for a row without one of them, whatever the writes that led there.
     */
    @Test
    public void testTwoRegularColumnsInKey() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String va = createTwoKeyView("v", "a");
        String av = createTwoKeyView("a", "v");

        execute("INSERT INTO %s (k, c, v, a) VALUES (1, 1, 1, 1)");
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 1)");
        execute("INSERT INTO %s (k, c, b) VALUES (3, 1, 1)");
        execute("INSERT INTO %s (k, c, v) VALUES (4, 1, 1)");
        execute("UPDATE %s SET v = 2 WHERE k = 4 AND c = 1");
        execute("INSERT INTO %s (k, c, a) VALUES (5, 1, 1)");
        execute("UPDATE %s SET a = 2 WHERE k = 5 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (6, 1, 1)");
        execute("DELETE v FROM %s WHERE k = 6 AND c = 1");
        execute("INSERT INTO %s (k, c, a) VALUES (7, 1, 1)");
        execute("DELETE a FROM %s WHERE k = 7 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (8, 1, 1, 1)");
        execute("DELETE a FROM %s WHERE k = 8 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (9, 1, 1, 1)");
        execute("UPDATE %s SET v = 2 WHERE k = 9 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (10, 1, 1, 1)");
        execute("UPDATE %s SET v = 2, a = null WHERE k = 10 AND c = 1");
        execute("INSERT INTO %s (k, c, v, a) VALUES (11, 1, 1, 1)");
        execute("UPDATE %s SET a = 2, v = null WHERE k = 11 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (12, 1, 1)");
        execute("UPDATE %s SET a = 5, v = null WHERE k = 12 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (13, 1, 1)");
        execute("UPDATE %s SET a = 5 WHERE k = 13 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (14, 1, 1)");
        execute("UPDATE %s SET v = 2, a = 5 WHERE k = 14 AND c = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (15, 1, 1)");
        execute("DELETE FROM %s WHERE k = 15 AND c = 1");
        execute("INSERT INTO %s (k, c, a) VALUES (16, 1, 1)");
        execute("DELETE FROM %s WHERE k = 16 AND c = 1");
        waitForViewMutations();

        assertRowsIgnoringOrder(execute("SELECT k, v, a FROM %s"),
                                row(1, 1, 1), row(2, 1, null), row(3, null, null), row(4, 2, null), row(5, null, 2),
                                row(6, null, null), row(7, null, null), row(8, 1, null), row(9, 2, 1), row(10, 2, null),
                                row(11, null, 2), row(12, null, 5), row(13, 1, 5), row(14, 2, 5));
        for (String view : Arrays.asList(va, av))
            assertRowsIgnoringOrder(execute("SELECT k, v, a FROM " + KEYSPACE + '.' + view),
                                    row(1, 1, 1), row(9, 2, 1), row(13, 1, 5), row(14, 2, 5));
    }

    /**
     * A base row whose view key columns of a type without empty values change, one to a new value and one to null, in
     * one write: the base write succeeds, and the view has no entry for the row until both have values again.
     */
    @Test
    public void testTwoRegularColumnsInKeyOneDeleted() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ DSE_6_8, UPGRADING })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, v smallint, a smallint, PRIMARY KEY (k, c))");
                String view = createTwoKeyView("v", ShortType.instance, "a", ShortType.instance);
                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("INSERT INTO %s (k, c, v, a) VALUES (1, 1, 1, 1)");
                execute("UPDATE %s SET v = 2, a = null WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertEmpty(execute("SELECT * FROM " + KEYSPACE + '.' + view));
                execute("UPDATE %s SET a = 3 WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertRows(execute("SELECT k, c, v, a FROM " + KEYSPACE + '.' + view), row(1, 1, (short) 2, (short) 3));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A tinyint view key column set again over its deleted value, and a tinyint filtered column deleted: the deleted
     * cell's empty value compares before any other value, as on DSE, and the base writes and their view rows succeed.
     */
    @Test
    public void testDeletedTinyintKeyAndFilteredCells() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ DSE_6_8, UPGRADING })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, ti tinyint, f tinyint, PRIMARY KEY (k, c))");
                String keyView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, ti FROM %s " +
                                            "WHERE k IS NOT NULL AND c IS NOT NULL AND ti IS NOT NULL " +
                                            "PRIMARY KEY (ti, k, c)");
                String filterView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, f FROM %s " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND f = 1 PRIMARY KEY (k, c)");
                String inView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, f FROM %s " +
                                           "WHERE k IS NOT NULL AND c IS NOT NULL AND f IN (1, 2) PRIMARY KEY (k, c)");
                DseFormatViews.toDseFormat(KEYSPACE, keyView);
                DseFormatViews.toDseFormat(KEYSPACE, filterView);
                DseFormatViews.toDseFormat(KEYSPACE, inView);

                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("INSERT INTO %s (k, c, ti, f) VALUES (1, 1, 1, 1) USING TIMESTAMP 10");
                execute("DELETE ti, f FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertRows(execute("SELECT k, c, ti, f FROM %s"), row(1, 1, null, null));
                assertEmpty(execute("SELECT k FROM " + KEYSPACE + '.' + filterView));
                assertEmpty(execute("SELECT k FROM " + KEYSPACE + '.' + inView));
                execute("UPDATE %s USING TIMESTAMP 30 SET ti = 2, f = 1 WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertRows(execute("SELECT ti, k, c FROM " + KEYSPACE + '.' + keyView), row((byte) 2, 1, 1));
                assertRows(execute("SELECT k, c, f FROM " + KEYSPACE + '.' + filterView), row(1, 1, (byte) 1));
                assertRows(execute("SELECT k, c, f FROM " + KEYSPACE + '.' + inView), row(1, 1, (byte) 1));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A frozen collection that a view in DSE's format filters with CONTAINS, deleted from a row the view has: the base
     * write succeeds and the view row goes, and comes back with the collection.
     */
    @Test
    public void testDeletedCollectionFilteredWithContains() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ DSE_6_8, UPGRADING })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, f frozen<list<int>>, PRIMARY KEY (k, c))");
                String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, f FROM %s WHERE k IS NOT NULL " +
                                         "AND c IS NOT NULL AND f CONTAINS 1 PRIMARY KEY (k, c)");
                DseFormatViews.toDseFormat(KEYSPACE, view);

                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("INSERT INTO %s (k, c, f) VALUES (1, 1, [1, 2]) USING TIMESTAMP 10");
                execute("DELETE f FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertRows(execute("SELECT k, c, f FROM %s"), row(1, 1, null));
                assertEmpty(execute("SELECT k FROM " + KEYSPACE + '.' + view));
                execute("UPDATE %s USING TIMESTAMP 30 SET f = [1] WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertRows(execute("SELECT k, c, f FROM " + KEYSPACE + '.' + view), row(1, 1, list(1)));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A view in DSE's format whose filter names a base column it doesn't select, while a mask is added to the column:
     * the view row goes when the column stops satisfying the filter.
     */
    @Test
    public void testWriteDuringMaskOfFilteredColumn() throws Throwable
    {
        boolean masking = DatabaseDescriptor.getDynamicDataMaskingEnabled();
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            createTable("CREATE TABLE %s (k int, c int, a int, f text, PRIMARY KEY (k, c))");
            String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, a FROM %s " +
                                     "WHERE k IS NOT NULL AND c IS NOT NULL AND f = 'a' PRIMARY KEY (c, k)");
            DseFormatViews.toDseFormat(KEYSPACE, view);
            execute("INSERT INTO %s (k, c, a, f) VALUES (1, 1, 1, 'a')");
            waitForViewMutations();
            assertRows(execute("SELECT c, k, a FROM " + KEYSPACE + '.' + view), row(1, 1, 1));

            writeDuringAlteration("ALTER TABLE %s ALTER f MASKED WITH DEFAULT",
                                  "UPDATE " + KEYSPACE + '.' + currentTable() + " SET f = 'b' WHERE k = 1 AND c = 1");
            waitForViewMutations();
            assertEmpty(execute("SELECT c, k, a FROM " + KEYSPACE + '.' + view));
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(masking);
        }
    }

    /**
     * A filtered column set to a value that satisfies a bound that moves, as current_timestamp() does, but wouldn't
     * have satisfied it at the first write keeps the row of a view in DSE's format.
     */
    @Test
    public void testFilterWithCurrentTimestamp() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, ts timestamp, b int, PRIMARY KEY (k, c))");
        String view;
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, b FROM %s " +
                              "WHERE k IS NOT NULL AND c IS NOT NULL AND ts < current_timestamp() PRIMARY KEY (c, k)");
        }
        DseFormatViews.toDseFormat(KEYSPACE, view);

        execute("INSERT INTO %s (k, c, ts, b) VALUES (1, 1, 0, 1)");
        waitForViewMutations();
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + view), row(1, 1, 1));

        long afterFirstWrite = System.currentTimeMillis();
        Thread.sleep(10);
        execute("UPDATE %s SET ts = ? WHERE k = 1 AND c = 1", new Date(afterFirstWrite));
        waitForViewMutations();
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + view), row(1, 1, 1));
    }

    /**
     * A base row whose first view key column changes while its second, of a type with an empty value, is deleted, and
     * whose second is then set to the empty value: the view row has the selected column of the base row.
     */
    @Test
    public void testTwoRegularColumnsInKeySecondSetEmptyAfterDeletion() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ DSE_6_8, UPGRADING })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, v int, a text, b int, PRIMARY KEY (k, c))");
                String view = createTwoKeyView("v", Int32Type.instance, "a", UTF8Type.instance, "b");
                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("INSERT INTO %s (k, c, v, a, b) VALUES (1, 1, 1, 'x', 7) USING TIMESTAMP 10");
                execute("UPDATE %s USING TIMESTAMP 20 SET v = 2, a = null WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertEmpty(execute("SELECT * FROM " + KEYSPACE + '.' + view));
                execute("UPDATE %s USING TIMESTAMP 30 SET a = '' WHERE k = 1 AND c = 1");
                waitForViewMutations();
                assertRows(execute("SELECT k, c, v, a, b FROM " + KEYSPACE + '.' + view), row(1, 1, 2, "", 7));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A view key column set to an empty value over its deleted or expired value, in a memtable or an sstable: outside
     * the DSE modes the view row gets every cell of the base row, as with another value; in a DSE mode, as on DSE, only
     * the changed ones.
     */
    @Test
    public void testEmptyKeyValueOverDeadKeyCell() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ NONE, UPGRADING, DSE_6_8 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, v text, b int, PRIMARY KEY (k, c))");
                String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, b FROM %s " +
                                         "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                         "PRIMARY KEY (v, k, c)");
                DseFormatViews.toDseFormat(KEYSPACE, view);
                execute("INSERT INTO %s (k, c, b) VALUES (2, 1, 10) USING TIMESTAMP 10");
                execute("UPDATE %s USING TTL 1 AND TIMESTAMP 20 SET v = 'x' WHERE k = 2 AND c = 1");
                execute("INSERT INTO %s (k, c, v, b) VALUES (3, 1, 'x', 10) USING TIMESTAMP 10");
                execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 3 AND c = 1");
                execute("INSERT INTO %s (k, c, v, b) VALUES (4, 1, 'x', 10) USING TIMESTAMP 10");
                execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 4 AND c = 1");
                flush();
                execute("INSERT INTO %s (k, c, v, b) VALUES (1, 1, 'x', 10) USING TIMESTAMP 10");
                execute("DELETE v FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c = 1");
                Thread.sleep(2000);

                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("UPDATE %s USING TIMESTAMP 30 SET v = '' WHERE k = 1 AND c = 1");
                execute("UPDATE %s USING TIMESTAMP 30 SET v = '' WHERE k = 2 AND c = 1");
                execute("UPDATE %s USING TIMESTAMP 30 SET v = 'y' WHERE k = 3 AND c = 1");
                execute("UPDATE %s USING TIMESTAMP 30 SET v = '' WHERE k = 4 AND c = 1");
                waitForViewMutations();
                Integer b = writeMode == StorageCompatibilityMode.DSE_6_8 ? null : 10;
                assertRowsIgnoringOrder(execute("SELECT v, k, c, b FROM " + KEYSPACE + '.' + view),
                                        row("", 1, 1, b), row("", 2, 1, b), row("y", 3, 1, 10), row("", 4, 1, b));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    /**
     * A decimal view key column set again to an equal value written differently: in a DSE mode, as on DSE, a view row
     * clustered by it is gone and a view row partitioned by it stays in the partition of the old value; outside them
     * the first stays and the second moves to the partition of the new value, with its cells.
     */
    @Test
    public void testKeyValueRewrittenEqual() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode writeMode : new StorageCompatibilityMode[]{ DSE_6_8, UPGRADING, NONE })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                createTable("CREATE TABLE %s (k int, c int, v decimal, b int, PRIMARY KEY (k, c))");
                String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, b FROM %s " +
                                         "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                         "PRIMARY KEY (k, c, v)");
                String byV = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, b FROM %s " +
                                        "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                        "PRIMARY KEY (v, k, c)");
                DseFormatViews.toDseFormat(KEYSPACE, view);
                DseFormatViews.toDseFormat(KEYSPACE, byV);

                DatabaseDescriptor.setStorageCompatibilityMode(writeMode);
                execute("INSERT INTO %s (k, c, v, b) VALUES (1, 1, 1.0, 1) USING TIMESTAMP 10");
                execute("UPDATE %s USING TIMESTAMP 20 SET v = 1.00 WHERE k = 1 AND c = 1");
                waitForViewMutations();
                boolean dse = writeMode == StorageCompatibilityMode.DSE_6_8;
                if (dse)
                    assertEmpty(execute("SELECT k FROM " + KEYSPACE + '.' + view));
                else
                    assertRows(execute("SELECT k, c, b FROM " + KEYSPACE + '.' + view), row(1, 1, 1));
                assertRows(execute("SELECT v, b FROM " + KEYSPACE + '.' + byV),
                           row(new BigDecimal(dse ? "1.0" : "1.00"), 1));
                assertRowCount(execute("SELECT b FROM " + KEYSPACE + '.' + byV + " WHERE v = 1.0"), dse ? 1 : 0);
                assertRowCount(execute("SELECT b FROM " + KEYSPACE + '.' + byV + " WHERE v = 1.00"), dse ? 0 : 1);
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    // CQL doesn't create views with several regular base columns in their key
    private String createTwoKeyView(String first, String second) throws Throwable
    {
        return createTwoKeyView(first, Int32Type.instance, second, Int32Type.instance);
    }

    private String createTwoKeyView(String first, AbstractType<?> firstType, String second, AbstractType<?> secondType,
                                    String... selected) throws Throwable
    {
        String view = createViewName();
        TableMetadata base = currentTableMetadata();
        TableMetadata.Builder builder = TableMetadata.builder(KEYSPACE, view)
                                                     .kind(TableMetadata.Kind.VIEW)
                                                     .addPartitionKeyColumn("k", Int32Type.instance)
                                                     .addClusteringColumn("c", Int32Type.instance)
                                                     .addClusteringColumn(first, firstType)
                                                     .addClusteringColumn(second, secondType);
        for (String column : selected)
            builder.addRegularColumn(column, base.getColumn(ColumnIdentifier.getInterned(column, true)).type);
        TableMetadata metadata = builder.build();
        WhereClause where = WhereClause.parse("k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL");
        ViewMetadata dse = DseFormatViews.dseFormat(base, new ViewMetadata(base.id, base.name, false, where, metadata));
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.views.with(dse)));
        });
        waitForViewBuild(view);
        return view;
    }
}
