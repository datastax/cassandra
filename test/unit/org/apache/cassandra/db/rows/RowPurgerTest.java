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

package org.apache.cassandra.db.rows;

import java.util.Arrays;
import java.util.Collection;
import java.util.function.Function;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rules of a view in DSE's format with columns required for the liveness of its rows, as DSE runs it and as this
 * release runs it outside the DSE modes, for each {@link Row} implementation.
 */
@RunWith(Parameterized.class)
public class RowPurgerTest
{
    private static final long NOW = 1_000_000;
    // purges what was deleted before NOW - 100
    private static final DeletionPurger GC_BEFORE = (timestamp, localDeletionTime) -> localDeletionTime < NOW - 100;
    private static final RowPurger REQUIRED = RowPurger.requiredColumns(1);
    private static final StorageCompatibilityMode DSE = StorageCompatibilityMode.DSE_6_8;
    private static final StorageCompatibilityMode NONE = StorageCompatibilityMode.NONE;
    private static final StorageCompatibilityMode[] MODES = { DSE, NONE };

    private static TableMetadata view;
    private static ColumnMetadata hiddenV;
    private static ColumnMetadata a;
    private static ColumnMetadata b;
    private static ColumnMetadata l;
    private static TableMetadata twoRequired;
    private static StorageCompatibilityMode initialMode;

    @Parameterized.Parameter
    public String implementation;

    @Parameterized.Parameter(1)
    public Function<Row, Row> wrap;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> implementations()
    {
        return Arrays.asList(new Object[]{ "BTreeRow", (Function<Row, Row>) row -> row },
                             new Object[]{ "TrieBackedRow",
                                           (Function<Row, Row>) row -> TrieBackedRow.from(twoRequired, row) });
    }

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        initialMode = DatabaseDescriptor.getStorageCompatibilityMode();
        TableMetadata.Builder builder = TableMetadata.builder("ks", "mv")
                                                     .kind(TableMetadata.Kind.VIEW)
                                                     .addPartitionKeyColumn("v", Int32Type.instance)
                                                     .addClusteringColumn("k", Int32Type.instance)
                                                     .addRegularColumn("a", Int32Type.instance)
                                                     .addRegularColumn("b", Int32Type.instance)
                                                     .addRegularColumn("l",
                                                                       ListType.getInstance(Int32Type.instance, true));
        builder.addColumn(ColumnMetadata.regularColumn("ks", "mv", ".v", Int32Type.instance).withViewFlags(true, true));
        view = builder.build();
        ColumnMetadata hiddenW = ColumnMetadata.regularColumn("ks", "mv", ".w", Int32Type.instance)
                                               .withViewFlags(true, true);
        twoRequired = builder.addColumn(hiddenW).build();
        hiddenV = view.getColumn(ByteBufferUtil.bytes(".v"));
        a = view.getColumn(ByteBufferUtil.bytes("a"));
        b = view.getColumn(ByteBufferUtil.bytes("b"));
        l = view.getColumn(ByteBufferUtil.bytes("l"));
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(initialMode);
    }

    @Test
    public void testHasLiveData()
    {
        assertThat(row(LivenessInfo.create(1, NOW), DeletionTime.LIVE,
                       live(a, 1)).hasLiveData(NOW, REQUIRED)).isFalse();
        assertThat(row(LivenessInfo.create(1, NOW), DeletionTime.LIVE,
                       live(hiddenV, 1)).hasLiveData(NOW, REQUIRED)).isTrue();
        assertThat(row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(hiddenV, 1)).hasLiveData(NOW, REQUIRED)).isTrue();
        assertThat(row(LivenessInfo.create(1, NOW), DeletionTime.LIVE, tombstone(hiddenV, 2, NOW),
                       live(a, 1)).hasLiveData(NOW, REQUIRED)).isFalse();
        assertThat(row(LivenessInfo.create(1, NOW), DeletionTime.LIVE, expiring(hiddenV, 1, NOW - 10),
                       live(a, 1)).hasLiveData(NOW, REQUIRED)).isFalse();
        // the rows of a view whose hidden columns aren't required live through any live cell
        assertThat(row(LivenessInfo.EMPTY, DeletionTime.LIVE,
                       live(hiddenV, 1)).hasLiveData(NOW, RowPurger.PURGE_EMPTY_ROWS)).isTrue();
        // the view's metadata selects the rule of its required column
        assertThat(row(LivenessInfo.create(1, NOW), DeletionTime.LIVE,
                       live(a, 1)).hasLiveData(NOW, view.rowPurger())).isFalse();
    }

    @Test
    public void testPurge()
    {
        // nothing to purge: the row as it is, required cell or not
        for (StorageCompatibilityMode mode : MODES)
        {
            Row noDeletion = row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(a, 1));
            assertThat(purge(noDeletion, GC_BEFORE, mode)).isEqualTo(noDeletion);
            Row unpurgeable = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(a, 2, NOW - 10), live(b, 1));
            assertThat(purge(unpurgeable, GC_BEFORE, mode)).isEqualTo(unpurgeable);
            Row deleted = row(LivenessInfo.EMPTY, DeletionTime.build(3, NOW - 10), live(b, 4));
            assertThat(purge(deleted, GC_BEFORE, mode)).isEqualTo(deleted);
        }

        // with the required cell: kept without what is purgeable
        Row withRequired = row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(hiddenV, 1), tombstone(a, 2, NOW - 1000),
                               live(b, 1));
        for (StorageCompatibilityMode mode : MODES)
        {
            Row purged = purge(withRequired, GC_BEFORE, mode);
            assertThat(purged.getCell(a)).isNull();
            assertThat(purged.getCell(b)).isNotNull();
        }

        // the fragments a read repair writes without the required cell, once a purge changes them: DSE drops them
        // whole, NONE keeps them while they hold a deletion
        assertKeptOutsideDseModes(row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(a, 2, NOW - 10),
                                      expiring(b, 3, NOW - 5)),
                                  a);
        Row deleted = assertKeptOutsideDseModes(row(LivenessInfo.EMPTY, DeletionTime.build(3, NOW - 10),
                                                    expiring(b, 4, NOW - 5)),
                                                b);
        assertThat(deleted.deletion().isLive()).isFalse();
        Row complex = assertKeptOutsideDseModes(row(LivenessInfo.EMPTY, DeletionTime.LIVE,
                                                    DeletionTime.build(3, NOW - 10), expiring(b, 3, NOW - 5)),
                                                b);
        assertThat(((ComplexColumnData) complex.getColumnData(l)).complexDeletion().isLive()).isFalse();
        assertKeptOutsideDseModes(row(LivenessInfo.EMPTY, DeletionTime.LIVE, expiring(b, 3, NOW - 5)), b);
        // a live cell, and a cell that expired long enough ago to be purged: nothing tells the row is dead
        assertKeptOutsideDseModes(row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(a, 20), expiring(b, 1, NOW - 1000)),
                                  a);

        // an old view entry whose required tombstone is purged: dropped by both, unless a deletion is left
        Row oldEntry = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(hiddenV, 5, NOW - 1000), live(b, 1));
        assertThat(purge(oldEntry, GC_BEFORE, DSE)).isNull();
        assertThat(purge(oldEntry, GC_BEFORE, NONE)).isNull();
        assertKeptOutsideDseModes(row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(hiddenV, 5, NOW - 1000),
                                      tombstone(a, 50, NOW - 10)),
                                  a);
        // and keeps its required tombstone with it, so that a later purge of the other deletion drops the live cells
        // too
        Row oldEntryWithLiveCell = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(hiddenV, 5, NOW - 1000),
                                       tombstone(a, 50, NOW - 10), live(b, 1));
        Row kept = purge(oldEntryWithLiveCell, GC_BEFORE, NONE);
        assertThat(kept.getCell(hiddenV)).isNotNull();
        assertThat(purge(kept, (timestamp, localDeletionTime) -> localDeletionTime < NOW, NONE)).isNull();
        // a row deletion or a complex deletion keeps it too
        Row deletedEntry = row(LivenessInfo.EMPTY, DeletionTime.build(3, NOW - 10), tombstone(hiddenV, 5, NOW - 1000),
                               live(b, 4));
        assertThat(purge(deletedEntry, GC_BEFORE, NONE).getCell(hiddenV)).isNotNull();
        Row complexDeletedEntry = row(LivenessInfo.EMPTY, DeletionTime.LIVE, DeletionTime.build(3, NOW - 10),
                                      tombstone(hiddenV, 5, NOW - 1000), live(b, 4));
        assertThat(purge(complexDeletedEntry, GC_BEFORE, NONE).getCell(hiddenV)).isNotNull();
        // an expired row marker isn't a deletion
        Row expiredMarker = row(LivenessInfo.expiring(1, 10, NOW - 15), DeletionTime.LIVE,
                                tombstone(hiddenV, 5, NOW - 1000), live(b, 1));
        assertThat(purge(expiredMarker, GC_BEFORE, NONE)).isNull();

        // reads purge complete rows: rows without live data are dropped
        Row dead = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(hiddenV, 5, NOW - 10), live(a, 1));
        assertThat(purge(dead, DeletionPurger.PURGE_ALL, NONE)).isNull();
        Row withoutRequired = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(a, 2, NOW - 10), live(b, 1));
        assertThat(purge(withoutRequired, DeletionPurger.PURGE_ALL, NONE)).isNull();
        // a row without a live required cell and without deletion: dropped by reads in NONE, returned by DSE
        Row liveOnly = row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(a, 1));
        assertThat(purge(liveOnly, DeletionPurger.PURGE_ALL, NONE)).isNull();
        assertThat(purge(liveOnly, DeletionPurger.PURGE_ALL, DSE)).isEqualTo(liveOnly);
        Row live = row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(hiddenV, 1), live(a, 1));
        assertThat(purge(live, DeletionPurger.PURGE_ALL, NONE)).isEqualTo(live);
    }

    /**
     * Two required columns, one of them in the fragment.
     */
    @Test
    public void testPurgeTwoRequiredColumns()
    {
        RowPurger two = RowPurger.requiredColumns(2);
        ColumnMetadata w = twoRequired.getColumn(ByteBufferUtil.bytes(".w"));
        Row fragment = row(LivenessInfo.EMPTY, DeletionTime.LIVE, live(w, 1), tombstone(a, 2, NOW - 10),
                           expiring(b, 3, NOW - 5));
        assertThat(purge(fragment, GC_BEFORE, DSE, two)).isNull();
        assertThat(purge(fragment, GC_BEFORE, NONE, two).getCell(a).isTombstone()).isTrue();

        // one of the two required cells purged: dropped unless a deletion is left, which keeps the required tombstone
        Row oneRemoved = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(hiddenV, 5, NOW - 1000), live(w, 1),
                             live(a, 1));
        assertThat(purge(oneRemoved, GC_BEFORE, DSE, two)).isNull();
        assertThat(purge(oneRemoved, GC_BEFORE, NONE, two)).isNull();
        Row oneRemovedWithDeletion = row(LivenessInfo.EMPTY, DeletionTime.LIVE, tombstone(hiddenV, 5, NOW - 1000),
                                         live(w, 1), tombstone(a, 50, NOW - 10));
        assertThat(purge(oneRemovedWithDeletion, GC_BEFORE, DSE, two)).isNull();
        assertThat(purge(oneRemovedWithDeletion, GC_BEFORE, NONE, two).getCell(hiddenV)).isNotNull();
    }

    private static Row purge(Row row, DeletionPurger purger, StorageCompatibilityMode mode)
    {
        return purge(row, purger, mode, REQUIRED);
    }

    private static Row purge(Row row, DeletionPurger purger, StorageCompatibilityMode mode, RowPurger rowPurger)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        return row.purge(purger, NOW, rowPurger);
    }

    private Row assertKeptOutsideDseModes(Row row, ColumnMetadata kept)
    {
        assertThat(purge(row, GC_BEFORE, DSE)).isNull();
        Row upgrading = purge(row, GC_BEFORE, StorageCompatibilityMode.UPGRADING);
        assertThat(upgrading).isNotNull();
        assertThat(upgrading.getColumnData(kept)).isNotNull();
        Row purged = purge(row, GC_BEFORE, NONE);
        assertThat(purged).isNotNull();
        assertThat(purged.getColumnData(kept)).isNotNull();
        return purged;
    }

    private Row row(LivenessInfo liveness, DeletionTime deletion, Cell<?>... cells)
    {
        return row(liveness, deletion, DeletionTime.LIVE, cells);
    }

    private Row row(LivenessInfo liveness, DeletionTime deletion, DeletionTime listDeletion, Cell<?>... cells)
    {
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        builder.addPrimaryKeyLivenessInfo(liveness);
        if (!deletion.isLive())
            builder.addRowDeletion(Row.Deletion.regular(deletion));
        if (!listDeletion.isLive())
            builder.addComplexDeletion(l, listDeletion);
        for (Cell<?> cell : cells)
            builder.addCell(cell);
        return wrap.apply(builder.build());
    }

    private static Cell<?> live(ColumnMetadata column, long timestamp)
    {
        return BufferCell.live(column, timestamp,
                               column.isHidden() ? ByteBufferUtil.EMPTY_BYTE_BUFFER : ByteBufferUtil.bytes(1));
    }

    private static Cell<?> tombstone(ColumnMetadata column, long timestamp, long localDeletionTime)
    {
        return BufferCell.tombstone(column, timestamp, localDeletionTime);
    }

    // expired at localDeletionTime
    private static Cell<?> expiring(ColumnMetadata column, long timestamp, long localDeletionTime)
    {
        return new BufferCell(column, timestamp, 10, localDeletionTime,
                              column.isHidden() ? ByteBufferUtil.EMPTY_BYTE_BUFFER : ByteBufferUtil.bytes(1), null);
    }
}
