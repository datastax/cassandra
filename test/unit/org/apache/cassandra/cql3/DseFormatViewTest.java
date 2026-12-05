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

import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CQL doesn't show the hidden columns of a view in DSE's format, and the reads of its rows query its hidden and required
 * columns, as DSE does.
 */
public class DseFormatViewTest extends ViewAbstractTest
{
    @Test
    public void testHiddenColumnsNotInCql() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, view).getColumn(ColumnIdentifier.getInterned(".v", true)).isHidden()).isTrue();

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
        assertThat(create).contains("AS\n    SELECT c, k\n    FROM " + KEYSPACE + '.' + currentTable() + "\n    WHERE k IS NOT NULL AND c IS NOT NULL\n")
                          .doesNotContain("\".");
    }

    /**
     * A row of a view in DSE's format with live cells and without its required cell, as a read repair writes it, once
     * the rest of its row is gone: reads outside the DSE modes leave it out; DSE, and this release in a DSE mode, return
     * it.
     */
    @Test
    public void testRowWithoutRequiredCell() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v, a, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v)");
        DseFormatViews.toDseFormat(KEYSPACE, view);
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, view);
        Row.Builder fragment = BTreeRow.unsortedBuilder();
        fragment.newRow(Clustering.make(Int32Type.instance.decompose(1), Int32Type.instance.decompose(1)));
        fragment.addCell(BufferCell.live(metadata.getColumn(ColumnIdentifier.getInterned("a", false)), FBUtilities.timestampMicros(), Int32Type.instance.decompose(2)));
        new Mutation(PartitionUpdate.singleRowUpdate(metadata, metadata.partitioner.decorateKey(Int32Type.instance.decompose(1)), fragment.build())).apply();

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
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, b FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (k, c)");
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
            row.addCell(c == 2 ? BufferCell.live(a, timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER) : BufferCell.tombstone(a, timestamp, FBUtilities.nowInSeconds()));
            row.addCell(BufferCell.live(metadata.getColumn(ColumnIdentifier.getInterned("b", false)), timestamp, Int32Type.instance.decompose(c)));
            new Mutation(PartitionUpdate.singleRowUpdate(metadata, metadata.partitioner.decorateKey(Int32Type.instance.decompose(1)), row.build())).apply();
        }

        assertRows(execute("SELECT b FROM " + KEYSPACE + '.' + view), row(2));
        assertRows(execute("SELECT k, c FROM " + KEYSPACE + '.' + view), row(1, 2));
        assertRows(execute("SELECT COUNT(*) FROM " + KEYSPACE + '.' + view), row(1L));
        assertRows(execute("SELECT b FROM " + KEYSPACE + '.' + view + " LIMIT 1"), row(2));
    }
}
