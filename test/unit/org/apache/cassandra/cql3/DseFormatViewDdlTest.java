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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * ALTER TABLE of a base table with views in DSE's format follows DSE's rules: a new regular column gets a hidden column
 * in the views whose rows any live cell keeps live, and a column none of them needs for the liveness of their rows can
 * be dropped, from them too.
 */
public class DseFormatViewDdlTest extends ViewAbstractTest
{
    @Test
    public void testAddColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, PRIMARY KEY (k, c))");
        String all = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s " +
                                "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        String keyOnly = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s " +
                                    "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        String keyed = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v FROM %s WHERE k IS NOT NULL AND c " +
                                  "IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)");
        String mainlineKeyOnly = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL " +
                                            "AND c IS NOT NULL PRIMARY KEY (c, k)");
        for (String view : new String[]{ all, keyOnly, keyed })
            DseFormatViews.toDseFormat(KEYSPACE, view);
        execute("INSERT INTO %s (k, c, v, a) VALUES (1, 1, 1, 1)");

        execute("ALTER TABLE %s ADD n int");
        execute("ALTER TABLE %s ADD s int STATIC");
        assertThat(columns(all)).containsExactlyInAnyOrder("c", "k", "v", "a", "n");
        assertThat(columns(keyOnly)).containsExactlyInAnyOrder("c", "k", ".v hidden", ".a hidden", ".n hidden");
        assertThat(columns(keyed)).containsExactlyInAnyOrder("v", "k", "c", ".v hidden required");
        assertThat(columns(mainlineKeyOnly)).containsExactlyInAnyOrder("c", "k");
        assertThat(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).views.getNullable(keyOnly))
        .isEqualTo(Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable(keyOnly));

        // a base row live only through the new column keeps its row in the view
        execute("UPDATE %s SET n = 2 WHERE k = 2 AND c = 2");
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + keyOnly + " WHERE c = 2"), row(2, 2));
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + mainlineKeyOnly + " WHERE c = 2"), row(2, 2));

        assertInvalidMessage("materialized view " + keyOnly + " has a hidden column of that name",
                             "ALTER TABLE %s ADD \".a\" int");
        assertInvalidMessage("materialized view " + keyOnly + " has a hidden column of that name",
                             "ALTER TABLE %s ADD (x int, \".x\" int)");
        execute("ALTER TABLE %s ADD \".y\" int");
        assertInvalidMessage("the hidden column .y of materialized view " + keyOnly +
                             " would have the name of a base column",
                             "ALTER TABLE %s ADD y int");
        // keyOnly and keyed both have the hidden column .v
        assertInvalidMessage("has a hidden column with that name", "ALTER TABLE %s RENAME c TO \".v\"");

        // the view's hidden column is dropped and recorded with its base column, once only views in DSE's format are
        // left
        dropView(mainlineKeyOnly);
        execute("ALTER TABLE %s DROP n");
        assertThat(columns(keyOnly)).containsExactlyInAnyOrder("c", "k", ".v hidden", ".a hidden", "..y hidden");
        assertInvalidMessage("incompatible with previously dropped column 'n'", "ALTER TABLE %s ADD n text");
        execute("ALTER TABLE %s ADD n int");
        assertThat(columns(keyOnly)).containsExactlyInAnyOrder("c", "k", ".v hidden", ".a hidden", "..y hidden",
                                                               ".n hidden");
    }

    @Test
    public void testDropColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, x int, PRIMARY KEY (k, c))");
        String sub = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, a FROM %s " +
                                "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        String selected = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, a, x FROM %s WHERE k IS NOT NULL " +
                                     "AND c IS NOT NULL PRIMARY KEY (c, k)");
        for (String view : new String[]{ sub, selected })
            DseFormatViews.toDseFormat(KEYSPACE, view);
        execute("INSERT INTO %s (k, c, v, a, b, x) VALUES (1, 1, 1, 1, 1, 1)");
        execute("UPDATE %s SET b = 2 WHERE k = 2 AND c = 2");
        flush(KEYSPACE, sub);

        String filtered;
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            filtered = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s " +
                                  "WHERE k IS NOT NULL AND c IS NOT NULL AND v = 1 PRIMARY KEY (c, k)");
        }
        DseFormatViews.toDseFormat(KEYSPACE, filtered);
        assertInvalidMessage("Cannot drop column v from base table " + currentTable() +
                             " because it is required on materialized view " + filtered,
                             "ALTER TABLE %s DROP v");

        execute("ALTER TABLE %s DROP b");
        execute("ALTER TABLE %s DROP x");
        assertThat(columns(sub)).containsExactlyInAnyOrder("c", "k", "a", ".v hidden");
        assertThat(columns(selected)).containsExactlyInAnyOrder("c", "k", "a", ".v hidden");
        assertThat(dropped(sub)).containsExactlyInAnyOrder(".b", ".x");
        assertThat(dropped(selected)).containsExactlyInAnyOrder(".b", "x");
        // the base table and its views record one drop time
        ByteBuffer x = ByteBufferUtil.bytes("x");
        long dropTime = Schema.instance.getTableMetadata(KEYSPACE, currentTable()).droppedColumns.get(x).droppedTime;
        TableMetadata selectedMetadata = Schema.instance.getTableMetadata(KEYSPACE, selected);
        assertThat(selectedMetadata.droppedColumns.get(x).droppedTime).isEqualTo(dropTime);
        TableMetadata reloaded = SchemaKeyspace.fetchNonSystemKeyspaces()
                                               .getNullable(KEYSPACE).views.getNullable(selected).metadata;
        assertThat(reloaded.columns()).containsExactlyInAnyOrderElementsOf(selectedMetadata.columns());
        assertThat(reloaded.droppedColumns.keySet()).isEqualTo(selectedMetadata.droppedColumns.keySet());

        // the view row live only through the dropped column goes with it, before and after a compaction
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + sub), row(1, 1, 1));
        compact(KEYSPACE, sub);
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + sub), row(1, 1, 1));

        createTable("CREATE TABLE %s (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))");
        String keyed = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v FROM %s WHERE k IS NOT NULL AND c " +
                                  "IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)");
        DseFormatViews.toDseFormat(KEYSPACE, keyed);
        assertInvalidMessage("Cannot drop column v from base table " + currentTable() +
                             " because it is required on materialized view " + keyed,
                             "ALTER TABLE %s DROP v");
        execute("ALTER TABLE %s DROP b");
        String mainline = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL AND c " +
                                     "IS NOT NULL PRIMARY KEY (c, k)");
        assertInvalidMessage("Cannot drop column a on base table " + currentTable() + " with materialized views",
                             "ALTER TABLE %s DROP a");
        dropView(mainline);

        // a column the filter of a view names, which it doesn't need for liveness, isn't dropped; the base takes writes
        createTable("CREATE TABLE %s (k int, c int, a int, PRIMARY KEY (k, c))");
        String notNull;
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            notNull = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s " +
                                 "WHERE k IS NOT NULL AND c IS NOT NULL AND a IS NOT NULL PRIMARY KEY (c, k)");
        }
        DseFormatViews.toDseFormat(KEYSPACE, notNull);
        assertInvalidMessage("Cannot drop column a from base table " + currentTable() +
                             " because the filter of materialized view " + notNull + " names it",
                             "ALTER TABLE %s DROP a");
        execute("INSERT INTO %s (k, c, a) VALUES (1, 1, 1)");
        waitForViewMutations();
        assertRows(execute("SELECT k, c FROM " + KEYSPACE + '.' + notNull), row(1, 1));
    }

    /**
     * ALTER TYPE of a user type a hidden column has gives the hidden column the new type, which the stored schema
     * keeps, and the view takes base writes with the new field.
     */
    @Test
    public void testAlterType() throws Throwable
    {
        String type = createType("CREATE TYPE %s (street text)");
        createTable("CREATE TABLE %s (k int, c int, u frozen<" + type + ">, PRIMARY KEY (k, c))");
        String keyOnly = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s " +
                                    "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, keyOnly);

        execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD zip int");
        execute("UPDATE %s SET u = {street: 'a', zip: 1} WHERE k = 1 AND c = 1");
        waitForViewMutations();
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + keyOnly), row(1, 1));
        TableMetadata view = Schema.instance.getTableMetadata(KEYSPACE, keyOnly);
        assertThat(((UserType) view.getColumn(ColumnIdentifier.getInterned(".u", true)).type).size()).isEqualTo(2);
        assertThat(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).views.getNullable(keyOnly).metadata)
            .isEqualTo(view);
    }

    private static List<String> columns(String view)
    {
        List<String> columns = new ArrayList<>();
        for (ColumnMetadata column : Schema.instance.getTableMetadata(KEYSPACE, view).columns())
            columns.add(column.name +
                        (column.isHidden() ? " hidden" : "") +
                        (column.isRequiredForLiveness() ? " required" : ""));
        return columns;
    }

    private static List<String> dropped(String view)
    {
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, view);
        List<String> dropped = new ArrayList<>();
        metadata.droppedColumns.values().forEach(column -> dropped.add(column.column.name.toString()));
        return dropped;
    }
}
