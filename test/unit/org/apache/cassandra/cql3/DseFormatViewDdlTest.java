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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ALTER TABLE of a base table with views in DSE's format follows DSE's rules: a new regular column gets a hidden column
 * in the views whose rows any live cell keeps live.
 */
public class DseFormatViewDdlTest extends ViewAbstractTest
{
    @Test
    public void testAddColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, a int, PRIMARY KEY (k, c))");
        String all = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        String keyOnly = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        String keyed = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c, v FROM %s WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)");
        String mainlineKeyOnly = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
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

        assertInvalidMessage("materialized view " + keyOnly + " has a hidden column of that name", "ALTER TABLE %s ADD \".a\" int");
        assertInvalidMessage("materialized view " + keyOnly + " has a hidden column of that name", "ALTER TABLE %s ADD (x int, \".x\" int)");
        execute("ALTER TABLE %s ADD \".y\" int");
        assertInvalidMessage("the hidden column .y of materialized view " + keyOnly + " would have the name of a base column", "ALTER TABLE %s ADD y int");
        // keyOnly and keyed both have the hidden column .v
        assertInvalidMessage("has a hidden column with that name", "ALTER TABLE %s RENAME c TO \".v\"");
    }

    /**
     * ALTER TYPE of a user type a hidden column has gives the hidden column the new type, which the stored schema keeps,
     * and the view takes base writes with the new field.
     */
    @Test
    public void testAlterType() throws Throwable
    {
        String type = createType("CREATE TYPE %s (street text)");
        createTable("CREATE TABLE %s (k int, c int, u frozen<" + type + ">, PRIMARY KEY (k, c))");
        String keyOnly = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, c FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        DseFormatViews.toDseFormat(KEYSPACE, keyOnly);

        execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD zip int");
        execute("UPDATE %s SET u = {street: 'a', zip: 1} WHERE k = 1 AND c = 1");
        waitForViewMutations();
        assertRows(execute("SELECT * FROM " + KEYSPACE + '.' + keyOnly), row(1, 1));
        TableMetadata view = Schema.instance.getTableMetadata(KEYSPACE, keyOnly);
        assertThat(((UserType) view.getColumn(ColumnIdentifier.getInterned(".u", true)).type).size()).isEqualTo(2);
        assertThat(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).views.getNullable(keyOnly).metadata).isEqualTo(view);
    }

    private static List<String> columns(String view)
    {
        List<String> columns = new ArrayList<>();
        for (ColumnMetadata column : Schema.instance.getTableMetadata(KEYSPACE, view).columns())
            columns.add(column.name + (column.isHidden() ? " hidden" : "") + (column.isRequiredForLiveness() ? " required" : ""));
        return columns;
    }
}
