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

import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.schema.Schema;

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
}
