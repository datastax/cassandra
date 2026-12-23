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
package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.assertj.core.api.Assertions;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;

/**
 * Restrictions with an empty bound or element on a non-literal index, whose empty values aren't indexed (see
 * CASSANDRA-20313 and {@link EmptyValuesTest}). The index refuses an equality, IN, {@code <=}, CONTAINS or CONTAINS KEY
 * on an empty value, and returns for the other restrictions what filtering without the index returns, except the rows
 * holding an empty value, which it can't find; the tests restrict the indexed column alone, as such a row can still be
 * found through another restriction.
 */
public class EmptyBoundsTest extends SAITester.Versioned
{
    /** The versions before and after row-aware indexes, which serve != and NOT CONTAINS differently. */
    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.AA }, new Object[]{ Version.LATEST });
    }

    @Test
    public void testEmptyBounds()
    {
        // the second value of each type is its smallest non-empty value where it has one
        checkEmptyBounds("int", "blobAsInt", "-2147483648", "2");
        checkEmptyBounds("varint", "blobAsVarint", "-1", "2");
        checkEmptyBounds("decimal", "blobAsDecimal", "-1", "2");
        checkEmptyBounds("uuid", "blobAsUuid", "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002");
        checkEmptyBounds("inet", "blobAsInet", "'0.0.0.0'", "'10.0.0.2'");
    }

    private void checkEmptyBounds(String type, String blobAs, String x, String y)
    {
        String empty = blobAs + "(0x)";
        List<String> schemas = new ArrayList<>();
        schemas.add("CREATE TABLE %s (pk int, ck int, v " + type + ", u " + type + ", PRIMARY KEY (pk, ck))");
        schemas.add("CREATE TABLE %s (pk int, v " + type + ", ck int, u " + type + ", PRIMARY KEY (pk, v, ck)) " +
                    "WITH CLUSTERING ORDER BY (v DESC, ck ASC)");
        schemas.add("CREATE TABLE %s (pk int, ck int, v " + type + " static, u " + type + " static, PRIMARY KEY (pk, ck))");

        List<String> queries = new ArrayList<>();
        queries.add("%c = " + empty);
        queries.add("%c IN (" + empty + ", " + y + ')');
        for (String op : new String[]{ "!=", "<", "<=", ">", ">=" })
            queries.add("%c " + op + ' ' + empty);
        queries.add("%c NOT IN (" + empty + ", " + y + ')');
        queries.add("%c > " + empty + " AND %c <= " + y);
        queries.add("%c >= " + empty + " AND %c < " + y);
        queries.add("%c > " + x + " AND %c < " + empty);

        for (String schema : schemas)
        {
            createTable(schema);
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            insert(schema, empty, 0);
            insert(schema, x, 1);
            insert(schema, y, 2);
            Set<Integer> unindexedRows = Set.of(0, 3);

            assertMatchesFiltering(schema, "memtable", queries, unindexedRows, empty);
            flush();
            insert(schema, empty, 3);
            insert(schema, x, 4);
            flush();
            assertMatchesFiltering(schema, "sstables", queries, unindexedRows, empty);
            compact();
            assertMatchesFiltering(schema, "compacted", queries, unindexedRows, empty);
        }
    }

    /** The ordered scan of an index restricted by an empty bound returns the indexed values of the rewritten range. */
    @Test
    public void testOrderByWithEmptyBound() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, v) VALUES (0, blobAsInt(0x))");
        execute("INSERT INTO %s (pk, v) VALUES (1, -5)");
        execute("INSERT INTO %s (pk, v) VALUES (2, 0)");
        execute("INSERT INTO %s (pk, v) VALUES (3, 3)");
        execute("INSERT INTO %s (pk, v) VALUES (4, 7)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk FROM %s WHERE v > blobAsInt(0x) ORDER BY v LIMIT 2"), row(1), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE v > blobAsInt(0x) ORDER BY v DESC LIMIT 2"), row(4), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE v > blobAsInt(0x) AND v <= 3 ORDER BY v DESC LIMIT 2"), row(3), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE v >= -5 AND v < blobAsInt(0x) ORDER BY v LIMIT 2"));
        });
    }

    /**
     * Collections of non-literal elements holding empty elements. CONTAINS and CONTAINS KEY of an empty element are
     * refused, and NOT CONTAINS of an empty element returns what filtering without the index returns.
     */
    @Test
    public void testEmptyElements()
    {
        checkEmptyElements("inet", "blobAsInet", "'10.0.0.1'");
    }
    private void checkEmptyElements(String type, String blobAs, String x)
    {
        String empty = blobAs + "(0x)";
        // collection type, literal of a collection holding %s, index target, operator
        String[][] layouts = { { "list<" + type + '>', "[%s]", "v", "CONTAINS" },
                               { "set<" + type + '>', "{%s}", "v", "CONTAINS" },
                               { "map<" + type + ", int>", "{%s: 1}", "KEYS(v)", "CONTAINS KEY" },
                               { "map<int, " + type + '>', "{1: %s}", "VALUES(v)", "CONTAINS" } };
        for (String[] layout : layouts)
        {
            createTable("CREATE TABLE %s (pk int, ck int, v " + layout[0] + ", u " + layout[0] + ", PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(" + layout[2] + ") USING 'StorageAttachedIndex'");
            String insert = "INSERT INTO %%s (pk, ck, v, u) VALUES (?, 0, %1$s, %1$s)";
            execute(String.format(insert, String.format(layout[1], empty)), 0);
            execute(String.format(insert, String.format(layout[1], x)), 1);
            if (!layout[0].startsWith("map"))
                execute(String.format(insert, String.format(layout[1], empty + ", " + x)), 2);
            execute("INSERT INTO %s (pk, ck) VALUES (3, 0)");
            // the rows whose collection holds no indexed element
            Set<Integer> unindexedRows = Set.of(0, 4);

            List<String> queries = new ArrayList<>();
            for (String element : new String[]{ empty, x })
            {
                queries.add("%c " + layout[3] + ' ' + element);
                queries.add("%c NOT " + layout[3] + ' ' + element);
            }

            assertMatchesFiltering(layout[0], "memtable", queries, unindexedRows, empty);
            flush();
            execute(String.format(insert, String.format(layout[1], empty)), 4);
            flush();
            assertMatchesFiltering(layout[0], "sstables", queries, unindexedRows, empty);
            compact();
            assertMatchesFiltering(layout[0], "compacted", queries, unindexedRows, empty);
        }
    }

    /**
     * Checks that each query (with %c standing for the column) on the indexed column v returns the rows that it returns
     * on the unindexed column u, except the rows without any indexed value, which the index can't find. An equality,
     * IN, {@code <=}, CONTAINS or CONTAINS KEY on an empty value is refused, and returns what filtering returns without
     * the index, and a NOT CONTAINS returns all the rows that filtering returns.
     */
    private void assertMatchesFiltering(String schema, String phase, List<String> queries, Set<Integer> unindexedRows, String empty)
    {
        for (String query : queries)
        {
            Set<String> expected = rows("SELECT * FROM %s WHERE " + query.replace("%c", "u") + " ALLOW FILTERING");
            String indexed = "SELECT * FROM %s WHERE " + query.replace("%c", "v") + " ALLOW FILTERING";
            if (query.matches("%c (= |<= |IN \\(|CONTAINS |CONTAINS KEY )" + Pattern.quote(empty) + ".*"))
            {
                Assertions.assertThatThrownBy(() -> execute(indexed))
                          .isInstanceOf(InvalidRequestException.class)
                          .hasMessage(String.format(IndexContext.UNINDEXED_EMPTY_VALUE_ERROR_MESSAGE, currentIndex(), "v", ColumnIdentifier.maybeQuote(currentIndex())));
                Assertions.assertThat(rows(indexed + " WITH excluded_indexes = {" + currentIndex() + '}'))
                          .describedAs("%s, %s, %s: %s", version, schema, phase, query.replace("%c", "v"))
                          .isEqualTo(expected);
                continue;
            }
            if (!query.contains("NOT CONTAINS"))
                expected.removeIf(row -> unindexedRows.contains(Integer.valueOf(row.substring(0, row.indexOf(':')))));
            Set<String> actual = rows(indexed);
            Assertions.assertThat(actual)
                      .describedAs("%s, %s, %s: %s", version, schema, phase, query.replace("%c", "v"))
                      .isEqualTo(expected);
        }
    }

    /** Inserts a row whose unindexed column u holds the same value as the indexed column v. */
    private void insert(String schema, String value, int pk)
    {
        execute(String.format("INSERT INTO %%s (pk, ck, v, u) VALUES (?, 0, %1$s, %1$s)", value), pk);
        // a static column is shared by several rows of its partition
        if (schema.contains(" static"))
            execute("INSERT INTO %s (pk, ck) VALUES (?, 1)", pk);
    }

    /** @return the primary keys of the rows of the query, as pk:ck */
    private Set<String> rows(String query)
    {
        Set<String> keys = new TreeSet<>();
        for (UntypedResultSet.Row row : execute(query))
            keys.add(row.getInt("pk") + ":" + row.getInt("ck"));
        return keys;
    }
}
