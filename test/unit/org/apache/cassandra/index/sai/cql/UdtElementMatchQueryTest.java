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
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.ElementMatchRelation;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.SingleColumnRelation;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestFailureException;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.v1.V1OnDiskFormat;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code CONTAINS (...)} groups (HCD-653, phase P4): {@code addrs CONTAINS (city = 'Rome' AND zip = 100)}
 * selects the rows where a single element of a collection of UDTs or tuples satisfies all the conditions of the group,
 * and {@code addrs NOT CONTAINS (...)} the rows where no element does, including the rows without elements.
 * The AND-ed groups are independent: each may be satisfied by a different element. Outside the groups, the fields of
 * the elements can't be restricted.
 * <p>
 * The indexes serve a group through its positive conditions, each on "some element", a superset of the rows
 * satisfying it (the candidates), then the candidate rows are filtered element by element. Every query on the indexed
 * table is also run with {@code ALLOW FILTERING} on a twin table without any index, which must give the same rows.
 * The tests are run on frozen and on non-frozen collections, with the data in the memtables, after a flush and after
 * a compaction. The DSE Search reference results ({@code solr_query} with the tuple parser) are given next to the
 * CQL queries.
 */
@RunWith(Parameterized.class)
public class UdtElementMatchQueryTest extends SAITester
{
    @Parameterized.Parameter
    public boolean frozen;

    @Parameterized.Parameters(name = "frozen={0}")
    public static Collection<Object[]> data()
    {
        return Arrays.asList(new Object[]{ true }, new Object[]{ false });
    }

    /** The kinds of collections of UDTs and tuples. */
    private enum Kind
    {
        LIST, SET
    }

    private String geo;
    private String address;

    /** The twin table, without indexes, of the current (indexed) table. */
    private String plain;

    @BeforeClass
    public static void setUpNetwork()
    {
        // for the paging
        requireNetwork();
    }

    @Before
    public void createTypes()
    {
        geo = createType("CREATE TYPE %s (lat double, lon double)");
        address = createType("CREATE TYPE %s (street text, city text, zip int, loc frozen<" + geo + ">, tags frozen<set<text>>)");
    }

    /**
     * @return the CQL type of a collection of the given kind with the given (frozen) elements, frozen or not
     * depending on the test parameter
     */
    private String collection(Kind kind, String element)
    {
        String type;
        switch (kind)
        {
            case LIST:
                type = "list<" + element + '>';
                break;
            default:
                type = "set<" + element + '>';
                break;
        }
        return frozen ? "frozen<" + type + '>' : type;
    }

    /**
     * @return the CQL literal of a collection of the given kind with the given elements
     */
    private static String literal(Kind kind, String... elements)
    {
        StringBuilder builder = new StringBuilder(kind == Kind.LIST ? "[" : "{");
        for (int i = 0; i < elements.length; i++)
        {
            if (i > 0)
                builder.append(", ");
            builder.append(elements[i]);
        }
        return builder.append(kind == Kind.LIST ? "]" : "}").toString();
    }

    /**
     * Creates the twin tables: first the one without indexes, then the current one, which gets the indexes.
     */
    private void createTables(String schema)
    {
        plain = createTable(schema);
        createTable(schema);
    }

    private void index(String target)
    {
        index(target, "");
    }

    /**
     * Creates an index on the current table, named after the table and the target.
     */
    private void index(String target, String options)
    {
        String name = currentTable() + '_' + target.replaceAll("[^A-Za-z0-9]", "_") + "_idx";
        createIndex("CREATE INDEX " + name + " ON %s(" + target + ") USING 'sai'" + options);
    }

    /**
     * Executes a write on both tables. The query must not contain a '%' other than the table placeholder.
     */
    private void write(String query, Object... values)
    {
        execute(query, values);
        execute(query.replace("%s", KEYSPACE + '.' + plain), values);
    }

    private void flushBoth()
    {
        flush(KEYSPACE, currentTable(), plain);
    }

    private void compactBoth()
    {
        compact(KEYSPACE, currentTable(), plain);
    }

    /**
     * Runs the checks with the data in the memtables, then after a flush, then after a compaction.
     */
    private void inAllStates(CheckedFunction check) throws Throwable
    {
        beforeAndAfterFlush(() -> {
            flush(KEYSPACE, plain);
            check.apply();
        });
        compactBoth();
        check.apply();
    }

    /**
     * Checks that a query on the indexed table returns the rows with the given ids, without ALLOW FILTERING if it
     * isn't in the query (it's served by the indexes), and that the same query with ALLOW FILTERING on the table
     * without indexes returns the same rows.
     */
    private void assertIds(String where, Object... ids)
    {
        assertIdsBound(where, new Object[0], ids);
    }

    private void assertIdsBound(String where, Object[] values, Object... ids)
    {
        assertIndexedIdsBound(where, values, ids);
        assertFilteredIds(where, values, ids);
    }

    /**
     * Checks the query on the indexed table only, for the queries that only an index can serve (LIKE, analyzers).
     */
    private void assertIndexedIds(String where, Object... ids)
    {
        assertIndexedIdsBound(where, new Object[0], ids);
    }

    private void assertIndexedIdsBound(String where, Object[] values, Object... ids)
    {
        assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE " + where, values), rows(ids));
    }

    private void assertFilteredIds(String where, Object[] values, Object... ids)
    {
        assertRowsIgnoringOrder(execute(filtered("SELECT id FROM " + KEYSPACE + '.' + plain + " WHERE " + where), values), rows(ids));
    }

    /**
     * @return the query with ALLOW FILTERING
     */
    private static String filtered(String query)
    {
        return query.contains("ALLOW FILTERING") ? query : query + " ALLOW FILTERING";
    }

    private static Object[][] rows(Object... ids)
    {
        Object[][] rows = new Object[ids.length][];
        for (int i = 0; i < ids.length; i++)
            rows[i] = row(ids[i]);
        return rows;
    }

    private static List<Integer> ids(UntypedResultSet result)
    {
        List<Integer> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            ids.add(row.getInt("id"));
        return ids;
    }

    /**
     * Checks a query with the page sizes 1 and 2 and with a LIMIT: the same rows as without paging, on the indexed
     * table and on the twin table with ALLOW FILTERING.
     */
    private void assertPaging(String where)
    {
        List<Integer> expected = ids(execute("SELECT id FROM %s WHERE " + where));
        assertThat(expected).as(where).isNotEmpty();
        assertThat(ids(execute(filtered("SELECT id FROM " + KEYSPACE + '.' + plain + " WHERE " + where)))).as(where)
                                                                                                         .containsExactlyInAnyOrderElementsOf(expected);
        boolean allowFiltering = where.endsWith("ALLOW FILTERING");
        String restrictions = allowFiltering ? where.substring(0, where.length() - "ALLOW FILTERING".length()) : where;
        for (int pageSize : new int[]{ 1, 2 })
        {
            List<Integer> paged = netIds("SELECT id FROM %s WHERE " + where, pageSize);
            assertThat(paged).as(where + " with page size " + pageSize).containsExactlyInAnyOrderElementsOf(expected);
            List<Integer> limited = netIds("SELECT id FROM %s WHERE " + restrictions + " LIMIT 1" + (allowFiltering ? " ALLOW FILTERING" : ""), pageSize);
            assertThat(limited).as(where + " with LIMIT and page size " + pageSize).hasSize(1);
            assertThat(expected).containsAll(limited);
        }
    }

    private List<Integer> netIds(String query, int pageSize)
    {
        return executeNetWithPaging(query, pageSize).all().stream().map(row -> row.getInt("id")).collect(Collectors.toList());
    }

    private static final String ROME = "{street: 'a', city: 'Rome', zip: 200, loc: {lat: 1.0, lon: 0.5}, tags: {'x', 'y'}}";
    private static final String MILAN = "{street: 'b', city: 'Milan', zip: 100, loc: {lat: 3.0}, tags: {'z'}}";
    private static final String ROME2 = "{street: 'bc', city: 'Rome', zip: 100, loc: {lat: 5.0}, tags: {'y'}}";
    private static final String NO_CITY = "{street: 'd', zip: 300}";

    /**
     * Inserts the u_list rows of the DSE Search reference run: 1 = [{Rome, 200, lat 1}, {Milan, 100, lat 3}],
     * 2 = [{Rome, 100, lat 5}], plus an empty collection (3), no collection (4) and an element without city (5).
     */
    private void insertAddresses(Kind kind)
    {
        write("INSERT INTO %s (id, addrs) VALUES (1, " + literal(kind, ROME, MILAN) + ')');
        write("INSERT INTO %s (id, addrs) VALUES (2, " + literal(kind, ROME2) + ')');
        write("INSERT INTO %s (id, addrs) VALUES (3, " + literal(kind) + ')');
        write("INSERT INTO %s (id) VALUES (4)");
        write("INSERT INTO %s (id, addrs) VALUES (5, " + literal(kind, NO_CITY) + ')');
    }

    @Test
    public void testListOfUDTs() throws Throwable
    {
        testCollectionOfUDTs(Kind.LIST);
    }

    @Test
    public void testSetOfUDTs() throws Throwable
    {
        testCollectionOfUDTs(Kind.SET);
    }

    /**
     * The u_list queries of the DSE Search reference run, where the AND inside one tuple query is on the same element,
     * on a collection of the given kind.
     */
    private void testCollectionOfUDTs(Kind kind) throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(kind, "frozen<" + address + '>') + ')');
        index("addrs.city");
        index("values(addrs).zip");
        index("addrs.loc.lat");
        index("addrs.tags");
        index("addrs.street");
        insertAddresses(kind);

        inAllStates(() -> {
            // the same element
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100)", 2);           // {!tuple}addrs.city:Rome AND addrs.zip:100
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 200)", 1);
            assertIds("addrs CONTAINS (city = 'Milan' AND zip = 200)");
            assertIds("addrs CONTAINS (city = 'Rome')", 1, 2);                      // {!tuple}addrs.city:Rome
            assertIds("addrs CONTAINS (zip > 150 AND zip < 150)");
            assertIds("addrs CONTAINS (zip >= 150 AND zip < 250)", 1);
            assertIds("addrs CONTAINS (tags CONTAINS 'y' AND zip = 100)", 2);
            assertIds("addrs CONTAINS (tags CONTAINS 'z' AND city = 'Rome')");
            assertIds("addrs CONTAINS (city IN ('Milan', 'Turin') AND zip = 100)", 1);
            assertIds("addrs CONTAINS (\"city\" = 'Rome' AND zip = 100)", 2);
            assertIndexedIds("addrs CONTAINS (city = 'Rome' AND street LIKE 'b%%')", 2);
            assertIndexedIds("addrs CONTAINS (street LIKE 'b%%' AND zip = 200)");
            // cross-level: DSE {!tuple}addrs.zip:200 AND addrs.loc.lat:1.0 matches nothing, but row 1 has the element
            assertIds("addrs CONTAINS (zip = 200 AND loc.lat = 1.0)", 1);
            assertIds("addrs CONTAINS (zip = 100 AND loc.lat > 4)", 2);
            assertIds("addrs CONTAINS (city = 'Milan' AND loc.lat > 4)");

            // OR and negations inside the element
            assertIds("addrs CONTAINS (city = 'Rome' OR city = 'Milan')", 1, 2);    // {!tuple}addrs.city:Rome OR addrs.city:Milan
            assertIds("addrs CONTAINS (city = 'Milan' OR zip = 300)", 1, 5);
            assertIds("addrs CONTAINS (city = 'Rome' AND (zip >= 150 OR loc.lat > 4))", 1, 2);
            assertIds("addrs CONTAINS (city = 'Rome' AND (zip >= 150 OR loc.lat < 2) AND zip != 100)", 1);
            assertIds("addrs CONTAINS ((city = 'Rome' AND zip = 100) OR (city = 'Milan' AND loc.lat < 4))", 1, 2);
            assertIds("addrs CONTAINS (city = 'Rome' AND zip != 100)", 1);           // {!tuple}addrs.city:Rome AND NOT addrs.zip:100
            assertIds("addrs CONTAINS (city = 'Rome' AND zip NOT IN (100, 300))", 1);
            assertIds("addrs CONTAINS (zip = 100 AND city NOT IN ('Milan'))", 2);
            assertIds("addrs CONTAINS (zip = 100 AND tags NOT CONTAINS 'y')", 1);
            // the unset fields don't satisfy !=, as outside groups on single fields
            assertIds("addrs CONTAINS (zip = 300 AND city != 'Rome')");

            // the groups are independent from each other and from the relations outside them
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 200) AND addrs CONTAINS (city = 'Milan' AND zip = 100)", 1);
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100) AND addrs CONTAINS (city = 'Rome' AND zip = 200)");
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 200) AND addrs CONTAINS (zip = 100)", 1);
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100) AND addrs CONTAINS (city = 'Rome')", 2);
            assertIds("addrs CONTAINS (city = 'Rome') AND addrs CONTAINS (zip = 100)", 1, 2);  // {"q": "{!tuple}addrs.city:Rome", "fq": "{!tuple}addrs.zip:100"}
            // in disjunctions, with other restrictions
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100) OR addrs CONTAINS (zip = 300)", 2, 5);
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100) OR addrs CONTAINS (city = 'Milan' AND zip = 100)", 1, 2);
            assertIds("(addrs CONTAINS (city = 'Rome' AND zip = 200) OR addrs CONTAINS (zip = 300)) AND addrs CONTAINS (tags CONTAINS 'x')", 1);
            assertIds("id = 1 AND addrs CONTAINS (city = 'Rome' AND zip = 200)", 1);  // id:1 AND {!tuple}addrs.city:Rome
            assertIds("id = 2 AND addrs CONTAINS (city = 'Rome' AND zip = 200)");

            // no element: the rows without elements are included (-{!tuple}(...))
            assertIds("addrs NOT CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING", 1, 3, 4, 5);
            assertIds("addrs NOT CONTAINS (city = 'Rome' AND zip = 200) ALLOW FILTERING", 2, 3, 4, 5);
            assertIds("addrs NOT CONTAINS (city = 'Rome' OR city = 'Milan') ALLOW FILTERING", 3, 4, 5);
            assertIds("addrs NOT CONTAINS (zip >= 100) ALLOW FILTERING", 3, 4);
            assertIds("addrs NOT CONTAINS (city = 'Rome' AND zip != 100) ALLOW FILTERING", 2, 3, 4, 5);
            // with a single =, IN or CONTAINS, it's the negation of that relation on the field (!=, NOT IN,
            // NOT CONTAINS), served by the index ("no element matches")
            assertIds("addrs NOT CONTAINS (city = 'Rome')", 3, 4, 5);
            assertIds("addrs NOT CONTAINS (zip = 100)", 3, 4, 5);
            assertIds("addrs NOT CONTAINS (city = 'Turin')", 1, 2, 3, 4, 5);
            assertIds("addrs NOT CONTAINS (zip IN (200, 300))", 2, 3, 4);
            assertIds("addrs NOT CONTAINS (zip IN (1, 2))", 1, 2, 3, 4, 5);
            assertIds("addrs NOT CONTAINS (city IN ('Milan', 'Rome'))", 3, 4, 5);
            assertIds("addrs NOT CONTAINS (tags CONTAINS 'y')", 3, 4, 5);
            assertIds("addrs NOT CONTAINS (tags CONTAINS 'z')", 2, 3, 4, 5);
            // with other restrictions served by the indexes
            assertIds("addrs CONTAINS (zip = 300) AND addrs NOT CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING", 5);
            assertIds("addrs CONTAINS (city = 'Rome') AND addrs NOT CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING", 1);
            assertIds("addrs CONTAINS (city = 'Rome') AND addrs NOT CONTAINS (city = 'Milan')", 2);
            assertIds("addrs CONTAINS (city = 'Rome') AND addrs NOT CONTAINS (zip IN (200, 300))", 2);
            assertIds("addrs CONTAINS (zip = 100) AND addrs NOT CONTAINS (tags CONTAINS 'x')", 2);
            assertIds("addrs NOT CONTAINS (city = 'Rome' AND zip = 100) OR addrs CONTAINS (zip = 100) ALLOW FILTERING", 1, 2, 3, 4, 5);
        });

        // the paging and LIMIT
        for (String where : new String[]{ "addrs CONTAINS (city = 'Rome' AND zip = 100)",
                                          "addrs CONTAINS (city = 'Rome' OR zip = 300)",
                                          "addrs CONTAINS (city = 'Rome' AND zip != 100) OR addrs CONTAINS (zip = 300)",
                                          "addrs NOT CONTAINS (city = 'Rome')",
                                          "addrs NOT CONTAINS (zip IN (200, 300))",
                                          "addrs NOT CONTAINS (tags CONTAINS 'y')",
                                          "addrs NOT CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING" })
            assertPaging(where);
    }

    /**
     * The t_list rows of the DSE Search reference run: lists of tuples.
     */
    @Test
    public void testListOfTuples() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, ts " + collection(Kind.LIST, "frozen<tuple<text, int>>") + ')');
        index("ts.field1");
        index("ts.field2");
        // DSE t_list 1 = [(foo,1),(bar,2)]
        write("INSERT INTO %s (id, ts) VALUES (1, [('foo', 1), ('bar', 2)])");
        write("INSERT INTO %s (id, ts) VALUES (2, [('foo', 3)])");
        write("INSERT INTO %s (id, ts) VALUES (3, [(null, 2), ('baz', null)])");

        inAllStates(() -> {
            assertIds("ts CONTAINS (field1 = 'foo' AND field2 = 2)");               // {!tuple}ts.field1:foo AND ts.field2:2
            assertIds("ts CONTAINS (field1 = 'foo' AND field2 = 1)", 1);            // {!tuple}ts.field1:foo AND ts.field2:1
            assertIds("ts CONTAINS (field1 = 'baz' AND field2 = 2)");
            assertIds("ts CONTAINS (field1 = 'foo' AND field2 > 1)", 2);
            assertIds("ts CONTAINS (field2 = 2)", 1, 3);
            assertIds("ts CONTAINS (field2 = 2 AND field1 != 'bar')");
            assertIds("ts NOT CONTAINS (field1 = 'foo' AND field2 = 1) ALLOW FILTERING", 2, 3);
            assertIds("ts NOT CONTAINS (field1 = 'foo')", 3);
        });
    }

    /**
     * A collection of collections of UDTs: a path crosses at most one collection, and a group needs a collection
     * whose elements are UDTs or tuples, so the fields of the inner elements can be neither indexed nor restricted.
     * The inner collections are still restricted as a whole.
     */
    @Test
    public void testCollectionOfCollections() throws Throwable
    {
        String address = createType("CREATE TYPE %s (city text, zip int)");
        String inner = "frozen<list<frozen<" + address + ">>>";
        createTables("CREATE TABLE %s (id int PRIMARY KEY, ll " + collection(Kind.LIST, inner) + ')');

        assertThatThrownBy(() -> execute("CREATE INDEX ON %s(ll.city) USING 'sai'"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining(": nested collections are not supported");

        write("INSERT INTO %s (id, ll) VALUES (1, [[{city: 'Rome', zip: 100}], [{city: 'Milan', zip: 200}]])");
        write("INSERT INTO %s (id, ll) VALUES (2, [[{city: 'Turin', zip: 100}, {city: 'Milan', zip: 300}]])");
        write("INSERT INTO %s (id, ll) VALUES (3, [[]])");
        write("INSERT INTO %s (id) VALUES (4)");

        inAllStates(() -> {
            assertIds("ll CONTAINS [{city: 'Rome', zip: 100}] ALLOW FILTERING", 1);
            assertIds("ll CONTAINS [{city: 'Turin', zip: 100}, {city: 'Milan', zip: 300}] ALLOW FILTERING", 2);
            assertIds("ll NOT CONTAINS [{city: 'Rome', zip: 100}] ALLOW FILTERING", 2, 3, 4);
        });

        for (String where : new String[]{ "ll.city = 'Rome'", "ll.city != 'Rome'", "ll.zip IN (100, 200)" })
        {
            assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE " + where + " ALLOW FILTERING"))
            .as(where)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageStartingWith("Invalid restriction on " + where.substring(0, where.indexOf(' ')) + ": Cannot access field ")
            .hasMessageEndingWith(": nested collections are not supported");
        }
        assertInvalidMessage("CONTAINS (...) requires a collection of user-defined types or tuples, but ll is of type ",
                             "SELECT id FROM %s WHERE ll CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING");
    }

    /**
     * The groups on collections inside UDTs and tuples ({@code direc.names}) and the conditions on the collections
     * of UDTs inside the elements, which a group can't cross: a path crosses at most one collection.
     */
    @Test
    public void testNestedCollections() throws Throwable
    {
        String name = createType("CREATE TYPE %s (firstname text, lastname text, hobbies frozen<set<text>>)");
        String direction = createType("CREATE TYPE %s (city text, names frozen<list<frozen<" + name + ">>>)");
        // the parameter applies to the UDT column and to the outer collection, the collections inside UDTs and
        // tuples are frozen
        createTables("CREATE TABLE %s (id int PRIMARY KEY, direc " + (frozen ? "frozen<" + direction + '>' : direction) + ", " +
                     "tt tuple<int, text, frozen<list<frozen<tuple<int, text>>>>>, " +
                     "dirs " + collection(Kind.LIST, "frozen<" + direction + '>') + ')');
        index("direc.names.firstname");
        index("direc.names.hobbies");
        index("tt.field3.field1");
        index("dirs.city");
        assertThatThrownBy(() -> execute("CREATE INDEX ON %s(dirs.names.firstname) USING 'sai'"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith("Cannot access field firstname of field names of type ")
        .hasMessageEndingWith(": nested collections are not supported");

        String bilbo = "{firstname: 'Bilbo', lastname: 'Baggins', hobbies: {'swim1', 'eat'}}";
        String sam = "{firstname: 'Sam', lastname: 'Gamgee', hobbies: {'cook'}}";
        String frodo = "{firstname: 'Frodo', lastname: 'Baggins'}";
        write("INSERT INTO %s (id, direc, tt, dirs) VALUES (1, {city: 'bcn', names: [" + bilbo + ", " + sam + "]}, " +
              "(1, 'a', [(9, 'x'), (6, 'y')]), [{city: 'bcn', names: [" + bilbo + "]}, {city: 'mad', names: [" + sam + "]}])");
        write("INSERT INTO %s (id, direc, tt, dirs) VALUES (2, {city: 'mad', names: [" + frodo + "]}, (2, 'b', [(6, 'z')]), [{city: 'mad', names: [" + frodo + ", " + sam + "]}])");
        write("INSERT INTO %s (id, direc, tt, dirs) VALUES (3, {city: 'bcn', names: []}, (3, 'c', []), [{city: 'bcn'}])");

        inAllStates(() -> {
            // a collection inside a UDT (DSE direc.names.firstname:Bilbo AND direc.names.lastname:Baggins)
            assertIds("direc.names CONTAINS (firstname = 'Bilbo' AND lastname = 'Baggins')", 1);
            assertIds("direc.names CONTAINS (firstname = 'Sam' AND lastname = 'Baggins')");
            assertIds("direc.names CONTAINS (firstname = 'Bilbo' AND hobbies CONTAINS 'eat')", 1);
            assertIds("direc.names CONTAINS (firstname = 'Sam' AND hobbies CONTAINS 'eat')");
            assertIds("direc.names CONTAINS (firstname IN ('Sam', 'Frodo') AND lastname = 'Baggins')", 2);
            assertIds("direc.names NOT CONTAINS (lastname = 'Baggins') ALLOW FILTERING", 3);
            assertIds("direc.names NOT CONTAINS (firstname = 'Bilbo')", 2, 3);
            // a collection inside a tuple
            assertIds("tt.field3 CONTAINS (field1 = 9 AND field2 = 'x')", 1);
            assertIds("tt.field3 CONTAINS (field1 = 6 AND field2 = 'x')");
            assertIds("tt.field3 CONTAINS (field1 = 6 AND field2 = 'z')", 2);
            // the collection inside the elements, restricted as a whole
            assertIds("dirs CONTAINS (city = 'mad' AND names CONTAINS " + sam + ')', 1, 2);
            assertIds("dirs CONTAINS (city = 'bcn' AND names CONTAINS " + sam + ')');
            assertIds("dirs CONTAINS (city = 'bcn' AND names NOT CONTAINS " + sam + ')', 1, 3);
        });

        // the fields of the collection inside the elements: neither in a group on the outer collection nor in a group
        // on the inner one
        for (String where : new String[]{ "dirs CONTAINS (city = 'mad' AND names.firstname = 'Sam')",
                                          "dirs CONTAINS (names.firstname != 'Sam')",
                                          "dirs NOT CONTAINS (names.lastname = 'Baggins')" })
        {
            assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE " + where + " ALLOW FILTERING"))
            .as(where)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageStartingWith("Invalid restriction on dirs.names.")
            .hasMessageContaining(" of field names of type ")
            .hasMessageEndingWith(": nested collections are not supported");
        }
        for (String where : new String[]{ "dirs.names CONTAINS (firstname = 'Frodo' AND lastname = 'Baggins')",
                                          "dirs.names NOT CONTAINS (firstname = 'Sam')" })
            assertInvalidMessage(String.format(ElementMatchRelation.NESTED_COLLECTION_MESSAGE, "dirs.names"),
                                 "SELECT id FROM %s WHERE " + where + " ALLOW FILTERING");
        // nor outside the groups
        assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE dirs.names.firstname = 'Sam' ALLOW FILTERING"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageEndingWith(": nested collections are not supported");
        // the fields of a collection inside a UDT are restricted in groups
        assertInvalidMessage(String.format(SingleColumnRelation.FIELD_OF_ELEMENTS_MESSAGE,
                                           "direc.names.firstname", "direc.names", "direc.names", "firstname"),
                             "SELECT id FROM %s WHERE direc.names.firstname = 'Sam'");
        assertInvalidMessage(String.format(SingleColumnRelation.FIELD_OF_ELEMENTS_MESSAGE,
                                           "tt.field3.field1", "tt.field3", "tt.field3", "field1"),
                             "SELECT id FROM %s WHERE tt.field3.field1 = 9");
    }

    /**
     * A group whose conditions don't restrict the rows through the indexes (no positive condition served by an
     * index, or a NOT CONTAINS (...) that isn't a single =, IN or CONTAINS) needs ALLOW FILTERING, as an unindexed
     * field.
     */
    @Test
    public void testGroupsWithoutIndexedConditions() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, v int, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city");
        index("v");
        insertAddresses(Kind.LIST);
        write("UPDATE %s SET v = 1 WHERE id IN (1, 2, 5)");

        // each group and the message for it, which names the group; a NOT CONTAINS (...) group that isn't a single
        // =, IN or CONTAINS (reduced to the negation on its field) is never served by the indexes, whatever the
        // indexes on its fields
        String fields = StatementRestrictions.FIELD_REQUIRES_ALLOW_FILTERING_MESSAGE;
        String negated = StatementRestrictions.NOT_CONTAINS_ELEMENT_REQUIRES_ALLOW_FILTERING_MESSAGE;
        String[][] unserved = { { "addrs CONTAINS (city != 'Rome')", fields },
                                { "addrs CONTAINS (street = 'a' AND zip = 200)", fields },
                                { "addrs CONTAINS (city = 'Rome' OR street = 'd')", fields },
                                { "addrs CONTAINS (city = 'Rome' OR zip != 100)", fields },
                                { "addrs NOT CONTAINS (city = 'Rome' AND zip = 100)", negated },
                                { "addrs NOT CONTAINS (zip = 100)", fields } };
        for (String[] entry : unserved)
        {
            String where = entry[0];
            String message = String.format(entry[1], where);
            assertInvalidMessage(message, "SELECT id FROM %s WHERE " + where);
            // also with a restriction the indexes serve
            assertInvalidMessage(message, "SELECT id FROM %s WHERE v = 1 AND " + where);
        }
        // a filtered-only group next to another unindexed group: the message names both
        assertInvalidMessage(String.format(StatementRestrictions.NOT_CONTAINS_ELEMENT_AND_FIELDS_REQUIRE_ALLOW_FILTERING_MESSAGE,
                                           "addrs NOT CONTAINS (city = 'Rome' AND zip = 100)", "addrs CONTAINS (zip = 1)"),
                             "SELECT id FROM %s WHERE addrs CONTAINS (zip = 1) AND addrs NOT CONTAINS (city = 'Rome' AND zip = 100)");

        inAllStates(() -> {
            assertIds("addrs CONTAINS (city != 'Rome') ALLOW FILTERING", 1);
            assertIds("addrs CONTAINS (street = 'a' AND zip = 200) ALLOW FILTERING", 1);
            assertIds("addrs CONTAINS (city = 'Rome' OR street = 'd') ALLOW FILTERING", 1, 2, 5);
            assertIds("v = 1 AND addrs CONTAINS (city = 'Rome' OR zip != 100) ALLOW FILTERING", 1, 2, 5);
            assertIds("v = 1 AND addrs NOT CONTAINS (zip = 100) ALLOW FILTERING", 5);
            assertIds("v = 1 AND addrs NOT CONTAINS (zip IN (100, 200)) ALLOW FILTERING", 5);
            // an unindexed condition in a group served by an index doesn't need ALLOW FILTERING
            assertIds("addrs CONTAINS (city = 'Rome' AND street = 'bc')", 2);
            assertIds("addrs CONTAINS (city = 'Rome' AND (zip = 200 OR street = 'bc'))", 1, 2);
            assertIds("v = 1 AND addrs CONTAINS (city = 'Milan' AND loc.lat = 3.0)", 1);
        });
    }

    /**
     * A case-insensitive index on a field of the elements serves the {@code :} of the conditions of a group, and only
     * it: the equalities, the ranges and the exclusions compare the values of the field, with and without indexes. So
     * a NOT CONTAINS (...) with a single equality is the {@code !=} on its field whatever the indexes.
     */
    @Test
    public void testAnalyzedConditions() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city", " WITH OPTIONS = {'case_sensitive': 'false'}");
        index("addrs.zip");
        write("INSERT INTO %s (id, addrs) VALUES (1, [{city: 'Rome', zip: 100}, {city: 'Milan', zip: 200}])");
        write("INSERT INTO %s (id, addrs) VALUES (2, [{city: 'ROME', zip: 200}])");
        write("INSERT INTO %s (id, addrs) VALUES (3, [{city: 'Paris', zip: 100}])");

        // the != on addrs.city, which the index with an analyzer doesn't serve
        assertInvalidThrow(InvalidRequestException.class, "SELECT id FROM %s WHERE addrs NOT CONTAINS (city = 'ROME')");

        inAllStates(() -> {
            // normalized
            assertIndexedIds("addrs CONTAINS (city : 'rome' AND zip = 100)", 1);
            assertIndexedIds("addrs CONTAINS (city : 'rome' AND zip = 200)", 2);
            assertIndexedIds("addrs CONTAINS (city : 'MILAN' AND zip = 200)", 1);
            assertIndexedIds("addrs CONTAINS (city : 'rome')", 1, 2);
            assertIndexedIds("addrs CONTAINS (city : 'rome' OR zip = 100)", 1, 2, 3);
            assertIndexedIds("addrs NOT CONTAINS (city : 'rome' AND zip = 100) ALLOW FILTERING", 2, 3);
            assertIndexedIds("addrs NOT CONTAINS (city : 'rome') ALLOW FILTERING", 3);
            assertInvalidMessage(String.format(StatementRestrictions.RESTRICTION_REQUIRES_INDEX_MESSAGE, "LIKE", "addrs.city LIKE 'ro%'"),
                                 "SELECT id FROM %s WHERE addrs CONTAINS (city LIKE 'ro%%' AND zip = 100)");
            // the values of the field, as on the twin table
            assertIds("addrs CONTAINS (city = 'rome' AND zip = 100)");
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100)", 1);
            assertIds("addrs CONTAINS (city = 'ROME') ALLOW FILTERING", 2);
            assertIds("addrs CONTAINS (city >= 'p' AND city < 's' AND zip = 200)");
            assertIds("addrs CONTAINS (city >= 'P' AND city < 'S' AND zip = 200)", 2);
            assertIds("addrs CONTAINS (zip = 100 AND city != 'ROME')", 1, 3);
            assertIds("addrs CONTAINS (zip = 100 AND city != 'Rome')", 3);
            assertIds("addrs CONTAINS (zip = 200 AND city NOT IN ('rome', 'x'))", 1, 2);
            assertIds("addrs CONTAINS (zip = 200 AND city NOT IN ('ROME', 'x'))", 1);
            assertIds("addrs NOT CONTAINS (city = 'ROME') ALLOW FILTERING", 1, 3);
            assertIds("addrs NOT CONTAINS (city = 'rome') ALLOW FILTERING", 1, 2, 3);
            assertIdsBound("addrs NOT CONTAINS (city = ?) ALLOW FILTERING", new Object[]{ "ROME" }, 1, 3);
            // the != and NOT IN on the zip, served by its index
            assertIds("addrs NOT CONTAINS (zip = 200)", 3);
            assertIds("addrs NOT CONTAINS (zip IN (200, 300))", 3);
        });

        // the negations are written as groups
        assertInvalidMessage(String.format(SingleColumnRelation.FIELD_OF_ELEMENTS_MESSAGE, "addrs.zip", "addrs", "addrs", "zip"),
                             "SELECT id FROM %s WHERE addrs.zip != 200");
    }

    /**
     * An index with an analyzer and one without on the same field: the first serves the {@code :}, the second the
     * other operators, and the equality is never ambiguous.
     */
    @Test
    public void testAnalyzedAndRawIndexes() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        String analyzed = currentTable() + "_analyzed_idx";
        String raw = currentTable() + "_raw_idx";
        createIndex("CREATE INDEX " + analyzed + " ON %s(addrs.city) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX " + raw + " ON %s(addrs.city) USING 'sai'");
        write("INSERT INTO %s (id, addrs) VALUES (1, [{city: 'Rome', zip: 100}, {city: 'Milan', zip: 200}])");
        write("INSERT INTO %s (id, addrs) VALUES (2, [{city: 'ROME', zip: 200}])");
        write("INSERT INTO %s (id, addrs) VALUES (3, [{city: 'Paris', zip: 100}])");

        String withoutRaw = " WITH excluded_indexes = {" + raw + '}';
        inAllStates(() -> {
            assertIds("addrs CONTAINS (city = 'ROME')", 2);
            assertIds("addrs NOT CONTAINS (city = 'ROME')", 1, 3);
            assertIds("addrs CONTAINS (city = 'ROME' AND zip = 200)", 2);
            assertIndexedIds("addrs CONTAINS (city : 'rome')", 1, 2);
            assertIndexedIds("addrs CONTAINS (city : 'rome' AND city = 'Rome')", 1);
            // without the raw index the equality is filtered, with the same rows
            assertIndexedIds("addrs CONTAINS (city = 'ROME') ALLOW FILTERING" + withoutRaw, 2);
            assertIndexedIds("addrs NOT CONTAINS (city = 'ROME') ALLOW FILTERING" + withoutRaw, 1, 3);
        });
        assertInvalidThrow(InvalidRequestException.class, "SELECT id FROM %s WHERE addrs CONTAINS (city = 'ROME')" + withoutRaw);
    }

    /**
     * The bind markers of the conditions get the type and the absolute name of the field of the elements.
     */
    @Test
    public void testPreparedStatements() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city");
        index("addrs.zip");
        insertAddresses(Kind.LIST);

        ResultMessage.Prepared prepared = prepare("SELECT id FROM %s WHERE addrs CONTAINS (city = ? AND zip > ? AND zip IN ? AND tags CONTAINS ?)");
        List<ColumnSpecification> names = prepared.metadata.names;
        assertThat(names).hasSize(4);
        assertThat(names.get(0).name.toString()).isEqualTo("addrs.city");
        assertThat(names.get(0).type).isEqualTo(UTF8Type.instance);
        assertThat(names.get(1).name.toString()).isEqualTo("addrs.zip");
        assertThat(names.get(1).type).isEqualTo(Int32Type.instance);
        assertThat(names.get(2).type).isEqualTo(ListType.getInstance(Int32Type.instance, false));
        assertThat(names.get(3).type).isEqualTo(UTF8Type.instance);

        inAllStates(() -> {
            assertIdsBound("addrs CONTAINS (city = ? AND zip = ?)", new Object[]{ "Rome", 100 }, 2);
            assertIdsBound("addrs CONTAINS (city = ? AND zip > ?)", new Object[]{ "Rome", 150 }, 1);
            assertIdsBound("addrs CONTAINS (city = :c AND zip IN :z)", new Object[]{ "Milan", list(100, 300) }, 1);
            assertIdsBound("addrs CONTAINS (city = ? AND zip != ?)", new Object[]{ "Rome", 100 }, 1);
            assertIdsBound("addrs NOT CONTAINS (city = ?)", new Object[]{ "Rome" }, 3, 4, 5);
            assertIdsBound("addrs NOT CONTAINS (city = ? AND zip = ?) ALLOW FILTERING", new Object[]{ "Rome", 100 }, 1, 3, 4, 5);
        });

        assertInvalidMessage("Unsupported null value for field addrs.city",
                             "SELECT id FROM %s WHERE addrs CONTAINS (city = ? AND zip = 1)", (Object) null);
    }

    /**
     * The elements added, removed and replaced in the memtable (the index update path) and across SSTables.
     */
    @Test
    public void testElementUpdates() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city");
        index("addrs.zip");
        write("INSERT INTO %s (id, addrs) VALUES (1, [{city: 'Rome', zip: 200}, {city: 'Milan', zip: 100}])");

        // in the memtable, then flushed: [Rome 200, Milan 100, Rome 100]
        if (frozen)
            write("UPDATE %s SET addrs = [{city: 'Rome', zip: 200}, {city: 'Milan', zip: 100}, {city: 'Rome', zip: 100}] WHERE id = 1");
        else
            write("UPDATE %s SET addrs = addrs + [{city: 'Rome', zip: 100}] WHERE id = 1");
        CheckedFunction check = () -> {
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100)", 1);
            assertIds("addrs CONTAINS (city = 'Milan' AND zip = 200)");
        };
        check.apply();
        flushBoth();
        check.apply();

        // across SSTables: [Milan 100, Rome 100]
        if (frozen)
            write("UPDATE %s SET addrs = [{city: 'Milan', zip: 100}, {city: 'Rome', zip: 100}] WHERE id = 1");
        else
            write("DELETE addrs[0] FROM %s WHERE id = 1");
        CheckedFunction afterRemoval = () -> {
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 200)");
            assertIds("addrs CONTAINS (city = 'Rome' AND zip = 100)", 1);
            assertIds("addrs NOT CONTAINS (zip = 200)", 1);
            assertIds("addrs NOT CONTAINS (city = 'Rome' AND zip = 200) ALLOW FILTERING", 1);
        };
        afterRemoval.apply();
        flushBoth();
        afterRemoval.apply();
        compactBoth();
        afterRemoval.apply();
    }

    /**
     * The groups on the frozen collections of the primary key and on static collections.
     */
    @Test
    public void testKeyAndStaticColumns() throws Throwable
    {
        createTables("CREATE TABLE %s (p int, k frozen<list<frozen<" + geo + ">>>, c frozen<set<frozen<tuple<text, int>>>>, " +
                     "s " + collection(Kind.LIST, "frozen<" + geo + '>') + " static, id int, PRIMARY KEY ((p, k), c))");
        index("k.lat");
        index("c.field2");
        index("s.lon");

        write("INSERT INTO %s (p, k, c, s, id) VALUES (0, [{lat: 1.0, lon: 2.0}, {lat: 2.0}], {('a', 1), ('b', 2)}, [{lat: 0.0, lon: 5.0}], 1)");
        write("INSERT INTO %s (p, k, c, id) VALUES (0, [{lat: 1.0, lon: 2.0}, {lat: 2.0}], {('c', 3)}, 2)");
        write("INSERT INTO %s (p, k, c, s, id) VALUES (0, [{lat: 3.0}], {('a', 4)}, [{lat: 1.0, lon: 6.0}, {lon: 7.0}], 3)");

        inAllStates(() -> {
            assertIds("k CONTAINS (lat = 1.0 AND lon = 2.0)", 1, 2);
            assertIds("k CONTAINS (lat = 2.0 AND lon = 2.0)");
            assertIds("c CONTAINS (field1 = 'a' AND field2 = 4)", 3);
            assertIds("c CONTAINS (field1 = 'b' AND field2 = 1)");
            assertIds("c NOT CONTAINS (field2 = 1)", 2, 3);
            assertIds("s CONTAINS (lon = 6.0 AND lat = 1.0)", 3);
            assertIds("s CONTAINS (lon = 7.0 AND lat = 1.0)");
            assertIds("s CONTAINS (lon = 5.0 AND lat = 0.0) AND c CONTAINS (field2 = 3)", 2);
            assertIds("k CONTAINS (lat = 3.0) AND s NOT CONTAINS (lon = 6.0)");
        });

        // the restrictions on the fields of the partition key must be in the top-level AND
        assertInvalidMessage(String.format(StatementRestrictions.PARTITION_KEY_RESTRICTION_MUST_BE_TOP_LEVEL, "k CONTAINS (lat = 1.0)"),
                             "SELECT id FROM %s WHERE k CONTAINS (lat = 1.0) OR c CONTAINS (field2 = 1)");
    }

    /**
     * The SSTable indexes read for the candidates of a group count for the guardrail on the SSTable indexes per
     * query.
     */
    @Test
    public void testSSTableIndexesGuardrail() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city");
        index("addrs.zip");
        insertAddresses(Kind.LIST);
        flushBoth();
        write("INSERT INTO %s (id, addrs) VALUES (6, [{city: 'Rome', zip: 100}])");
        flushBoth();

        // 2 indexes on 2 SSTables
        assertThat(numSSTableIndexes("addrs CONTAINS (city = 'Rome' AND zip = 100)")).isEqualTo(4);
        assertThat(numSSTableIndexes("addrs CONTAINS (city = 'Rome' AND zip != 100)")).isEqualTo(2);
        assertThat(numSSTableIndexes("addrs CONTAINS (zip = 100) AND addrs NOT CONTAINS (city = 'Rome' AND zip = 100)")).isEqualTo(2);

        int warn = Guardrails.instance.getSaiSSTableIndexesPerQueryWarnThreshold();
        int fail = Guardrails.instance.getSaiSSTableIndexesPerQueryFailThreshold();
        try
        {
            Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(-1, 3);
            assertThatThrownBy(() -> execute("SELECT id FROM %s WHERE addrs CONTAINS (city = 'Rome' AND zip = 100)"))
            .isInstanceOf(RequestFailureException.class);
            assertIndexedIds("addrs CONTAINS (city = 'Rome' AND zip != 100)", 1);
            Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(-1, 4);
            assertIndexedIds("addrs CONTAINS (city = 'Rome' AND zip = 100)", 2, 6);
        }
        finally
        {
            Guardrails.instance.setSaiSSTableIndexesPerQueryThreshold(warn, fail);
        }
    }

    /**
     * @return the number of SSTable indexes referenced by the SAI filter of the query, as counted by the guardrail
     */
    private int numSSTableIndexes(String where)
    {
        String query = "SELECT id FROM " + KEYSPACE + '.' + currentTable() + " WHERE " + where + " ALLOW FILTERING";
        ClientState state = ClientState.forInternalCalls();
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(query, state);
        ReadCommand command = (ReadCommand) statement.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
        QueryController controller = new QueryController(getCurrentColumnFamilyStore(), command, V1OnDiskFormat.instance.indexFeatureSet(), new QueryContext(), null);
        try
        {
            return controller.buildFilter().numSSTableIndexes();
        }
        finally
        {
            controller.abort();
        }
    }

    /**
     * A NOT IN with an empty list (literal or bound) restricts nothing, as outside the groups: also the elements
     * without the field satisfy it, and a group left without conditions is satisfied by any element. A NOT IN with
     * values is the AND of its exclusions, also under an OR.
     */
    @Test
    public void testNotInInGroups() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city");
        insertAddresses(Kind.LIST);
        // an element without zip
        write("INSERT INTO %s (id, addrs) VALUES (6, [{city: 'Rome'}])");

        // a group without conditions: the rows with an element
        assertIds("addrs CONTAINS (zip NOT IN ()) ALLOW FILTERING", 1, 2, 5, 6);
        assertIds("addrs NOT CONTAINS (zip NOT IN ()) ALLOW FILTERING", 3, 4);
        assertIdsBound("addrs CONTAINS (zip NOT IN ?) ALLOW FILTERING", new Object[]{ list() }, 1, 2, 5, 6);
        assertIdsBound("addrs NOT CONTAINS (zip NOT IN ?) ALLOW FILTERING", new Object[]{ list() }, 3, 4);
        assertIds("addrs CONTAINS (city = 'Rome') AND addrs CONTAINS (zip NOT IN ()) ALLOW FILTERING", 1, 2, 6);
        // an unset field satisfies no condition, but the empty NOT IN is no condition
        assertIds("addrs CONTAINS (city = 'Rome' AND zip NOT IN ())", 1, 2, 6);
        assertIds("addrs CONTAINS (city = 'Rome' AND zip NOT IN (999))", 1, 2);
        assertIdsBound("addrs CONTAINS (city = 'Rome' AND zip NOT IN ?)", new Object[]{ list() }, 1, 2, 6);
        assertIdsBound("addrs CONTAINS (city = 'Rome' AND zip NOT IN ?)", new Object[]{ list(100) }, 1);
        // under an OR: the AND of the exclusions, and always true when empty
        assertIds("addrs CONTAINS (city NOT IN ('Rome', 'Milan') OR zip = 300) ALLOW FILTERING", 5);
        assertIds("addrs CONTAINS (city NOT IN ('Rome', 'Turin') OR zip = 300) ALLOW FILTERING", 1, 5);
        assertIds("addrs CONTAINS (city NOT IN ('Rome') OR zip = 200) ALLOW FILTERING", 1);
        assertIds("addrs CONTAINS (city NOT IN ('Milan'))  ALLOW FILTERING", 1, 2, 6);
        assertIds("addrs CONTAINS (city NOT IN () OR zip = 1) ALLOW FILTERING", 1, 2, 5, 6);
        assertIdsBound("addrs CONTAINS (city NOT IN ? OR zip = 1) ALLOW FILTERING", new Object[]{ list() }, 1, 2, 5, 6);
        assertIdsBound("addrs CONTAINS (city NOT IN ? OR zip = 300) ALLOW FILTERING", new Object[]{ list("Rome", "Milan") }, 5);
        assertIds("addrs NOT CONTAINS (city NOT IN ('Rome', 'Milan') OR zip = 300) ALLOW FILTERING", 1, 2, 3, 4, 6);
        // with other conditions, the empty NOT IN restricts nothing
    }

    /**
     * The row filter of a group: a NOT CONTAINS (...) with a single =, IN or CONTAINS is the !=, NOT IN or NOT CONTAINS
     * on the field, printed as the group; the CQL forms of the groups name the fields relative to the elements.
     */
    @Test
    public void testRowFilters() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ')');
        index("addrs.city");
        index("addrs.zip");
        index("addrs.tags");

        RowFilter filter = rowFilter("addrs CONTAINS (city = 'Rome' AND (zip >= 150 OR loc.lat < 2) AND zip != 100)");
        assertThat(filter.expressions()).hasSize(1);
        RowFilter.Expression group = filter.expressions().get(0);
        assertThat(group).isInstanceOf(RowFilter.ElementMatchExpression.class);
        assertThat(group.toString()).isEqualTo("addrs CONTAINS (city = 'Rome' AND zip != 100 AND (zip >= 150 OR loc.lat < 2.0))");
        assertThat(filter.toCQLString(org.apache.cassandra.db.marshal.Redaction.REDACT)).doesNotContain("Rome");
        // the candidates, on the absolute paths: the positive conditions
        assertThat(((RowFilter.ElementMatchExpression) group).candidates().toCQLString(org.apache.cassandra.db.marshal.Redaction.NONE))
        .isEqualTo("addrs CONTAINS (city = 'Rome') AND (addrs CONTAINS (zip >= 150) OR addrs CONTAINS (loc.lat < 2.0))");

        // the negated groups with a single =, IN or CONTAINS are the negation on the path, one != per value of an IN
        String[][] reduced = { { "addrs NOT CONTAINS (city = 'Rome')", "NEQ", "addrs NOT CONTAINS (city = 'Rome')" },
                               { "addrs NOT CONTAINS (zip IN (1, 2))", "NEQ", "addrs NOT CONTAINS (zip = 1)", "addrs NOT CONTAINS (zip = 2)" },
                               { "addrs NOT CONTAINS (tags CONTAINS 'y')", "NOT_CONTAINS", "addrs NOT CONTAINS (tags CONTAINS 'y')" } };
        for (String[] entry : reduced)
        {
            filter = rowFilter(entry[0]);
            assertThat(filter.expressions()).hasSize(entry.length - 2);
            for (int i = 0; i < filter.expressions().size(); i++)
            {
                RowFilter.Expression expression = filter.expressions().get(i);
                assertThat(expression).isInstanceOf(RowFilter.FieldExpression.class);
                assertThat(expression.operator().name()).isEqualTo(entry[1]);
                assertThat(expression.toString()).isEqualTo(entry[i + 2]);
            }
        }

        filter = rowFilter("addrs NOT CONTAINS (city = 'Rome' AND zip = 100) ALLOW FILTERING");
        assertThat(filter.expressions().get(0).toString()).isEqualTo("addrs NOT CONTAINS (city = 'Rome' AND zip = 100)");
        assertThat(((RowFilter.ElementMatchExpression) filter.expressions().get(0)).candidates()).isNull();
    }

    private RowFilter rowFilter(String where)
    {
        String query = "SELECT id FROM " + KEYSPACE + '.' + currentTable() + " WHERE " + where;
        ClientState state = ClientState.forInternalCalls();
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(query, state);
        return statement.getRowFilter(QueryOptions.DEFAULT, state);
    }

    /**
     * A term in parentheses after CONTAINS is still a term: a tuple literal or a type cast, next to the groups on the
     * same collection of tuples.
     */
    @Test
    public void testTermsInParentheses() throws Throwable
    {
        createTables("CREATE TABLE %s (id int PRIMARY KEY, ts " + collection(Kind.LIST, "frozen<tuple<text, int>>") + ", " +
                     "nums " + collection(Kind.SET, "int") + ')');
        index("ts.field1");
        write("INSERT INTO %s (id, ts, nums) VALUES (1, [('foo', 1), ('bar', 2)], {1})");
        write("INSERT INTO %s (id, ts, nums) VALUES (2, [('foo', 2)], {2})");
        write("INSERT INTO %s (id, ts) VALUES (3, [('baz', 1)])");

        inAllStates(() -> {
            // the whole elements
            assertIds("ts CONTAINS ('foo', 1) ALLOW FILTERING", 1);
            assertIds("ts CONTAINS ('foo', 3) ALLOW FILTERING");
            assertIds("ts NOT CONTAINS ('foo', 1) ALLOW FILTERING", 2, 3);
            assertIds("nums CONTAINS (int) 1 ALLOW FILTERING", 1);
            assertIds("nums NOT CONTAINS (int) 1 ALLOW FILTERING", 2, 3);
            // the fields of the elements
            assertIds("ts CONTAINS (field1 = 'foo')", 1, 2);
            assertIds("ts CONTAINS (field1 = 'foo' AND field2 = 2)", 2);
            assertIds("ts NOT CONTAINS (field1 = 'foo')", 3);
            // both, on a non-frozen collection (SAI doesn't filter CONTAINS on a frozen collection column)
            if (!frozen)
            {
                assertIds("ts CONTAINS (field1 = 'foo') AND ts CONTAINS ('bar', 2) ALLOW FILTERING", 1);
                assertIds("ts CONTAINS (field1 = 'foo' AND field2 = 1) AND nums CONTAINS (int) 1 ALLOW FILTERING", 1);
            }
        });
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, addrs " + collection(Kind.LIST, "frozen<" + address + '>') + ", " +
                    "addr frozen<" + address + ">, nums " + collection(Kind.LIST, "int") + ", v int, " +
                    "m map<text, int>, mu map<text, frozen<" + address + ">>, fmu frozen<map<text, frozen<" + address + ">>>)");
        index("addrs.city");

        // maps are not supported, not even maps of UDTs
        assertInvalidMessage(String.format(ElementMatchRelation.ON_MAP_MESSAGE, "mu", "map<text, frozen<" + address + ">>"),
                             "SELECT id FROM %s WHERE mu CONTAINS (city = 'Rome') ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) is not supported on maps: mu is of type",
                             "SELECT id FROM %s WHERE mu NOT CONTAINS (city = 'Rome') ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) is not supported on maps: fmu is of type",
                             "SELECT id FROM %s WHERE fmu CONTAINS (city = 'Rome' AND zip = 1) ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) is not supported on maps: m is of type",
                             "SELECT id FROM %s WHERE m CONTAINS (x = 1) ALLOW FILTERING");

        // the collection must be a collection of UDTs or tuples
        assertInvalidMessage(String.format(ElementMatchRelation.NOT_A_COLLECTION_OF_UDTS_MESSAGE, "addr", "frozen<" + address + '>'),
                             "SELECT id FROM %s WHERE addr CONTAINS (city = 'Rome') ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) requires a collection of user-defined types or tuples, but nums is of type",
                             "SELECT id FROM %s WHERE nums CONTAINS (x = 1) ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) requires a collection of user-defined types or tuples, but addr.tags is of type",
                             "SELECT id FROM %s WHERE addr.tags CONTAINS (x = 1) ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) requires a collection of user-defined types or tuples, but addrs.city is of type",
                             "SELECT id FROM %s WHERE addrs.city CONTAINS (x = 1) ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) requires a collection of user-defined types or tuples, but addrs.tags is of type",
                             "SELECT id FROM %s WHERE addrs.tags CONTAINS (x = 1) ALLOW FILTERING");
        assertInvalidMessage("CONTAINS (...) requires a collection of user-defined types or tuples, but v is of type",
                             "SELECT id FROM %s WHERE v CONTAINS (x = 1) ALLOW FILTERING");
        assertInvalidMessage("Invalid restriction on addr.nope: Undefined field nope",
                             "SELECT id FROM %s WHERE addr.nope CONTAINS (x = 1) ALLOW FILTERING");
        assertInvalidMessage("Undefined column name nope",
                             "SELECT id FROM %s WHERE nope CONTAINS (x = 1) ALLOW FILTERING");

        // the fields of the elements are only restricted in groups
        for (String[] entry : new String[][]{ { "addrs.city = 'Rome'", "city" },
                                              { "addrs.city != 'Rome'", "city" },
                                              { "addrs.loc.lat > 1.0", "loc.lat" },
                                              { "addrs.zip NOT IN (1, 2)", "zip" },
                                              { "addrs.tags CONTAINS 'x'", "tags" },
                                              { "addrs.city IS NOT NULL", "city" } })
        {
            String message = String.format(SingleColumnRelation.FIELD_OF_ELEMENTS_MESSAGE, "addrs." + entry[1], "addrs", "addrs", entry[1]);
            assertInvalidMessage(message, "SELECT id FROM %s WHERE " + entry[0]);
            assertInvalidMessage(message, "SELECT id FROM %s WHERE " + entry[0] + " ALLOW FILTERING");
            assertInvalidMessage(message, "SELECT id FROM %s WHERE addrs CONTAINS (city = 'a') AND " + entry[0] + " ALLOW FILTERING");
        }

        // the conditions are relations on the fields of the elements
        assertInvalidMessage("Invalid restriction on addrs.nope: Undefined field nope",
                             "SELECT id FROM %s WHERE addrs CONTAINS (nope = 1) ALLOW FILTERING");
        assertInvalidMessage("Invalid restriction on addrs.loc.nope: Undefined field nope",
                             "SELECT id FROM %s WHERE addrs CONTAINS (loc.nope = 1) ALLOW FILTERING");
        assertInvalidMessage("Invalid STRING constant (a) for",
                             "SELECT id FROM %s WHERE addrs CONTAINS (zip = 'a') ALLOW FILTERING");
        assertInvalidMessage("Cannot use CONTAINS on non-collection field addrs.city",
                             "SELECT id FROM %s WHERE addrs CONTAINS (city CONTAINS 'a') ALLOW FILTERING");
        assertInvalidMessage("is not supported on fields: addrs.tags",
                             "SELECT id FROM %s WHERE addrs CONTAINS (tags CONTAINS KEY 'a') ALLOW FILTERING");
        assertInvalidMessage("Nested CONTAINS (...) groups are not supported",
                             "SELECT id FROM %s WHERE addrs CONTAINS (city = 'a' AND tags CONTAINS (x = 1)) ALLOW FILTERING");
        // IS NOT NULL in groups (P5, see UdtFieldIsNotNullTest)
        execute("INSERT INTO %s (id, addrs) VALUES (1, [{city: 'Rome'}])");
        execute("INSERT INTO %s (id, addrs) VALUES (2, [{zip: 1}])");
        assertRows(execute("SELECT id FROM %s WHERE addrs CONTAINS (city IS NOT NULL)"), row(1));
        execute("DELETE FROM %s WHERE id IN (1, 2)");
        assertInvalidMessage(String.format(ElementMatchRelation.UNSUPPORTED_RELATION_MESSAGE, "token(id) > 0"),
                             "SELECT id FROM %s WHERE addrs CONTAINS (token(id) > 0) ALLOW FILTERING");
        assertInvalidMessage(String.format(ElementMatchRelation.UNSUPPORTED_RELATION_MESSAGE, "city['a'] = 1"),
                             "SELECT id FROM %s WHERE addrs CONTAINS (city['a'] = 1) ALLOW FILTERING");
        assertInvalidMessage(String.format(ElementMatchRelation.UNSUPPORTED_RELATION_MESSAGE, "(city, zip) = ('a', 1)"),
                             "SELECT id FROM %s WHERE addrs CONTAINS ((city, zip) = ('a', 1)) ALLOW FILTERING");
        // LIKE needs an index, as outside groups
        assertInvalidMessage(String.format(StatementRestrictions.RESTRICTION_REQUIRES_INDEX_MESSAGE, "LIKE", "addrs.street LIKE 'a%'"),
                             "SELECT id FROM %s WHERE addrs CONTAINS (city = 'a' AND street LIKE 'a%%') ALLOW FILTERING");
        assertInvalidMessage("Unsupported null value for field addrs.city",
                             "SELECT id FROM %s WHERE addrs CONTAINS (city = ?)", (Object) null);

        // only in SELECT, and not in materialized views
        assertInvalidMessage(String.format(StatementRestrictions.FIELD_RESTRICTIONS_ONLY_IN_SELECT_MESSAGE, "addrs CONTAINS (city = 'a')"),
                             "DELETE FROM %s WHERE id = 1 AND addrs CONTAINS (city = 'a')");
        assertInvalidMessage(String.format(StatementRestrictions.FIELD_RESTRICTIONS_ONLY_IN_SELECT_MESSAGE, "addrs CONTAINS (city = 'a')"),
                             "UPDATE %s SET v = 1 WHERE id = 1 AND addrs CONTAINS (city = 'a')");
        assertInvalidMessage(String.format(StatementRestrictions.FIELD_RESTRICTIONS_NOT_IN_VIEWS_MESSAGE, "addrs CONTAINS (city = 'a')"),
                             "CREATE MATERIALIZED VIEW " + KEYSPACE + ".mv AS SELECT * FROM %s WHERE id IS NOT NULL AND addrs CONTAINS (city = 'a') PRIMARY KEY (id)");
        assertInvalidMessage("SELECT DISTINCT with WHERE clause only supports restriction by partition key and/or static columns",
                             "SELECT DISTINCT id FROM %s WHERE addrs CONTAINS (city = 'a')");

        // the syntax: a group has conditions, and () is no term
        assertInvalidSyntax("SELECT id FROM %s WHERE addrs CONTAINS () ALLOW FILTERING");
        assertInvalidSyntax("SELECT id FROM %s WHERE addrs CONTAINS (...) city = 'a' ALLOW FILTERING");
        assertInvalidSyntax("SELECT id FROM %s WHERE addrs CONTAINS (city = 'a' AND) ALLOW FILTERING");
    }
}
