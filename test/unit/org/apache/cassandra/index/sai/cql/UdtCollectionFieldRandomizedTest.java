/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Random writes to a list, a set and a frozen list of UDTs, and random {@code CONTAINS (...)} groups on their
 * elements, checked against a model of the rows, with SAI indexes on a random subset of the fields: the queries are
 * served by the indexes, by the filtering, or by both, and must give the rows of the model whatever the indexes, with
 * the data in the memtable, in several SSTables and compacted.
 * <p>
 * It runs on several on-disk versions of SAI, from the first one (not row aware), and on SSTables of two versions.
 * <p>
 * The columns with an index get no element-level removals and overwrites: a collection index loses a value that
 * another element of the row still has when one of the two is removed in the memtable (a problem of the indexes on
 * collection columns too, not of the fields). The columns without index get every kind of write.
 * <p>
 * The seed is logged by the tester and can be set with {@code -Dcassandra.test.random.seed}.
 */
@RunWith(Parameterized.class)
public class UdtCollectionFieldRandomizedTest extends SAITester
{
    private static final int PARTITIONS = 6;
    private static final int ROWS_PER_PARTITION = 5;
    private static final int WRITES_PER_ROUND = 150;
    private static final int QUERIES_PER_STATE = 80;
    private static final String[] COLUMNS = { "l", "s", "f" };
    private static final String[] CITIES = { "a", "b", "c" };
    private static final int ZIPS = 4;

    @Parameterized.Parameter
    public Version version;

    /** The version of the SSTables written after the second flush, {@code null} for the same version. */
    @Parameterized.Parameter(1)
    public Version nextVersion;

    @Parameterized.Parameters(name = "{0} then {1}")
    public static Collection<Object[]> data()
    {
        return Arrays.asList(new Object[]{ Version.AA, null },
                             new Object[]{ Version.DC, null },
                             new Object[]{ Version.LATEST, null },
                             new Object[]{ Version.AA, Version.LATEST });
    }

    /** An element: a UDT value with two fields, each possibly unset. */
    private static final class Element
    {
        final String city;
        final Integer zip;

        Element(String city, Integer zip)
        {
            this.city = city;
            this.zip = zip;
        }

        String literal()
        {
            return "{city: " + (city == null ? "null" : '\'' + city + '\'') + ", zip: " + zip + '}';
        }

        @Override
        public boolean equals(Object o)
        {
            return o instanceof Element && Objects.equals(city, ((Element) o).city) && Objects.equals(zip, ((Element) o).zip);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(city, zip);
        }
    }

    /** The model of a row: the elements of its list, of its set and of its frozen list. */
    private static final class ModelRow
    {
        final List<Element> list = new ArrayList<>();
        final Set<Element> set = new LinkedHashSet<>();
        final List<Element> frozen = new ArrayList<>();

        Collection<Element> elements(String column)
        {
            switch (column)
            {
                case "l":
                    return list;
                case "s":
                    return set;
                default:
                    return frozen;
            }
        }
    }

    /** A condition on a field of an element, in CQL form relative to the element, with its model. */
    private static final class Condition
    {
        final String cql;
        final boolean negative;
        // for a negative condition, the CQL of the positive one it negates: = for !=, IN for NOT IN
        final String positive;
        // whether an element whose field has a value satisfies the condition (for a negative one: is excluded by it)
        final Predicate<Element> matches;
        // an empty NOT IN restricts nothing
        final boolean always;

        Condition(String cql, String positive, boolean always, Predicate<Element> matches)
        {
            this.cql = cql;
            this.negative = positive != null;
            this.positive = positive;
            this.always = always;
            this.matches = matches;
        }

        /** Inside a group: an unset field satisfies no condition, the negative ones included. */
        boolean satisfiedBy(Element element)
        {
            return always || (negative ? !matches.test(element) && hasField(element) : matches.test(element));
        }

        /**
         * As a restriction of its own (see {@link UdtCollectionFieldRandomizedTest#restriction}): some element
         * satisfies a positive condition, no element is excluded by a negative one.
         */
        boolean satisfiedBy(Collection<Element> elements)
        {
            if (always)
                return true;
            return negative ? elements.stream().noneMatch(matches) : elements.stream().anyMatch(matches);
        }

        final boolean[] onCity = new boolean[1];

        boolean hasField(Element element)
        {
            return onCity[0] ? element.city != null : element.zip != null;
        }
    }

    /** The columns with an index on some field. */
    private final Set<String> indexed = new HashSet<>();

    private final Map<List<Integer>, ModelRow> rows = new TreeMap<>((a, b) -> {
        int cmp = a.get(0).compareTo(b.get(0));
        return cmp != 0 ? cmp : a.get(1).compareTo(b.get(1));
    });

    @Before
    public void setCurrentVersion()
    {
        SAIUtil.setCurrentVersion(version);
    }

    @After
    public void resetCurrentVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testRandomRestrictions() throws Throwable
    {
        String address = createType("CREATE TYPE %s (city text, zip int)");
        createTable("CREATE TABLE %s (pk int, ck int, " +
                    "l list<frozen<" + address + ">>, s set<frozen<" + address + ">>, f frozen<list<frozen<" + address + ">>>, " +
                    "PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (String column : COLUMNS)
        {
            for (String field : new String[]{ "city", "zip" })
            {
                // without index, the restrictions on the field are filtered
                if (getRandom().nextIntBetween(0, 2) == 0)
                    continue;
                // an explicit name: the tester doesn't know the default name of an index on a field
                indexed.add(column);
                createIndex("CREATE INDEX " + currentTable() + '_' + column + '_' + field + "_idx ON %s(" + column + '.' + field + ") USING 'sai'");
            }
        }

        for (int round = 1; round <= 3; round++)
        {
            for (int i = 0; i < WRITES_PER_ROUND; i++)
                write();
            checkQueries("memtable, round " + round);
            flush();
            checkQueries("flushed, round " + round);
            if (round == 2 && nextVersion != null)
                SAIUtil.setCurrentVersion(nextVersion);
        }
        compact();
        checkQueries("compacted");
    }

    /** The writes to each row, for the failure messages. */
    private final Map<List<Integer>, List<String>> history = new HashMap<>();

    private void write(List<Integer> key, String statement)
    {
        history.computeIfAbsent(key, k -> new ArrayList<>()).add(statement);
        execute(statement);
    }

    private Element randomElement()
    {
        String city = getRandom().nextIntBetween(0, 4) == 0 ? null : CITIES[getRandom().nextIntBetween(0, CITIES.length - 1)];
        Integer zip = getRandom().nextIntBetween(0, 4) == 0 ? null : getRandom().nextIntBetween(0, ZIPS - 1);
        return new Element(city, zip);
    }

    private void write()
    {
        int pk = getRandom().nextIntBetween(0, PARTITIONS - 1);
        int ck = getRandom().nextIntBetween(0, ROWS_PER_PARTITION - 1);
        List<Integer> key = Arrays.asList(pk, ck);
        String where = " WHERE pk = " + pk + " AND ck = " + ck;
        Element element = randomElement();

        // no row deletions: the default memtable fails when a collection is overwritten after its row is deleted
        int kind = getRandom().nextIntBetween(1, 9);

        // the row exists even without elements
        ModelRow row = rows.get(key);
        if (row == null)
        {
            write(key, "INSERT INTO %s (pk, ck) VALUES (" + pk + ", " + ck + ')');
            row = new ModelRow();
            rows.put(key, row);
        }
        // see the class comment: no element-level removals and overwrites on the columns with an index
        if (kind == 2 && indexed.contains("l"))
            kind = 1;
        if (kind == 6 && indexed.contains("s"))
            kind = 4;
        switch (kind)
        {
            case 1:
                write(key, "UPDATE %s SET l = l + [" + element.literal() + ']' + where);
                row.list.add(element);
                break;
            case 2:
                write(key, "UPDATE %s SET l = l - [" + element.literal() + ']' + where);
                row.list.removeIf(element::equals);
                break;
            case 3:
                Element second = randomElement();
                write(key, "UPDATE %s SET l = [" + element.literal() + ", " + second.literal() + ']' + where);
                row.list.clear();
                row.list.add(element);
                row.list.add(second);
                break;
            case 4:
            case 5:
                write(key, "UPDATE %s SET s = s + {" + element.literal() + '}' + where);
                row.set.add(element);
                break;
            case 6:
                write(key, "UPDATE %s SET s = s - {" + element.literal() + '}' + where);
                row.set.remove(element);
                break;
            case 7:
                String column = COLUMNS[getRandom().nextIntBetween(0, COLUMNS.length - 1)];
                write(key, "UPDATE %s SET " + column + " = null" + where);
                row.elements(column).clear();
                break;
            default:
                // a frozen list is written as a whole
                row.frozen.clear();
                row.frozen.add(element);
                if (kind == 9)
                    row.frozen.add(randomElement());
                write(key, "UPDATE %s SET f = " + row.frozen.stream().map(Element::literal).collect(Collectors.joining(", ", "[", "]")) + where);
        }
    }

    private Condition randomCondition()
    {
        Condition condition = getRandom().nextIntBetween(0, 1) == 0 ? randomCityCondition() : randomZipCondition();
        condition.onCity[0] = condition.cql.startsWith("city");
        return condition;
    }

    private Condition randomCityCondition()
    {
        String a = CITIES[getRandom().nextIntBetween(0, CITIES.length - 1)];
        String b = CITIES[getRandom().nextIntBetween(0, CITIES.length - 1)];
        switch (getRandom().nextIntBetween(0, 5))
        {
            case 0:
                return new Condition("city = '" + a + '\'', null, false, e -> a.equals(e.city));
            case 1:
                return new Condition("city != '" + a + '\'', "city = '" + a + '\'', false, e -> a.equals(e.city));
            case 2:
                return new Condition("city IN ('" + a + "', '" + b + "')", null, false, e -> a.equals(e.city) || b.equals(e.city));
            case 3:
                return new Condition("city NOT IN ('" + a + "', '" + b + "')", "city IN ('" + a + "', '" + b + "')", false,
                                     e -> a.equals(e.city) || b.equals(e.city));
            case 4:
                return new Condition("city NOT IN ()", "city IN ()", true, e -> false);
            default:
                return new Condition("city IS NOT NULL", null, false, e -> e.city != null);
        }
    }

    private Condition randomZipCondition()
    {
        int a = getRandom().nextIntBetween(0, ZIPS - 1);
        int b = getRandom().nextIntBetween(0, ZIPS - 1);
        switch (getRandom().nextIntBetween(0, 6))
        {
            case 0:
                return new Condition("zip = " + a, null, false, e -> e.zip != null && e.zip == a);
            case 1:
                return new Condition("zip != " + a, "zip = " + a, false, e -> e.zip != null && e.zip == a);
            case 2:
                return new Condition("zip < " + a, null, false, e -> e.zip != null && e.zip < a);
            case 3:
                return new Condition("zip >= " + a, null, false, e -> e.zip != null && e.zip >= a);
            case 4:
                return new Condition("zip IN (" + a + ", " + b + ')', null, false, e -> e.zip != null && (e.zip == a || e.zip == b));
            case 5:
                return new Condition("zip NOT IN (" + a + ", " + b + ')', "zip IN (" + a + ", " + b + ')', false,
                                     e -> e.zip != null && (e.zip == a || e.zip == b));
            default:
                return new Condition("zip IS NOT NULL", null, false, e -> e.zip != null);
        }
    }

    /**
     * @return the restriction of a single condition on the given column: the group of a positive condition, the
     * {@code NOT CONTAINS} group of the positive form of a negative one (no element matches it), which is reduced to
     * the negation on the field
     */
    private static String restriction(String column, Condition condition)
    {
        return condition.negative ? column + " NOT CONTAINS (" + condition.positive + ')'
                                  : column + " CONTAINS (" + condition.cql + ')';
    }

    /**
     * @return a restriction on a random column, in CQL form, and its model: a single condition (see
     * {@link #restriction}), or a group of one to three conditions
     */
    private Map.Entry<String, Predicate<ModelRow>> randomRestriction()
    {
        String column = COLUMNS[getRandom().nextIntBetween(0, COLUMNS.length - 1)];
        if (getRandom().nextIntBetween(0, 2) == 0)
        {
            Condition condition = randomCondition();
            return Map.entry(restriction(column, condition), row -> condition.satisfiedBy(row.elements(column)));
        }

        boolean negated = getRandom().nextIntBetween(0, 3) == 0;
        boolean isDisjunction = getRandom().nextIntBetween(0, 2) == 0;
        List<Condition> conditions = new ArrayList<>();
        for (int i = getRandom().nextIntBetween(1, 3); i > 0; i--)
            conditions.add(randomCondition());
        String cql = column + (negated ? " NOT" : "") + " CONTAINS ("
                     + conditions.stream().map(c -> c.cql).collect(Collectors.joining(isDisjunction ? " OR " : " AND ")) + ')';
        Predicate<Element> element = e -> isDisjunction ? conditions.stream().anyMatch(c -> c.satisfiedBy(e))
                                                        : conditions.stream().allMatch(c -> c.satisfiedBy(e));
        return Map.entry(cql, row -> negated != row.elements(column).stream().anyMatch(element));
    }

    private void checkQueries(String state)
    {
        for (int i = 0; i < QUERIES_PER_STATE; i++)
        {
            Map.Entry<String, Predicate<ModelRow>> first = randomRestriction();
            String where = first.getKey();
            Predicate<ModelRow> model = first.getValue();
            if (getRandom().nextIntBetween(0, 2) == 0)
            {
                Map.Entry<String, Predicate<ModelRow>> second = randomRestriction();
                where += " AND " + second.getKey();
                model = model.and(second.getValue());
            }

            List<List<Integer>> expected = new ArrayList<>();
            for (Map.Entry<List<Integer>, ModelRow> row : rows.entrySet())
                if (model.test(row.getValue()))
                    expected.add(row.getKey());

            List<List<Integer>> actual = new ArrayList<>();
            for (UntypedResultSet.Row row : execute("SELECT pk, ck FROM %s WHERE " + where + " ALLOW FILTERING"))
                actual.add(Arrays.asList(row.getInt("pk"), row.getInt("ck")));

            if (!new HashSet<>(actual).equals(new HashSet<>(expected)) || actual.size() != expected.size())
            {
                Set<List<Integer>> wrong = new HashSet<>(actual);
                wrong.addAll(expected);
                wrong.removeIf(k -> actual.contains(k) && expected.contains(k));
                StringBuilder writes = new StringBuilder();
                for (List<Integer> k : wrong)
                    writes.append('\n').append(k).append(": ").append(String.join("; ", history.getOrDefault(k, List.of())));
                assertThat(actual).as("%s (%s), writes to the rows that differ:%s", where, state, writes)
                                  .containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }
}
