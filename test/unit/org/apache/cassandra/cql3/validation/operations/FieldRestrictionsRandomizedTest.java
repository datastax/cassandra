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
package org.apache.cassandra.cql3.validation.operations;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.Row;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Random rows and random restrictions on the fields of UDT and tuple columns, filtered without any index and checked
 * against a model of the table kept by the test.
 * <p>
 * What varies: the values of the fields, with unset fields and null columns; how they are written (whole values,
 * single fields of the non-frozen UDT, deletions); the fields, the operators, the operands and the number of AND-ed
 * restrictions of each query; the page size. The queries run with the data in the memtable, in several SSTables and
 * after a compaction.
 * <p>
 * The table has a frozen UDT, a non-frozen UDT, a tuple and a static frozen UDT, and partitions of several rows.
 */
public class FieldRestrictionsRandomizedTest extends CQLTester
{
    private static final int PARTITIONS = 12;
    private static final int ROWS_PER_PARTITION = 8;
    private static final int WRITES = 600;
    private static final int QUERIES = 150;

    private static final String[] CITIES = { "", "A", "Milan", "Paris", "Rome", "rome" };
    private static final Integer[] ZIPS = { 0, 1, 2, 3, 4 };
    private static final Double[] LATS = { 1.0, 2.0, 3.0 };

    /** The restricted fields: the path in CQL, and the values the field takes. */
    private enum Field
    {
        F_CITY("f.city", CITIES), F_ZIP("f.zip", ZIPS), F_LAT("f.loc.lat", LATS),
        N_CITY("n.city", CITIES), N_ZIP("n.zip", ZIPS), N_LAT("n.loc.lat", LATS),
        T_1("t.field1", CITIES), T_2("t.field2", ZIPS),
        S_CITY("s.city", CITIES), S_ZIP("s.zip", ZIPS);

        final String path;
        final Comparable<?>[] values;

        Field(String path, Comparable<?>[] values)
        {
            this.path = path;
            this.values = values;
        }

        boolean isStatic()
        {
            return path.startsWith("s.");
        }
    }

    private static final String[] OPERATORS = { "=", "!=", "<", "<=", ">", ">=", "IN", "NOT IN", "IS NOT NULL" };

    /** The model: the values of the fields of each row ({@code null} or absent when unset), by partition and row. */
    private final Map<Integer, Map<Field, Comparable<?>>> statics = new HashMap<>();
    private final Map<List<Integer>, Map<Field, Comparable<?>>> rows = new TreeMap<>((a, b) -> {
        int cmp = a.get(0).compareTo(b.get(0));
        return cmp != 0 ? cmp : a.get(1).compareTo(b.get(1));
    });

    private int flushes;

    @BeforeClass
    public static void setUpNetwork()
    {
        // for the paging
        requireNetwork();
    }

    @Test
    public void testRandomRestrictions() throws Throwable
    {
        String geo = createType("CREATE TYPE %s (lat double, lon double)");
        String address = createType("CREATE TYPE %s (city text, zip int, loc frozen<" + geo + ">)");
        createTable("CREATE TABLE %s (pk int, ck int, s frozen<" + address + "> static, f frozen<" + address + ">, n " + address + ", " +
                    "t tuple<text, int>, PRIMARY KEY (pk, ck))");
        // the tombstones of the deleted fields and columns are compared with the live values of the other SSTables
        disableCompaction();
        afterTableCreated();

        // every row exists, so that the model doesn't depend on the liveness of the rows
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            statics.put(pk, new HashMap<>());
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            {
                execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", pk, ck);
                rows.put(Arrays.asList(pk, ck), new HashMap<>());
            }
        }

        for (int i = 0; i < WRITES; i++)
        {
            write();
            // several SSTables, with rows whose fields are spread over them
            if (i % (WRITES / 4) == WRITES / 4 - 1 && i < WRITES - 1)
            {
                flush();
                afterFlush(++flushes);
            }
        }

        checkQueries("memtable and SSTables");
        flush();
        checkQueries("SSTables");
        compact();
        checkQueries("compacted");
    }

    /**
     * Called once the table is created, before any write: for the subclasses that create indexes. The paths of the
     * fields of the table are those of {@link #fieldPaths()}.
     */
    protected void afterTableCreated()
    {
        // nothing to do by default
    }

    /**
     * Called after each of the flushes done between the writes.
     *
     * @param count the number of flushes so far
     */
    protected void afterFlush(int count) throws Throwable
    {
        // nothing to do by default
    }

    /**
     * @return the paths of the restricted fields, in CQL form
     */
    protected static List<String> fieldPaths()
    {
        List<String> paths = new ArrayList<>();
        for (Field field : Field.values())
            paths.add(field.path);
        return paths;
    }

    private void write()
    {
        int pk = getRandom().nextIntBetween(0, PARTITIONS - 1);
        int ck = getRandom().nextIntBetween(0, ROWS_PER_PARTITION - 1);
        Map<Field, Comparable<?>> row = rows.get(Arrays.asList(pk, ck));
        switch (getRandom().nextIntBetween(0, 6))
        {
            case 0: // the whole frozen UDT, or null
                writeAddress("f", "pk = ? AND ck = ?", row, Field.F_CITY, Field.F_ZIP, Field.F_LAT, pk, ck);
                break;
            case 1: // the whole non-frozen UDT, or null
                writeAddress("n", "pk = ? AND ck = ?", row, Field.N_CITY, Field.N_ZIP, Field.N_LAT, pk, ck);
                break;
            case 2: // one field of the non-frozen UDT, possibly null
            {
                Field field = getRandom().nextBoolean() ? Field.N_CITY : Field.N_ZIP;
                Comparable<?> value = randomValueOrNull(field);
                execute("UPDATE %s SET " + field.path + " = ? WHERE pk = ? AND ck = ?", value, pk, ck);
                row.put(field, value);
                break;
            }
            case 3: // the nested field of the non-frozen UDT, a frozen value
            {
                Comparable<?> lat = getRandom().nextIntBetween(0, 3) == 0 ? null : randomValueOrNull(Field.N_LAT);
                if (lat == null && getRandom().nextBoolean())
                    execute("UPDATE %s SET n.loc = null WHERE pk = ? AND ck = ?", pk, ck);
                else
                    execute("UPDATE %s SET n.loc = {lat: " + literal(lat) + "} WHERE pk = ? AND ck = ?", pk, ck);
                row.put(Field.N_LAT, lat);
                break;
            }
            case 4: // the tuple, or null
            {
                if (getRandom().nextIntBetween(0, 5) == 0)
                {
                    execute("UPDATE %s SET t = null WHERE pk = ? AND ck = ?", pk, ck);
                    row.put(Field.T_1, null);
                    row.put(Field.T_2, null);
                }
                else
                {
                    Comparable<?> first = randomValueOrNull(Field.T_1);
                    Comparable<?> second = randomValueOrNull(Field.T_2);
                    execute("UPDATE %s SET t = (" + literal(first) + ", " + literal(second) + ") WHERE pk = ? AND ck = ?", pk, ck);
                    row.put(Field.T_1, first);
                    row.put(Field.T_2, second);
                }
                break;
            }
            default: // the static UDT, or null
                writeAddress("s", "pk = ?", statics.get(pk), Field.S_CITY, Field.S_ZIP, null, pk);
        }
    }

    private void writeAddress(String column, String where, Map<Field, Comparable<?>> row, Field city, Field zip, Field lat, Object... key)
    {
        if (getRandom().nextIntBetween(0, 5) == 0)
        {
            execute("UPDATE %s SET " + column + " = null WHERE " + where, key);
            row.put(city, null);
            row.put(zip, null);
            if (lat != null)
                row.put(lat, null);
            return;
        }

        Comparable<?> cityValue = randomValueOrNull(city);
        Comparable<?> zipValue = randomValueOrNull(zip);
        Comparable<?> latValue = lat == null ? null : randomValueOrNull(lat);
        String loc = latValue == null && getRandom().nextBoolean() ? "null" : "{lat: " + literal(latValue) + '}';
        execute("UPDATE %s SET " + column + " = {city: " + literal(cityValue) + ", zip: " + literal(zipValue) + ", loc: " + loc + "} WHERE " + where, key);
        row.put(city, cityValue);
        row.put(zip, zipValue);
        if (lat != null)
            row.put(lat, latValue);
    }

    private Comparable<?> randomValueOrNull(Field field)
    {
        return getRandom().nextIntBetween(0, 3) == 0 ? null : randomValue(field);
    }

    private Comparable<?> randomValue(Field field)
    {
        return field.values[getRandom().nextIntBetween(0, field.values.length - 1)];
    }

    private static String literal(Comparable<?> value)
    {
        if (value == null)
            return "null";
        return value instanceof String ? '\'' + value.toString() + '\'' : value.toString();
    }

    /** A restriction on a field: its CQL form, its bound values and its evaluation on a value of the model. */
    private class Restriction
    {
        final Field field;
        final String operator;
        final List<Comparable<?>> operands = new ArrayList<>();
        final boolean bound;

        Restriction(Field field)
        {
            this(field, OPERATORS[getRandom().nextIntBetween(0, OPERATORS.length - 1)]);
        }

        Restriction(Field field, String operator)
        {
            this.field = field;
            this.operator = operator;
            bound = getRandom().nextBoolean();
            int count = operator.endsWith("IN") ? getRandom().nextIntBetween(0, 3) : operator.equals("IS NOT NULL") ? 0 : 1;
            for (int i = 0; i < count; i++)
                operands.add(randomValue(field));
        }

        String toCQL(List<Object> values)
        {
            if (operator.equals("IS NOT NULL"))
                return field.path + " IS NOT NULL";

            List<String> terms = new ArrayList<>();
            for (Comparable<?> operand : operands)
            {
                if (bound)
                    values.add(operand);
                terms.add(bound ? "?" : literal(operand));
            }
            return operator.endsWith("IN")
                   ? field.path + ' ' + operator + " (" + String.join(", ", terms) + ')'
                   : field.path + ' ' + operator + ' ' + terms.get(0);
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        boolean isSatisfiedBy(Comparable value)
        {
            // an empty NOT IN is no restriction
            if (operator.equals("NOT IN") && operands.isEmpty())
                return true;

            // a field without a value satisfies no other restriction
            if (value == null)
                return false;

            switch (operator)
            {
                case "IS NOT NULL":
                    return true;
                case "IN":
                    return operands.contains(value);
                case "NOT IN":
                    return !operands.contains(value);
                default:
                    int cmp = value.compareTo(operands.get(0));
                    switch (operator)
                    {
                        case "=":
                            return cmp == 0;
                        case "!=":
                            return cmp != 0;
                        case "<":
                            return cmp < 0;
                        case "<=":
                            return cmp <= 0;
                        case ">":
                            return cmp > 0;
                        default:
                            return cmp >= 0;
                    }
            }
        }
    }

    private void checkQueries(String state) throws Throwable
    {
        for (int i = 0; i < QUERIES; i++)
        {
            List<Restriction> restrictions = new ArrayList<>();
            List<String> clauses = new ArrayList<>();
            List<Object> values = new ArrayList<>();
            // CQL accepts a single restriction per field, or its two bounds: each field is restricted once, and a
            // lower bound sometimes gets its upper bound (possibly an empty range)
            List<Field> fields = new ArrayList<>(Arrays.asList(Field.values()));
            int count = getRandom().nextIntBetween(1, 3);
            for (int j = 0; j < count; j++)
            {
                Field field = fields.remove(getRandom().nextIntBetween(0, fields.size() - 1));
                Restriction restriction = new Restriction(field);
                restrictions.add(restriction);
                if (restriction.operator.startsWith(">") && getRandom().nextBoolean())
                    restrictions.add(new Restriction(field, getRandom().nextBoolean() ? "<" : "<="));
            }
            for (Restriction restriction : restrictions)
                clauses.add(restriction.toCQL(values));
            String query = "SELECT pk, ck FROM %s WHERE " + String.join(" AND ", clauses) + " ALLOW FILTERING";

            List<List<Integer>> expected = new ArrayList<>();
            for (Map.Entry<List<Integer>, Map<Field, Comparable<?>>> row : rows.entrySet())
            {
                boolean satisfied = true;
                for (Restriction restriction : restrictions)
                {
                    Map<Field, Comparable<?>> source = restriction.field.isStatic() ? statics.get(row.getKey().get(0)) : row.getValue();
                    satisfied &= restriction.isSatisfiedBy(source.get(restriction.field));
                }
                if (satisfied)
                    expected.add(row.getKey());
            }

            List<List<Integer>> actual = new ArrayList<>();
            for (UntypedResultSet.Row row : execute(query, values.toArray()))
                actual.add(Arrays.asList(row.getInt("pk"), row.getInt("ck")));
            assertThat(actual).as("%s with %s (%s)", query, values, state).containsExactlyInAnyOrderElementsOf(expected);

            // one query in five with paging, which is slower
            if (i % 5 == 0)
            {
                int pageSize = getRandom().nextIntBetween(1, 20);
                List<List<Integer>> paged = new ArrayList<>();
                for (Row row : executeNetWithPaging(query, pageSize, values.toArray()))
                    paged.add(Arrays.asList(row.getInt("pk"), row.getInt("ck")));
                assertThat(paged).as("%s with %s and page size %d (%s)", query, values, pageSize, state)
                                 .containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }
}
