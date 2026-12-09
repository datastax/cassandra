/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The restrictions on the fields of UDT and tuple columns, filtered without any index, on a cluster of 2 nodes with
 * RF 2 and no read repair: the expressions on the fields are serialized to the replicas, and the coordinator applies
 * them again to the rows it reconciles when the replicas disagree.
 */
public class FieldRestrictionsDistributedTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        CLUSTER = init(Cluster.build(2).withConfig(config -> config.set("hinted_handoff_enabled", false)).start());
        CLUSTER.schemaChange(withKeyspace("CREATE TYPE %s.address (city text, zip int)"));
        CLUSTER.schemaChange(withKeyspace("CREATE TYPE %s.person (name text, age int, home frozen<address>)"));
    }

    @AfterClass
    public static void closeCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    private static void createTable(String table)
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int, ck int, s frozen<address> static, " +
                                          "f frozen<address>, p person, t tuple<text, int>, a int, b int, PRIMARY KEY (pk, ck)) " +
                                          "WITH read_repair = 'NONE'"));
    }

    private static void write(String table, String query)
    {
        CLUSTER.coordinator(1).execute(withKeyspace(query.replace("%t", "%s." + table)), ALL);
    }

    private static void writeOnNode(int node, String table, String query)
    {
        CLUSTER.get(node).executeInternal(withKeyspace(query.replace("%t", "%s." + table)));
    }

    /**
     * Checks that a query returns the rows with the given clustering keys, from every coordinator, without and with
     * paging.
     */
    private static void assertRows(ConsistencyLevel cl, String table, String where, Integer... cks)
    {
        String query = withKeyspace("SELECT ck FROM %s." + table + " WHERE " + where + " ALLOW FILTERING");
        for (int coordinator = 1; coordinator <= CLUSTER.size(); coordinator++)
        {
            List<Integer> result = rows(coordinator, cl, table, where);
            assertThat(result).as("%s at %s from node %d", where, cl, coordinator).containsExactlyInAnyOrder(cks);

            List<Integer> paged = new ArrayList<>();
            CLUSTER.coordinator(coordinator).executeWithPaging(query, cl, 1).forEachRemaining(row -> paged.add((Integer) row[0]));
            assertThat(paged).as("%s at %s from node %d with paging", where, cl, coordinator).containsExactlyInAnyOrder(cks);
        }
    }

    private static List<Integer> rows(int coordinator, ConsistencyLevel cl, String table, String where)
    {
        String query = withKeyspace("SELECT ck FROM %s." + table + " WHERE " + where + " ALLOW FILTERING");
        List<Integer> result = new ArrayList<>();
        for (Object[] row : CLUSTER.coordinator(coordinator).execute(query, cl))
            result.add((Integer) row[0]);
        return result;
    }

    @Test
    public void testConsistentReplicas()
    {
        String table = "consistent";
        createTable(table);
        write(table, "INSERT INTO %t (pk, ck, s, f, p, t) VALUES (1, 1, {city: 'Rome', zip: 1}, {city: 'Rome', zip: 100}, " +
                     "{name: 'a', age: 30, home: {city: 'Rome'}}, ('x', 1))");
        write(table, "INSERT INTO %t (pk, ck, f, p, t) VALUES (1, 2, {city: 'Milan', zip: 200}, {name: 'b', age: 40}, ('y', 2))");
        write(table, "INSERT INTO %t (pk, ck, s, f) VALUES (2, 3, {city: 'Paris'}, {zip: 300})");

        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ONE, ALL })
        {
            assertRows(cl, table, "f.city = 'Rome'", 1);
            assertRows(cl, table, "f.zip >= 200", 2, 3);
            assertRows(cl, table, "f.city != 'Rome'", 2);
            assertRows(cl, table, "f.city IS NOT NULL AND p.age > 30", 2);
            assertRows(cl, table, "p.home.city IN ('Rome', 'Milan')", 1);
            assertRows(cl, table, "t.field2 NOT IN (2, 3)", 1);
            assertRows(cl, table, "s.city = 'Rome'", 1, 2);
            assertRows(cl, table, "s.zip IS NOT NULL AND f.zip > 100", 2);
            assertRows(cl, table, "pk = 1 AND t.field1 = 'y'", 2);
        }
    }

    /**
     * Each replica has a newer value that the other one misses: the rows that a replica returns and that no longer
     * match once reconciled are dropped, and a row whose matching fields are on different replicas is returned.
     */
    @Test
    public void testDivergentReplicas()
    {
        String table = "divergent";
        createTable(table);
        write(table, "INSERT INTO %t (pk, ck, f, p, t) VALUES (1, 1, {city: 'Rome', zip: 100}, {name: 'a', age: 30}, ('x', 1))");
        write(table, "INSERT INTO %t (pk, ck, f, p, t) VALUES (1, 2, {city: 'Milan', zip: 200}, {name: 'b', age: 40}, ('y', 2))");
        write(table, "INSERT INTO %t (pk, ck, f, p) VALUES (1, 3, {city: 'Paris', zip: 300}, {name: 'c'})");
        write(table, "INSERT INTO %t (pk, ck) VALUES (1, 4)");

        // newer values of frozen columns, on one replica each
        writeOnNode(1, table, "UPDATE %t SET f = {city: 'Turin', zip: 100} WHERE pk = 1 AND ck = 1");
        writeOnNode(2, table, "UPDATE %t SET f = {city: 'Rome', zip: 200} WHERE pk = 1 AND ck = 2");
        writeOnNode(2, table, "UPDATE %t SET t = ('x', 9) WHERE pk = 1 AND ck = 1");
        assertRows(ALL, table, "f.city = 'Rome'", 2);
        assertRows(ALL, table, "f.city != 'Rome'", 1, 3);
        assertRows(ALL, table, "f.city = 'Rome' AND f.zip = 200", 2);
        assertRows(ALL, table, "f.zip = 100 AND f.city > 'S'", 1);
        assertRows(ALL, table, "t.field2 > 1", 1, 2);
        assertRows(ALL, table, "t.field1 = 'x' AND t.field2 = 1");

        // the fields of a non-frozen UDT are cells of their own, each with its newer value on one replica
        writeOnNode(1, table, "UPDATE %t SET p.name = 'z', a = 1 WHERE pk = 1 AND ck = 3");
        writeOnNode(2, table, "UPDATE %t SET p.age = 50, b = 2 WHERE pk = 1 AND ck = 3");
        writeOnNode(1, table, "UPDATE %t SET p.age = null WHERE pk = 1 AND ck = 2");
        assertRows(ALL, table, "p.name = 'z'", 3);
        assertRows(ALL, table, "p.age IS NOT NULL", 1, 3);
        assertRows(ALL, table, "p.age >= 40", 3);
        assertRows(ALL, table, "p.name != 'c'", 1, 2, 3);
        // two fields of a non-frozen UDT are two mutable targets, as two regular columns: a row that matches with a
        // value from each replica is handled the same way (see the intersect_filtering_query guardrail)
        for (int coordinator = 1; coordinator <= CLUSTER.size(); coordinator++)
            assertThat(rows(coordinator, ALL, table, "p.name = 'z' AND p.age = 50"))
            .isEqualTo(rows(coordinator, ALL, table, "a = 1 AND b = 2"));

        // the nested fields of a non-frozen UDT are in one cell, replaced as a whole
        writeOnNode(1, table, "UPDATE %t SET p.home = {city: 'Rome', zip: 1} WHERE pk = 1 AND ck = 4");
        writeOnNode(2, table, "UPDATE %t SET p.home = {city: 'Milan', zip: 2} WHERE pk = 1 AND ck = 4");
        assertRows(ALL, table, "p.home.city = 'Milan' AND p.home.zip = 2", 4);
        assertRows(ALL, table, "p.home.city = 'Rome'");
        assertRows(ALL, table, "p.home.city = 'Rome' AND p.home.zip = 2");

        // a static column
        writeOnNode(1, table, "UPDATE %t SET s = {city: 'Rome'} WHERE pk = 1");
        writeOnNode(2, table, "UPDATE %t SET s = {city: 'Milan'} WHERE pk = 1");
        assertRows(ALL, table, "s.city = 'Milan'", 1, 2, 3, 4);
        assertRows(ALL, table, "s.city = 'Rome'");
    }
}
