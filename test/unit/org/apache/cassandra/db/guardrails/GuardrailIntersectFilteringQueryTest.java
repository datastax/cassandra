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
package org.apache.cassandra.db.guardrails;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.UnavailableException;

/**
 * Tests the guardrail on filtering queries that intersect mutable columns, {@link Guardrails#intersectFilteringQueryEnabled}.
 */
public class GuardrailIntersectFilteringQueryTest extends GuardrailTester
{
    private static final String WARNING = "Filtering query with intersection on mutable columns";

    @Before
    public void setupTest()
    {
        // the reads need reconciliation only with several replicas
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '2'}");
        createTable("CREATE TABLE %s (k int, c int, st int static, a int, b int, PRIMARY KEY (k, c))");
    }

    @After
    public void teardownTest()
    {
        schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}");
    }

    @Test
    public void testDisjunctions() throws Throwable
    {
        assertWarns(() -> select("a = 1 AND b = 2"), WARNING);
        assertWarns(() -> select("st = 1 AND a = 2"), WARNING);
        assertWarns(() -> select("a = 1 AND (b = 2 OR st = 1)"), WARNING);
        assertWarns(() -> select("(st = 1 AND a = 1) OR b = 2"), WARNING);

        // the branches of a disjunction aren't intersected
        assertValid(() -> select("a = 1 OR b = 2"));
        assertValid(() -> select("st = 1 OR a = 2"));
    }

    private void select(String where)
    {
        try
        {
            execute(userClientState, "SELECT * FROM %s WHERE " + where + " ALLOW FILTERING", ConsistencyLevel.QUORUM);
        }
        catch (UnavailableException e)
        {
            // the second replica doesn't exist, and the guardrail is checked before the read
        }
    }
}
