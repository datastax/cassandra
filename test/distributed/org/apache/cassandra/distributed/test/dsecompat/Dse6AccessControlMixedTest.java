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

package org.apache.cassandra.distributed.test.dsecompat;

import java.lang.reflect.InvocationTargetException;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The startup check of the DSE access controls on a node upgraded to the DSE 6 mode next to an HCD 1.2 node speaking
 * the pre-4.0 dialect: a row-level grant written through the peer refuses the start when this node's replica holds it;
 * one held by the peer alone is left to the preflight report of that node. {@code system_auth} has one replica here.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6AccessControlMixedTest extends DseDialectTestBase
{
    private static final int UPGRADED = 1;
    private static final int HCD = 2;

    @Test
    public void theStartupCheckReadsThisNodesReplica() throws Throwable
    {
        dse6TestCase(2)
        .nodesToUpgrade(UPGRADED)
        .setup(cluster -> {})
        .runAfterNodeUpgrade((cluster, node) -> {
            assertThat(startupCheck()).isNull();

            String held = grantHeldBy(cluster, UPGRADED);
            assertThat(startupCheck()).isEqualTo("storage_compatibility_mode DSE_6_8 refuses starting with DSE " +
                                                 "access controls: this software does not enforce them; found: " +
                                                 "[row-level grant role '" + held + "' on " +
                                                 "rows/top_secret/data/ks1/table1: [SELECT]]");
            cluster.coordinator(HCD).execute("DELETE FROM system_auth.role_permissions WHERE role = ?", ALL, held);

            grantHeldBy(cluster, HCD);
            assertThat(startupCheck()).isNull();
        })
        .run();
    }

    /** Writes a row-level grant, through the HCD 1.2 node, for a role whose partition only {@code node} holds. */
    private static String grantHeldBy(UpgradeableCluster cluster, int node)
    {
        int other = node == UPGRADED ? HCD : UPGRADED;
        for (int i = 0; i < 64; i++)
        {
            String candidate = "analyst" + i;
            cluster.coordinator(HCD).execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) " +
                                             "VALUES (?, 'rows/top_secret/data/ks1/table1', {'SELECT'})",
                                             ALL, candidate);
            String select = "SELECT role FROM system_auth.role_permissions WHERE role = '" + candidate + '\'';
            if (cluster.get(node).executeInternal(select).length == 1 &&
                cluster.get(other).executeInternal(select).length == 0)
                return candidate;
            cluster.coordinator(HCD).execute("DELETE FROM system_auth.role_permissions WHERE role = ?", ALL, candidate);
        }
        throw new AssertionError("no role held by node " + node + " only");
    }

    /**
     * Runs the check inside the upgraded instance (by reflection: test classes are not shared with the instances of
     * this harness) and returns the refusal text, or null when the check accepts the start.
     */
    private static String startupCheck()
    {
        ClassLoader classLoader = instanceClassLoader(UPGRADED);
        try
        {
            Class<?> check = Class.forName("org.apache.cassandra.service.DseAccessControlCheck", true, classLoader);
            check.getMethod("verifyAtStartup").invoke(null);
            return null;
        }
        catch (InvocationTargetException e)
        {
            Throwable cause = e.getCause();
            if (cause.getClass().getName().equals("org.apache.cassandra.exceptions.StartupException"))
                return cause.getMessage();
            throw new AssertionError("the startup check failed", cause);
        }
        catch (ReflectiveOperationException e)
        {
            throw new AssertionError(e);
        }
    }
}
