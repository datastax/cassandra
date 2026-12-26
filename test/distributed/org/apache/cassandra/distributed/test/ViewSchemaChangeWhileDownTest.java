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

package org.apache.cassandra.distributed.test;

import java.util.concurrent.Callable;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.Test;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;

import static java.util.concurrent.TimeUnit.MINUTES;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

public class ViewSchemaChangeWhileDownTest extends TestBaseImpl
{
    /**
     * A node that learns while it starts that a base table has a new column writes the column to the table's view.
     */
    @Test
    public void testColumnAddedWhileNodeDown() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("materialized_views_enabled", true))
                                           .withInstanceInitializer(BB::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %<s.t " +
                                              "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"));

            cluster.get(2).shutdown().get();
            cluster.schemaChangeIgnoringStoppedInstances(withKeyspace("ALTER TABLE %s.t ADD n int"));
            cluster.get(2).startup();

            // with two replicas in two nodes, each node updates its own view row
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.t (k, v, n) VALUES (1, 1, 1)"), ALL);
            for (int i = 1; i <= 2; i++)
                assertRows(cluster.get(i).executeInternal(withKeyspace("SELECT v, k, n FROM %s.mv")), row(1, 1, 1));
        }
    }

    /** Node 2 joins the ring at its restart once it has the new column. */
    public static class BB
    {
        static void install(ClassLoader classLoader, int node)
        {
            if (node != 2)
                return;
            new ByteBuddy().rebase(StorageService.class)
                           .method(named("joinTokenRing").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void joinTokenRing(@SuperCall Callable<Void> zuper) throws Exception
        {
            KeyspaceMetadata keyspace = appliedKeyspace();
            if (keyspace != null && keyspace.getTableNullable("t") != null)
                await().atMost(1, MINUTES).until(BB::hasNewColumn);
            zuper.call();
        }

        private static boolean hasNewColumn()
        {
            return appliedKeyspace().getTableNullable("t").getColumn(ColumnIdentifier.getInterned("n", false)) != null;
        }

        private static KeyspaceMetadata appliedKeyspace()
        {
            // blocks while a schema change is applied, to the views too
            return Schema.instance.getDistributedSchemaBlocking().getKeyspaces().getNullable(KEYSPACE);
        }
    }
}
