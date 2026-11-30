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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The reverse permissions index of a {@code system_auth} that came from DataStax Enterprise (role_permissions with
 * DSE's {@code grantables} column, grants without an index entry) is filled by each node after a start without the
 * mode, again until the fill succeeds; until a node has filled it, a dropped table finds its roles in the permissions.
 */
public class Dse6ResourceIndexFillTest extends TestBaseImpl
{
    @Test
    public void indexIsFilledAfterTheStartsWithoutTheMode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("authenticator", "PasswordAuthenticator")
                                                             .set("authorizer", "CassandraAuthorizer"))
                                           .start()))
        {
            cluster.schemaChange("ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t1 (k int PRIMARY KEY)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t2 (k int PRIMARY KEY)"));
            // system_auth as DSE defines it: role_permissions has the grantables column, DSE's grants have no index entry
            cluster.get(1).runOnInstance(() -> Schema.instance.transform(schema -> {
                KeyspaceMetadata auth = schema.getNullable(SchemaConstants.AUTH_KEYSPACE_NAME);
                TableMetadata permissions = auth.tables.getNullable(AuthKeyspace.ROLE_PERMISSIONS);
                TableMetadata dse = permissions.unbuild().addRegularColumn("grantables", SetType.getInstance(UTF8Type.instance, true)).build();
                return schema.withAddedOrUpdated(auth.withSwapped(auth.tables.withSwapped(dse)));
            }));
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> cluster.stream().allMatch(i -> i.callOnInstance(() -> Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                                                                     AuthKeyspace.ROLE_PERMISSIONS)
                                                                                                      .regularColumns().size() == 2)));
            for (String table : new String[]{ "t1", "t2" })
                cluster.coordinator(1).execute(String.format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('r', 'data/%s/%s', {'SELECT'})",
                                                             KEYSPACE, table), ALL);

            // the nodes have not filled the index: a dropped table finds its roles in the permissions
            cluster.schemaChange(withKeyspace("DROP TABLE %s.t1"));
            assertThat(permissionRows(cluster, "t1")).isZero();

            // node 1 starts alone: the fill fails and is tried again
            for (int i = 3; i >= 1; i--)
                cluster.get(i).shutdown().get();
            cluster.get(1).startup();
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> !cluster.get(1).logs().grep("Filling system_auth.resource_role_permissons_index failed, rescheduling").getResult().isEmpty());
            assertThat(filled(cluster.get(1))).isFalse();

            cluster.get(2).startup();
            cluster.get(3).startup();
            await().atMost(2, TimeUnit.MINUTES).until(() -> cluster.stream().allMatch(Dse6ResourceIndexFillTest::filled));
            // on a thread of its own, not the one of OptionalTasks
            for (IInvokableInstance instance : cluster)
                await().atMost(1, TimeUnit.MINUTES)
                       .untilAsserted(() -> assertThat(instance.logs().grep("ResourceIndexFill:1\\] .* - Filled system_auth.resource_role_permissons_index").getResult()).hasSize(1));
            assertThat(cluster.coordinator(1).execute(String.format("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'data/%s/t2'",
                                                                    KEYSPACE), ALL)).hasDimensions(1, 1);

            // once filled, the index finds the roles of a dropped table
            cluster.schemaChange(withKeyspace("DROP TABLE %s.t2"));
            assertThat(permissionRows(cluster, "t2")).isZero();
        }
    }

    private static int permissionRows(Cluster cluster, String table)
    {
        return cluster.coordinator(1).execute(String.format("SELECT * FROM system_auth.role_permissions WHERE role = 'r' AND resource = 'data/%s/%s'",
                                                            KEYSPACE, table), ALL).length;
    }

    private static boolean filled(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX));
    }
}
