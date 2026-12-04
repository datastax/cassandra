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

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.auth.DataResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.auth.RoleResource;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The reverse permissions index of a {@code system_auth} that came from DataStax Enterprise (role_permissions with
 * DSE's {@code grantables} column, grants without an index entry) is filled by each node after a start without the
 * mode, again until the fill succeeds; until a node has filled it, a dropped table finds its roles in the permissions.
 * After an upgrade from DSE 5.1, which has no {@code grantables} column, the nodes that ran in the mode fill it.
 * <p>
 * The nodes are of this software only: a node in {@code DSE_6} mode needs no DSE peer to keep DSE's {@code system_auth}.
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
            // on a thread of its own (named nodeN_ResourceIndexFill:M by the thread prefix of the instances), shut down
            // once filled
            for (IInvokableInstance instance : cluster)
                await().atMost(1, TimeUnit.MINUTES)
                       .untilAsserted(() -> assertThat(instance.logs()
                                                               .grep("_ResourceIndexFill:[0-9]+\\] .* - Filled " +
                                                                     "system_auth.resource_role_permissons_index")
                                                               .getResult()).hasSize(1));
            await().atMost(1, TimeUnit.MINUTES).until(() -> !fillThreadAlive());
            assertRows(cluster.coordinator(1).execute(indexedRoles("t2"), ALL), row("r"));

            // once filled, the index finds the roles of a dropped table
            cluster.schemaChange(withKeyspace("DROP TABLE %s.t2"));
            assertThat(permissionRows(cluster, "t2")).isZero();
        }
    }

    @Test
    public void indexIsCreatedAndFilledAtTheFirstStartWithoutTheMode() throws Throwable
    {
        // the schema freeze of the mode is lifted for the DDL
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
             Cluster cluster = Cluster.build(3)
                                      .withInstanceInitializer(DseSystemAuth::install)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("authenticator", "PasswordAuthenticator")
                                                        .set("authorizer", "CassandraAuthorizer")
                                                        .set("storage_compatibility_mode", "HCD_1")
                                                        .set("uuid_sstable_identifiers_enabled", false))
                                      .createWithoutStarting())
        {
            // the first start stands for DSE: it creates system_auth with DSE's tables, on storage settings DSE
            // reads, and fills nothing. It is made without the mode, which refuses the bootstrap of a new node
            DseSystemAuth.State.enabled = true;
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION,
                                                              InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION))
            {
                cluster.startup();
            }
            finally
            {
                DseSystemAuth.State.enabled = false;
            }
            init(cluster);
            cluster.schemaChange("ALTER KEYSPACE system_auth WITH replication = " +
                                 "{'class': 'SimpleStrategy', 'replication_factor': 3}");
            for (String table : new String[]{ "t1", "t2", "t3" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY)"));

            // a restart in the mode, with this software's definition, keeps DSE's tables and columns. The nodes start
            // one by one: the first ones, whose cluster-wide read of the DSE access controls cannot reach LOCAL_QUORUM,
            // check their own replica
            try (WithProperties localCheck = new WithProperties()
                                             .set(STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
            {
                restart(cluster, InternodeCompatibilityMode.DSE_6);
            }
            for (IInvokableInstance instance : cluster)
            {
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::tablesDseLacks)).isEmpty();
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::dseColumns)).isTrue();
            }

            // grants made in the mode through the authorizer, as GRANT makes them, and one written as DSE writes it
            cluster.get(1).runOnInstance(() -> grant("SELECT", "t1"));
            cluster.get(2).runOnInstance(() -> grant("MODIFY", "t2"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO system_auth.role_permissions (role, resource, " +
                                                        "permissions) VALUES ('r', 'data/%s/t3', {'SELECT'})"), ALL);

            // in the mode nothing is filled, and a dropped table finds its roles in the permissions
            cluster.schemaChange(withKeyspace("DROP TABLE %s.t1"));
            assertThat(permissionRows(cluster, "t1")).isZero();
            for (IInvokableInstance instance : cluster)
            {
                assertThat(filled(instance)).isFalse();
                assertThat(instance.logs().grep("Fill(ing|ed) system_auth.resource_role_permissons_index").getResult())
                .isEmpty();
            }
            assertThat(fillThreadAlive()).isFalse();

            // the first start without the mode creates the tables DSE lacks and fills the index, keeping DSE's
            // columns. The upgrade marker the mode wrote is ignored through
            // cassandra.storage_compatibility_mode.ignore_dse_peers; DSE_6 sets
            // cassandra.trie_index_format_version, which a start without the mode does not need
            try (WithProperties none = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                           .set(STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS, true))
            {
                restart(cluster, InternodeCompatibilityMode.NONE);
                await().atMost(2, TimeUnit.MINUTES)
                       .until(() -> cluster.stream().allMatch(Dse6ResourceIndexFillTest::filled));
            }
            String filled = "Filled system_auth.resource_role_permissons_index with an entry for each of the 2 rows " +
                            "of role_permissions";
            for (IInvokableInstance instance : cluster)
            {
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::tablesDseLacks))
                .containsExactlyInAnyOrder(AuthKeyspace.RESOURCE_ROLE_INDEX, AuthKeyspace.NETWORK_PERMISSIONS);
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::dseColumns)).isTrue();
                // logged after the fill is recorded
                await().atMost(1, TimeUnit.MINUTES)
                       .untilAsserted(() -> assertThat(instance.logs().grep(filled).getResult()).hasSize(1));
            }
            for (String table : new String[]{ "t2", "t3" })
                assertRows(cluster.coordinator(1).execute(indexedRoles(table), ALL), row("r"));

            // once filled, the index finds the roles of a dropped table, granted in the mode or by DSE
            for (String table : new String[]{ "t2", "t3" })
            {
                cluster.schemaChange(withKeyspace("DROP TABLE %s." + table));
                assertThat(permissionRows(cluster, table)).isZero();
            }
        }
    }

    /**
     * After an upgrade from DSE 5.1, whose role_permissions has no {@code grantables} column: each node records in the
     * mode that it owes the fill, and fills the index at its first start without the mode.
     */
    @Test
    public void indexIsFilledAtTheFirstStartWithoutTheModeAfterAnUpgradeFromDse51() throws Throwable
    {
        // the schema freeze of the mode is lifted for the DDL; node 3 runs in the mode with another authorizer, and
        // owes the fill all the same
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
             Cluster cluster = Cluster.build(3)
                                      .withInstanceInitializer((classLoader, node) -> {
                                          DseSystemAuth.install(classLoader, node);
                                          Dse51NewNodes.install(classLoader, node);
                                      })
                                      .withConfig(c -> {
                                          c.with(NETWORK, GOSSIP)
                                           .set("authenticator", "PasswordAuthenticator")
                                           .set("authorizer", c.num() == 3 ? "AllowAllAuthorizer"
                                                                           : "CassandraAuthorizer");
                                          Dse51NewNodes.configure(c);
                                      })
                                      .createWithoutStarting())
        {
            // the nodes stand for upgraded DSE 5.1 nodes, in the mode from their first start on (the mode refuses the
            // sstables a first start without it would write): system_auth with DSE 5.1's tables, nothing filled. The
            // first ones to start, whose cluster-wide read of the DSE access controls cannot reach LOCAL_QUORUM,
            // check their own replica
            DseSystemAuth.State.enabled = true;
            DseSystemAuth.State.dse51 = true;
            try (WithProperties localCheck = new WithProperties()
                                             .set(STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
            {
                cluster.startup();
            }
            finally
            {
                DseSystemAuth.State.enabled = false;
                DseSystemAuth.State.dse51 = false;
            }
            init(cluster);
            cluster.schemaChange("ALTER KEYSPACE system_auth WITH replication = " +
                                 "{'class': 'SimpleStrategy', 'replication_factor': 3}");
            for (String table : new String[]{ "t1", "t2", "t3" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY)"));

            // a restart in the mode keeps the record, written once
            try (WithProperties localCheck = new WithProperties()
                                             .set(STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true))
            {
                restart(cluster, InternodeCompatibilityMode.DSE_5_1);
            }
            String authorizer = cluster.get(3).callOnInstance(() -> DatabaseDescriptor.getAuthorizer()
                                                                                      .getClass()
                                                                                      .getSimpleName());
            assertThat(authorizer).isEqualTo("AllowAllAuthorizer");
            for (IInvokableInstance instance : cluster)
            {
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::tablesDseLacks)).isEmpty();
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::anyDseColumn)).isFalse();
                assertThat(fillOwed(instance)).isTrue();
                assertThat(instance.logs().grep("system_auth.resource_role_permissons_index may lack grants DSE " +
                                                "5.1 made: this node fills it once it runs with " +
                                                "storage_compatibility_mode UPGRADING \\(or a later " +
                                                "mode\\)").getResult())
                .hasSize(1);
            }

            // grants made in the mode through the authorizer, and one written as DSE 5.1 writes it
            cluster.get(1).runOnInstance(() -> grant("SELECT", "t1"));
            cluster.get(2).runOnInstance(() -> grant("MODIFY", "t2"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO system_auth.role_permissions (role, resource, " +
                                                        "permissions) VALUES ('r', 'data/%s/t3', {'SELECT'})"), ALL);

            // in the mode nothing is filled, and a dropped table finds its roles in the permissions
            cluster.schemaChange(withKeyspace("DROP TABLE %s.t1"));
            assertThat(permissionRows(cluster, "t1")).isZero();
            for (IInvokableInstance instance : cluster)
                assertThat(filled(instance)).isFalse();

            // the first start without the mode creates the index and fills it, node 3 back on CassandraAuthorizer; the
            // record survived the restart
            cluster.get(3).config().set("authorizer", "CassandraAuthorizer");
            try (WithProperties none = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS, true))
            {
                restart(cluster, InternodeCompatibilityMode.NONE);
                await().atMost(2, TimeUnit.MINUTES)
                       .until(() -> cluster.stream().allMatch(Dse6ResourceIndexFillTest::filled));
            }
            for (IInvokableInstance instance : cluster)
            {
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::tablesDseLacks))
                .contains(AuthKeyspace.RESOURCE_ROLE_INDEX);
                assertThat(instance.callOnInstance(Dse6ResourceIndexFillTest::anyDseColumn)).isFalse();
                // the record is kept once the fill is recorded
                assertThat(fillOwed(instance)).isTrue();
            }
            // the fill runs once on each node, logged before its thread ends
            await().atMost(1, TimeUnit.MINUTES).until(() -> !fillThreadAlive());
            for (IInvokableInstance instance : cluster)
                assertThat(instance.logs().grep("Filled system_auth.resource_role_permissons_index").getResult())
                .hasSize(1);
            for (String table : new String[]{ "t2", "t3" })
                assertRows(cluster.coordinator(1).execute(indexedRoles(table), ALL), row("r"));

            // once filled, the index finds the roles of a dropped table, granted in the mode or by DSE 5.1
            for (String table : new String[]{ "t2", "t3" })
            {
                cluster.schemaChange(withKeyspace("DROP TABLE %s." + table));
                assertThat(permissionRows(cluster, table)).isZero();
            }
        }
    }

    private static void restart(Cluster cluster, InternodeCompatibilityMode mode) throws Exception
    {
        for (int i = 3; i >= 1; i--)
            cluster.get(i).shutdown().get();
        for (IInvokableInstance instance : cluster)
        {
            instance.config().set("storage_compatibility_mode",
                                  mode.isDse6() ? "DSE_6_8" : mode.isDse51() ? "DSE_5_1" : "UPGRADING");
            instance.startup();
        }
    }

    private static String indexedRoles(String table)
    {
        return withKeyspace("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = 'data/%s/" +
                            table + '\'');
    }

    /** The tables DSE lacks that this software creates in every storage mode. */
    private static List<String> tablesDseLacks()
    {
        List<String> tables = new ArrayList<>();
        for (String table : new String[]{ AuthKeyspace.RESOURCE_ROLE_INDEX, AuthKeyspace.NETWORK_PERMISSIONS })
        {
            if (Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, table) != null)
                tables.add(table);
        }
        return tables;
    }

    /** Whether role_permissions has the columns only DSE defines. */
    private static boolean dseColumns()
    {
        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS);
        return permissions.getColumn(ColumnIdentifier.getInterned("grantables", true)) != null &&
               permissions.getColumn(ColumnIdentifier.getInterned("restricted", true)) != null;
    }

    /** Whether role_permissions has any of the columns only DSE 6 defines. */
    private static boolean anyDseColumn()
    {
        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS);
        return permissions.getColumn(ColumnIdentifier.getInterned("grantables", true)) != null ||
               permissions.getColumn(ColumnIdentifier.getInterned("restricted", true)) != null;
    }

    /** Whether a thread of the fill is alive in any instance of this JVM. */
    private static boolean fillThreadAlive()
    {
        return Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.getName().contains("_ResourceIndexFill:"));
    }

    /**
     * The authorizer's part of a GRANT statement: grants a permission on a table of the test keyspace to the role r
     * (which is not created: the authorizer does not check it).
     */
    private static void grant(String permission, String table)
    {
        DatabaseDescriptor.getAuthorizer().grant(AuthenticatedUser.SYSTEM_USER,
                                                 EnumSet.of(Permission.valueOf(permission)),
                                                 DataResource.table(KEYSPACE, table),
                                                 RoleResource.role("r"));
    }

    /**
     * While enabled, makes {@link AuthKeyspace#metadata()} return the tables and columns of DSE 6.9.26's system_auth
     * (roles, role_members and role_permissions with grantables and restricted; table parameters are this software's),
     * or with {@code dse51} those of DSE 5.1.51's (role_permissions without them), and {@code CassandraAuthorizer}
     * schedule no fill.
     */
    public static class DseSystemAuth
    {
        static void install(ClassLoader cl, int node)
        {
            new ByteBuddy().rebase(AuthKeyspace.class)
                           .method(named("metadata")).intercept(MethodDelegation.to(DseSystemAuth.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(CassandraAuthorizer.class)
                           .method(named("fillsResourceIndex")).intercept(MethodDelegation.to(DseSystemAuth.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static boolean fillsResourceIndex(@SuperCall Callable<Boolean> real) throws Exception
        {
            return !State.enabled && real.call();
        }

        @SuppressWarnings("unused")
        public static KeyspaceMetadata metadata(@SuperCall Callable<KeyspaceMetadata> real) throws Exception
        {
            KeyspaceMetadata auth = real.call();
            if (!State.enabled)
                return auth;
            SetType<String> names = SetType.getInstance(UTF8Type.instance, true);
            TableMetadata dse = auth.tables.getNullable(AuthKeyspace.ROLE_PERMISSIONS);
            if (!State.dse51)
                dse = dse.unbuild().addRegularColumn("grantables", names).addRegularColumn("restricted", names).build();
            return auth.withSwapped(auth.tables.without(AuthKeyspace.RESOURCE_ROLE_INDEX)
                                               .without(AuthKeyspace.NETWORK_PERMISSIONS)
                                               .withSwapped(dse));
        }

        @Shared
        public static class State
        {
            public static volatile boolean enabled;
            public static volatile boolean dse51;
        }
    }

    private static int permissionRows(Cluster cluster, String table)
    {
        return cluster.coordinator(1).execute(String.format("SELECT * FROM system_auth.role_permissions WHERE role = 'r' AND resource = 'data/%s/%s'",
                                                            KEYSPACE, table), ALL).length;
    }

    private static boolean fillOwed(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                         CassandraAuthorizer.RESOURCE_INDEX_FILL_OWED));
    }

    private static boolean filled(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX));
    }
}
