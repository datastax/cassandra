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

package org.apache.cassandra.auth;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.metrics.LatencyMetrics;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.lang.String.format;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CassandraAuthorizer} and the reverse index {@code system_auth.resource_role_permissons_index} in the DSE 6
 * compatibility mode, where {@code system_auth} keeps DSE 6's definition: the index is maintained when that definition
 * has it (as without the mode); when it has none (as in DSE 6.9.26), GRANT and REVOKE update the permissions only
 * and the roles holding permissions on a dropped resource are found in the permissions themselves.
 * <p>
 * The test without the index removes the table from this JVM's schema, as DSE's definition lacks it, and adds it back.
 * <p>
 * The index of a {@code system_auth} that came from DSE is filled without the mode, and until then the roles holding
 * permissions on a dropped resource are found in the permissions.
 * <p>
 * In the mode, which freezes roles and permissions unless allow_ddl is set (as here), the permissions DSE 6 does not
 * have ({@code UNMASK}, {@code SELECT_MASKED}) are left out of data resources with a warning.
 */
public class CassandraAuthorizerDse6Test extends CQLTester
{
    private static WithProperties properties;

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setupClass()
    {
        properties = new WithProperties()
                     .set(CassandraRelevantProperties.ORG_APACHE_CASSANDRA_DISABLE_MBEAN_REGISTRATION, true)
                     .set(CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @AfterClass
    public static void resetProperties()
    {
        properties.close();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void indexMaintainedInDse6ModeWhenDseHasIt() throws Throwable
    {
        checkIndexMaintained(StorageCompatibilityMode.DSE_6_8, "dse6_indexed");
    }

    @Test
    public void indexMaintainedWithoutTheMode() throws Throwable
    {
        checkIndexMaintained(modeBefore, "none_indexed");
    }

    @Test
    public void permissionsOnlyInDse6ModeWhenDseHasNoIndex() throws Throwable
    {
        useSuperUser();
        // created before the mode is set
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        String role = "dse6_unindexed";
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        // system_auth as DSE 6.9.26 defines it: no reverse index (restored at the end for the other tests)
        TableMetadata index = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        SchemaTestUtil.announceTableDrop(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        try
        {
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX)).isNull();

            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).containsExactly("SELECT");
            executeNet(format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();

            // REVOKE MODIFY removes DSE's names, alone too, with no index to update
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).containsExactly("MODIFY");
            executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();
            execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', '%s', {'TRUNCATE'})", role, resource));
            executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();

            // the hook of a dropped resource finds the role through the permissions and deletes them
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table))).containsExactly(RoleResource.role(role));
            assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();

            // the hook of a dropped role deletes its permissions
            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            executeNet(format("DROP ROLE %s", role));
            assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();
        }
        finally
        {
            SchemaTestUtil.announceNewTable(index);
        }
        assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX)).isNotNull();
    }

    @Test
    public void indexOfDseSystemAuthIsFilledWithoutTheMode() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String dropped = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String role = "dse6_index_filled";
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        // system_auth as DSE 6.9.26 defines it: DSE's grantables column, no reverse index
        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        TableMetadata index = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        SchemaTestUtil.announceTableUpdate(permissions.unbuild().addRegularColumn("grantables", SetType.getInstance(UTF8Type.instance, true)).build());
        SchemaTestUtil.announceTableDrop(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        ConsistencyLevel writeLevel = DatabaseDescriptor.getAuthWriteConsistencyLevel();
        try
        {
            // grants DSE made, and one made in the mode
            execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', 'data/%s', {'SELECT'})", role, KEYSPACE));
            execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', 'data/%s/%s', {'SELECT'})", role, KEYSPACE, dropped));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));

            // nothing is filled in the mode, where system_auth keeps DSE's definition; the first start without it adds
            // the table, and until it is filled a dropped resource finds the role in the permissions
            StorageService.instance.setUpDistributedSystemKeyspaces();
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.RESOURCE_ROLE_INDEX)).isNull();
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            StorageService.instance.setUpDistributedSystemKeyspaces();
            // the trigger of the fill, DSE's grantables column, is kept by the update of system_auth
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.RESOURCE_ROLE_INDEX)).isNotNull();
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.ROLE_PERMISSIONS)
                                      .getColumn(ColumnIdentifier.getInterned("grantables", true))).isNotNull();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, dropped))).containsExactly(RoleResource.role(role));

            // it is filled, and a failed fill is tried again
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isTrue();
            DatabaseDescriptor.setAuthWriteConsistencyLevel(ConsistencyLevel.THREE);
            assertThatThrownBy(CassandraAuthorizer::fillResourceIndex).isInstanceOf(UnavailableException.class);
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();

            DatabaseDescriptor.setAuthWriteConsistencyLevel(writeLevel);
            assertThat(CassandraAuthorizer.fillResourceIndex()).isTrue();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isFalse();
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            assertThat(indexedRoles("data/" + KEYSPACE)).containsExactly(role);
            assertThat(indexedRoles("data/" + KEYSPACE + '/' + table)).containsExactly(role);

            // the hook of a dropped resource finds both through the index
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table))).containsExactly(RoleResource.role(role));
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.keyspace(KEYSPACE))).containsExactly(RoleResource.role(role));
            assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();
        }
        finally
        {
            DatabaseDescriptor.setAuthWriteConsistencyLevel(writeLevel);
            SchemaTestUtil.announceTableUpdate(permissions);
            if (Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX) == null)
                SchemaTestUtil.announceNewTable(index);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
            executeNet(format("DROP ROLE %s", role));
        }
    }

    /**
     * DSE 5.1 has no reverse index: with the file a node writes in the DSE 5.1 mode, the grants DSE 5.1 made are found
     * by filtering the permissions until the index is filled, which happens once the mode ends.
     */
    @Test
    public void indexIsFilledAfterTheDse51Mode() throws Throwable
    {
        String role = "dse51_index_filled";
        String resource = "data/" + KEYSPACE + "/dse51_grant";
        List<String> dropped = List.of("dse51_dropped_in_mode", "dse51_dropped_after");
        insertSelectGrant(role, resource);
        for (String table : dropped)
            insertSelectGrant(role, "data/" + KEYSPACE + '/' + table);
        Path owed = CassandraAuthorizer.resourceIndexFillOwed();
        try
        {
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isFalse();
            Files.createDirectories(owed.getParent());
            Files.createFile(owed);
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();
            // until the fill, a dropped resource finds the grants of DSE 5.1, in the mode and after it
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, dropped.get(0))))
            .containsExactly(RoleResource.role(role));
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isTrue();
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, dropped.get(1))))
            .containsExactly(RoleResource.role(role));
            assertThat(execute(format("SELECT resource FROM system_auth.role_permissions WHERE role = '%s'", role)))
            .hasSize(1);
            assertThat(indexedRoles(resource)).isEmpty();
            assertThat(CassandraAuthorizer.fillResourceIndex()).isTrue();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isFalse();
            assertThat(indexedRoles(resource)).containsExactly(role);
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, "dse51_grant")))
            .containsExactly(RoleResource.role(role));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            Files.deleteIfExists(owed);
            execute(format("DELETE FROM system_auth.role_permissions WHERE role = '%s'", role));
            execute("DELETE FROM system_auth.resource_role_permissons_index WHERE resource = ?", resource);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        }
    }

    @Test
    public void indexFillReadsEveryPage() throws Throwable
    {
        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS);
        SetType<String> grantables = SetType.getInstance(UTF8Type.instance, true);
        SchemaTestUtil.announceTableUpdate(permissions.unbuild().addRegularColumn("grantables", grantables).build());
        String role = "dse6_fill_paged";
        List<String> resources = new ArrayList<>();
        for (int i = 0; i < 5; i++)
        {
            String resource = "data/" + KEYSPACE + "/paged_" + i;
            resources.add(resource);
            insertSelectGrant(role, resource);
        }
        // the coordinator range reads of the whole JVM: the default provider ignores the keyspace
        LatencyMetrics rangeReads = ClientRequestsMetricsProvider.instance.metrics(SchemaConstants.AUTH_KEYSPACE_NAME)
                                                                          .rangeMetrics.executionTimeMetrics;
        long rangeReadsBefore = rangeReads.latency.getCount();
        try
        {
            assertThat(CassandraAuthorizer.fillResourceIndex(PageSize.inRows(2))).isTrue();
            // at least 5 rows (other tests may leave theirs), 2 a page
            assertThat(rangeReads.latency.getCount() - rangeReadsBefore).isGreaterThanOrEqualTo(3);
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isFalse();
            for (String resource : resources)
                assertThat(indexedRoles(resource)).as(resource).containsExactly(role);
        }
        finally
        {
            execute(format("DELETE FROM system_auth.role_permissions WHERE role = '%s'", role));
            for (String resource : resources)
                execute("DELETE FROM system_auth.resource_role_permissons_index WHERE resource = ?", resource);
            SchemaTestUtil.announceTableUpdate(permissions);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        }
    }

    @Test
    public void indexFillStopsAtDrain() throws Throwable
    {
        // system_auth as DSE defines it, the index not filled
        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS);
        SetType<String> grantables = SetType.getInstance(UTF8Type.instance, true);
        SchemaTestUtil.announceTableUpdate(permissions.unbuild().addRegularColumn("grantables", grantables).build());
        ScheduledExecutorPlus executor = executorFactory().scheduled(false, "ResourceIndexFill");
        StorageService.instance.setIsShutdownUnsafeForTests(true);
        try
        {
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();
            CassandraAuthorizer.scheduleResourceIndexFill(executor);
            assertThat(executor.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();
        }
        finally
        {
            StorageService.instance.setIsShutdownUnsafeForTests(false);
            executor.shutdownNow();
            SchemaTestUtil.announceTableUpdate(permissions);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        }
    }

    @Test
    public void grantAllInDse6ModeWritesOnlyWhatDseHas() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        String role = "dse6_grant_all";
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        String notGranted = notGranted(role, resource);
        try
        {
            // without the mode, upstream behaviour
            ResultSet none = executeNet(format("GRANT ALL ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(none.getExecutionInfo().getWarnings()).isEmpty();
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE", "UNMASK", "SELECT_MASKED");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();
            // and naming them is accepted
            assertThat(executeNet(format("GRANT UNMASK, SELECT_MASKED ON %s.%s TO %s", KEYSPACE, table, role)).getExecutionInfo().getWarnings()).isEmpty();
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("UNMASK", "SELECT_MASKED");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            // neither UNMASK nor SELECT_MASKED, with a warning
            ResultSet all = executeNet(format("GRANT ALL ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(all.getExecutionInfo().getWarnings()).containsExactly(notGranted);
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");

            // naming every permission of the table is GRANT ALL
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(executeNet(format("GRANT ALTER, DROP, SELECT, MODIFY, AUTHORIZE, UNMASK, SELECT_MASKED ON %s.%s TO %s", KEYSPACE, table, role))
                       .getExecutionInfo().getWarnings())
            .containsExactly(notGranted);
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");

            // naming some of them grants the others
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(executeNet(format("GRANT SELECT, SELECT_MASKED, UNMASK ON %s.%s TO %s", KEYSPACE, table, role))
                       .getExecutionInfo().getWarnings())
            .containsExactly(notGranted);
            assertThat(permissions(role, resource)).containsExactly("SELECT");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));

            // a role that holds them already, granted before the mode, is told so as without the mode; REVOKE ALL removes them
            execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', '%s', {'UNMASK', 'SELECT_MASKED'})", role, resource));
            assertThat(executeNet(format("GRANT ALL ON %s.%s TO %s", KEYSPACE, table, role)).getExecutionInfo().getWarnings())
            .containsExactly("Role '" + role + "' was already granted UNMASK, SELECT_MASKED on <table " + KEYSPACE + '.' + table + '>');
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE",
                                                                              "UNMASK", "SELECT_MASKED");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();

            // on a keyspace and on all keyspaces too
            assertThat(executeNet(format("GRANT ALL ON KEYSPACE %s TO %s", KEYSPACE, role)).getExecutionInfo().getWarnings())
            .containsExactly(notGranted(role, "data/" + KEYSPACE));
            assertThat(permissions(role, "data/" + KEYSPACE)).containsExactlyInAnyOrder("CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE", "DESCRIBE");
            assertThat(executeNet(format("GRANT ALL ON ALL KEYSPACES TO %s", role)).getExecutionInfo().getWarnings())
            .containsExactly(notGranted(role, "data"));
            assertThat(permissions(role, "data")).containsExactlyInAnyOrder("CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE", "DESCRIBE");
            executeNet(format("REVOKE ALL ON KEYSPACE %s FROM %s", KEYSPACE, role));
            executeNet(format("REVOKE ALL ON ALL KEYSPACES FROM %s", role));
            assertThat(permissions(role, "data/" + KEYSPACE)).isEmpty();
            assertThat(permissions(role, "data")).isEmpty();

            // the permissions granted to the creator of a keyspace and of a table
            String createdKeyspace = "data/created_ks_in_dse6";
            assertThat(executeNet("CREATE KEYSPACE created_ks_in_dse6 WITH replication = " +
                                  "{'class': 'SimpleStrategy', 'replication_factor': 1}")
                       .getExecutionInfo().getWarnings())
            .containsExactly(notGranted("cassandra", createdKeyspace));
            assertThat(permissions("cassandra", createdKeyspace))
            .containsExactlyInAnyOrder("CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE", "DESCRIBE");
            String createdTable = "data/created_ks_in_dse6/created_in_dse6";
            assertThat(executeNet("CREATE TABLE created_ks_in_dse6.created_in_dse6 (k int PRIMARY KEY)")
                       .getExecutionInfo().getWarnings())
            .containsExactly(notGranted("cassandra", createdTable));
            assertThat(permissions("cassandra", createdTable))
            .containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");
            executeNet("DROP KEYSPACE created_ks_in_dse6");
            assertThat(permissions("cassandra", createdTable)).isEmpty();
            assertThat(permissions("cassandra", createdKeyspace)).isEmpty();

            // on other resources nothing changes: none of their permissions is missing on DSE
            executeNet(format("GRANT ALL ON ROLE %s TO %s", role, role));
            assertThat(permissions(role, "roles/" + role)).containsExactlyInAnyOrder("ALTER", "DROP", "AUTHORIZE", "DESCRIBE");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            executeNet(format("DROP ROLE %s", role));
        }
    }

    /** Without allow_ddl the mode refuses every statement that changes roles or permissions; LIST runs. */
    @Test
    public void rolesAndPermissionsAreFrozenInDse6Mode() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String role = "dse6_frozen";
        executeNet(format("CREATE ROLE %s", role));
        long before = DseCompatRefusals.count(DseUpgradeGuards.ROLE_CHANGE);
        String[] statements = { format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role),
                                format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, role),
                                "CREATE ROLE dse6_frozen_new",
                                format("ALTER ROLE %s WITH login = true", role),
                                format("GRANT %s TO cassandra", role),
                                format("REVOKE %s FROM cassandra", role),
                                format("DROP ROLE %s", role),
                                "CREATE USER dse6_frozen_user WITH PASSWORD 'secret'",
                                "DROP ROLE IF EXISTS dse6_frozen_missing" };
        try (WithProperties frozen = new WithProperties()
                                     .set(CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, false))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            for (String statement : statements)
                assertThatThrownBy(() -> executeNet(statement)).as(statement)
                .isInstanceOf(InvalidQueryException.class)
                .hasMessage("storage_compatibility_mode DSE_6_8 refuses role or permission change: it is not " +
                            "available while the upgrade from DSE is in progress");
            assertThat(DseCompatRefusals.count(DseUpgradeGuards.ROLE_CHANGE)).isEqualTo(before + statements.length);
            executeNet(format("LIST ALL PERMISSIONS OF %s", role));
            executeNet("LIST ROLES");
            executeNet("LIST USERS");
            // refused when executed, not when prepared
            sessionNet().prepare(statements[0]);
            assertThat(DseCompatRefusals.count(DseUpgradeGuards.ROLE_CHANGE)).isEqualTo(before + statements.length);

            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            executeNet("DROP ROLE IF EXISTS dse6_frozen_missing");
            assertThat(DseCompatRefusals.count(DseUpgradeGuards.ROLE_CHANGE)).isEqualTo(before + statements.length);
        }
        finally
        {
            executeNet(format("DROP ROLE %s", role));
        }
    }

    /** The warning of a grant in the mode that leaves out UNMASK and SELECT_MASKED. */
    private static String notGranted(String role, String resource)
    {
        return "UNMASK and SELECT_MASKED not granted to role '" + role + "' on " + resource + ": " +
               "storage_compatibility_mode DSE_6_8 writes only the permissions DSE has";
    }

    /** GRANT, REVOKE, the hook of a dropped resource and DROP ROLE keep the index up to date in the given mode. */
    private void checkIndexMaintained(StorageCompatibilityMode mode, String role) throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        DatabaseDescriptor.setStorageCompatibilityMode(mode);

        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
        assertThat(indexedRoles(resource)).containsExactly(role);
        assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table))).containsExactly(RoleResource.role(role));
        assertThat(indexedRoles(resource)).isEmpty();
        assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();

        // a REVOKE MODIFY that removes DSE's TRUNCATE alone, not honoured here, removes the entry once nothing is left
        execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', '%s', {'TRUNCATE'})", role, resource));
        execute(format("INSERT INTO system_auth.%s (resource, role) VALUES ('%s', '%s')", AuthKeyspace.RESOURCE_ROLE_INDEX, resource, role));
        executeNet(format("REVOKE MODIFY ON %s.%s FROM %s", KEYSPACE, table, role));
        assertThat(permissions(role, resource)).isEmpty();
        assertThat(indexedRoles(resource)).isEmpty();

        executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
        executeNet(format("DROP ROLE %s", role));
        assertThat(indexedRoles(resource)).isEmpty();
    }

    /** The permissions of the role on the resource, as stored. */
    private Set<String> permissions(String role, String resource) throws Throwable
    {
        UntypedResultSet rows = execute(format("SELECT permissions FROM system_auth.role_permissions WHERE role = '%s' AND resource = '%s'", role, resource));
        if (rows.isEmpty() || !rows.one().has("permissions"))
            return Set.of();
        return rows.one().getSet("permissions", UTF8Type.instance);
    }

    private void insertSelectGrant(String role, String resource) throws Throwable
    {
        execute(format("INSERT INTO system_auth.role_permissions (role, resource, permissions) " +
                       "VALUES ('%s', '%s', {'SELECT'})", role, resource));
    }

    /** The roles the reverse index lists for the resource. */
    private List<String> indexedRoles(String resource) throws Throwable
    {
        List<String> roles = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(format("SELECT role FROM system_auth.%s WHERE resource = '%s'", AuthKeyspace.RESOURCE_ROLE_INDEX, resource)))
            roles.add(row.getString("role"));
        return roles;
    }
}
