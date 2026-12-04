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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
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
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;

import static java.lang.String.format;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CassandraAuthorizer} and the reverse index {@code system_auth.resource_role_permissons_index} in the DSE 6
 * compatibility mode, where {@code system_auth} keeps DSE 6's definition: the index is maintained when that definition
 * has it (as without the mode); when it has none (the 6.9.26 capture), GRANT and REVOKE update the permissions only
 * and the roles holding permissions on a dropped resource are found in the permissions themselves.
 * <p>
 * The test without the index removes the table from this JVM's schema, as DSE's definition lacks it, and adds it back.
 * <p>
 * The index of a {@code system_auth} that came from DSE is filled without the mode, and until then the roles holding
 * permissions on a dropped resource are found in the permissions. After an upgrade from DSE 5.1, whose role_permissions
 * has no {@code grantables} column, the fill is owed by a record written in the mode.
 * <p>
 * In the mode, the permissions DSE 6 does not have ({@code UNMASK}, {@code SELECT_MASKED}) are not written on data
 * resources: {@code GRANT ALL} and the grant to the creator of a table grant the others with a warning, a
 * {@code GRANT} naming them is refused.
 */
public class CassandraAuthorizerDse6Test extends CQLTester
{
    private static WithProperties properties;

    private InternodeCompatibilityMode modeBefore;

    @BeforeClass
    public static void setupClass()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.ORG_APACHE_CASSANDRA_DISABLE_MBEAN_REGISTRATION, true);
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
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
    }

    @Test
    public void indexMaintainedInDse6ModeWhenDseHasIt() throws Throwable
    {
        checkIndexMaintained(InternodeCompatibilityMode.DSE_6, "dse6_indexed");
    }

    @Test
    public void indexMaintainedInDse51ModeWhenDse51HasIt() throws Throwable
    {
        checkIndexMaintained(InternodeCompatibilityMode.DSE_5_1, "dse51_indexed");
    }

    /**
     * In DSE 5.1 compatibility mode too, {@code system_auth} as a fresh DSE 5.1.51 install defines it, without the
     * reverse index: GRANT and REVOKE update the permissions only, the hook of a dropped resource finds the role
     * through them, DROP ROLE deletes them.
     */
    @Test
    public void permissionsOnlyInDse51ModeWhenDse51HasNoIndex() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        String role = "dse51_unindexed";
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        TableMetadata index = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                               AuthKeyspace.RESOURCE_ROLE_INDEX);
        SchemaTestUtil.announceTableDrop(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        try
        {
            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).containsExactly("SELECT");
            executeNet(format("REVOKE SELECT ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();

            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table)))
            .containsExactly(RoleResource.role(role));
            assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();

            executeNet(format("GRANT SELECT ON %s.%s TO %s", KEYSPACE, table, role));
            executeNet(format("DROP ROLE %s", role));
            assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();
        }
        finally
        {
            SchemaTestUtil.announceNewTable(index);
        }
        assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                    AuthKeyspace.RESOURCE_ROLE_INDEX)).isNotNull();
    }

    @Test
    public void indexMaintainedWithNone() throws Throwable
    {
        checkIndexMaintained(InternodeCompatibilityMode.NONE, "none_indexed");
    }

    @Test
    public void permissionsOnlyInDse6ModeWhenDseHasNoIndex() throws Throwable
    {
        useSuperUser();
        // created before the mode is set: the mode freezes the schema
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        String role = "dse6_unindexed";
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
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
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));

            // nothing is filled in the mode, where system_auth keeps DSE's definition; the first start without it adds
            // the table, and until it is filled a dropped resource finds the role in the permissions
            StorageService.instance.setUpDistributedSystemKeyspaces();
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.RESOURCE_ROLE_INDEX)).isNull();
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
            StorageService.instance.setUpDistributedSystemKeyspaces();
            // the trigger of the fill, DSE's grantables column, is kept by the update of system_auth
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.RESOURCE_ROLE_INDEX)).isNotNull();
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS)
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
     * After an upgrade from DSE 5.1, whose role_permissions has no {@code grantables} column: in the DSE 5.1
     * compatibility mode the node records that it owes the fill; nothing is filled in the mode; without it the fill is
     * pending, a dropped resource finds its roles in the permissions until the fill is recorded, then through the
     * index.
     */
    @Test
    public void indexOfDse51SystemAuthIsFilledWithoutTheMode() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String dropped = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String role = "dse51_index_filled";
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        // system_auth as DSE 5.1.51 defines it: no reverse index, no grantables column
        TableMetadata index = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                               AuthKeyspace.RESOURCE_ROLE_INDEX);
        SchemaTestUtil.announceTableDrop(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        try
        {
            // grants DSE 5.1 made
            insertSelectGrant(role, "data/" + KEYSPACE);
            insertSelectGrant(role, "data/" + KEYSPACE + '/' + dropped);
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
            assertThat(fillOwed()).isFalse();
            assertThat(logs(CassandraAuthorizer::recordResourceIndexFillOwed))
            .containsExactly("system_auth.resource_role_permissons_index may lack grants DSE 5.1 made: this node " +
                             "fills it once it runs with storage_compatibility_mode UPGRADING (or a later mode)");
            assertThat(fillOwed()).isTrue();
            // recorded once, and kept at the next start in the mode
            assertThat(logs(CassandraAuthorizer::recordResourceIndexFillOwed)).isEmpty();
            assertThat(fillOwed()).isTrue();
            // a grant made in the mode
            executeNet(format("GRANT MODIFY ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();

            // the first start without the mode adds the table, without the grantables column; until the fill is
            // recorded a dropped resource finds the role in the permissions
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
            StorageService.instance.setUpDistributedSystemKeyspaces();
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.RESOURCE_ROLE_INDEX)).isNotNull();
            TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                         AuthKeyspace.ROLE_PERMISSIONS);
            assertThat(permissions.getColumn(ColumnIdentifier.getInterned("grantables", true))).isNull();
            assertThat(logs(CassandraAuthorizer::recordResourceIndexFillOwed)).isEmpty();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isTrue();
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, dropped)))
            .containsExactly(RoleResource.role(role));

            assertThat(CassandraAuthorizer.fillResourceIndex()).isTrue();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isFalse();
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            assertThat(fillOwed()).isTrue();
            assertThat(indexedRoles("data/" + KEYSPACE)).containsExactly(role);
            assertThat(indexedRoles("data/" + KEYSPACE + '/' + table)).containsExactly(role);

            // the hook of a dropped resource finds both through the index
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table)))
            .containsExactly(RoleResource.role(role));
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.keyspace(KEYSPACE)))
            .containsExactly(RoleResource.role(role));
            assertThat(execute(format("SELECT * FROM system_auth.role_permissions WHERE role = '%s'", role))).isEmpty();
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
            if (Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                 AuthKeyspace.RESOURCE_ROLE_INDEX) == null)
                SchemaTestUtil.announceNewTable(index);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME,
                                           CassandraAuthorizer.RESOURCE_INDEX_FILL_OWED);
            executeNet(format("DROP ROLE %s", role));
        }
    }

    /**
     * The fill is owed in the DSE 5.1 compatibility mode even when system_auth has the reverse index (a table DSE 5.1
     * is not known to maintain), and the index is then not trusted; it is never owed in the DSE 6 one, where DSE 6's
     * {@code grantables} column tells.
     */
    @Test
    public void theFillIsOwedInDse51ModeOnly() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String role = "dse51_index_present";
        // a grant DSE 5.1 made, which the index present does not list
        insertSelectGrant(role, "data/" + KEYSPACE + '/' + table);
        try
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
            assertThat(logs(CassandraAuthorizer::recordResourceIndexFillOwed)).isEmpty();
            assertThat(fillOwed()).isFalse();

            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
            assertThat(Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                        AuthKeyspace.RESOURCE_ROLE_INDEX)).isNotNull();
            assertThat(logs(CassandraAuthorizer::recordResourceIndexFillOwed))
            .containsExactly("system_auth.resource_role_permissons_index may lack grants DSE 5.1 made: this node " +
                             "fills it once it runs with storage_compatibility_mode UPGRADING (or a later mode)");
            assertThat(fillOwed()).isTrue();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isTrue();
            // the index is not trusted: the hook of a dropped resource finds the role in the permissions
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table)))
            .containsExactly(RoleResource.role(role));
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
            SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME,
                                           CassandraAuthorizer.RESOURCE_INDEX_FILL_OWED);
            execute(format("DELETE FROM system_auth.role_permissions WHERE role = '%s'", role));
        }
    }

    /**
     * A cluster that never ran DSE: nothing is recorded or scheduled, and the hook of a dropped resource trusts the
     * index, so a grant the index does not list is not found.
     */
    @Test
    public void aClusterThatNeverRanDseOwesNoFill() throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String role = "never_dse";
        String resource = "data/" + KEYSPACE + '/' + table;
        insertSelectGrant(role, resource);
        try
        {
            assertThat(logs(CassandraAuthorizer::recordResourceIndexFillOwed)).isEmpty();
            assertThat(logs(() -> DatabaseDescriptor.getAuthorizer().setup())).isEmpty();
            assertThat(fillOwed()).isFalse();
            assertThat(SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                   AuthKeyspace.RESOURCE_ROLE_INDEX)).isFalse();
            assertThat(CassandraAuthorizer.resourceIndexFillPending()).isFalse();
            assertThat(CassandraAuthorizer.fillsResourceIndex()).isFalse();
            assertThat(DatabaseDescriptor.getAuthorizer().revokeAllOn(DataResource.table(KEYSPACE, table))).isEmpty();
            assertThat(permissions(role, resource)).containsExactly("SELECT");
        }
        finally
        {
            execute(format("DELETE FROM system_auth.role_permissions WHERE role = '%s'", role));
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
            // without the mode, as before
            ResultSet none = executeNet(format("GRANT ALL ON %s.%s TO %s", KEYSPACE, table, role));
            assertThat(none.getExecutionInfo().getWarnings()).isEmpty();
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE", "UNMASK", "SELECT_MASKED");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThat(permissions(role, resource)).isEmpty();
            // and naming them is accepted
            assertThat(executeNet(format("GRANT UNMASK, SELECT_MASKED ON %s.%s TO %s", KEYSPACE, table, role)).getExecutionInfo().getWarnings()).isEmpty();
            assertThat(permissions(role, resource)).containsExactlyInAnyOrder("UNMASK", "SELECT_MASKED");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));

            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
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

            // naming them is refused, and nothing is written
            assertThatThrownBy(() -> executeNet(format("GRANT UNMASK ON %s.%s TO %s", KEYSPACE, table, role)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessage("UNMASK cannot be granted with storage_compatibility_mode DSE_6_8 or DSE_6_9: DataStax " +
                        "Enterprise, which reads the same system_auth.role_permissions, does not have it. Grant it " +
                        "once the upgrade is complete (storage_compatibility_mode UPGRADING, or a later mode, on " +
                        "every node)");
            executeNet(format("REVOKE ALL ON %s.%s FROM %s", KEYSPACE, table, role));
            assertThatThrownBy(() -> executeNet(format("GRANT SELECT, SELECT_MASKED, UNMASK ON %s.%s TO %s", KEYSPACE, table, role)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageStartingWith("UNMASK and SELECT_MASKED cannot be granted with storage_compatibility_mode " +
                                    "DSE_6_8 or DSE_6_9: DataStax Enterprise, which reads the same " +
                                    "system_auth.role_permissions, does not have them. Grant them once");
            assertThat(permissions(role, resource)).isEmpty();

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
            assertThat(permissions(role, "data/" + KEYSPACE)).containsExactlyInAnyOrder("CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");
            assertThat(executeNet(format("GRANT ALL ON ALL KEYSPACES TO %s", role)).getExecutionInfo().getWarnings())
            .containsExactly(notGranted(role, "data"));
            assertThat(permissions(role, "data")).containsExactlyInAnyOrder("CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");
            executeNet(format("REVOKE ALL ON KEYSPACE %s FROM %s", KEYSPACE, role));
            executeNet(format("REVOKE ALL ON ALL KEYSPACES FROM %s", role));
            assertThat(permissions(role, "data/" + KEYSPACE)).isEmpty();
            assertThat(permissions(role, "data")).isEmpty();

            // the permissions granted to the creator of a keyspace and of a table, when DDL is allowed in the mode
            try (WithProperties allowDdl = new WithProperties().set(CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                String createdKeyspace = "data/created_ks_in_dse6";
                assertThat(executeNet("CREATE KEYSPACE created_ks_in_dse6 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
                           .getExecutionInfo().getWarnings())
                .containsExactly(notGranted("cassandra", createdKeyspace));
                assertThat(permissions("cassandra", createdKeyspace)).containsExactlyInAnyOrder("CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");
                String createdTable = "data/created_ks_in_dse6/created_in_dse6";
                assertThat(executeNet("CREATE TABLE created_ks_in_dse6.created_in_dse6 (k int PRIMARY KEY)").getExecutionInfo().getWarnings())
                .containsExactly(notGranted("cassandra", createdTable));
                assertThat(permissions("cassandra", createdTable)).containsExactlyInAnyOrder("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE");
                executeNet("DROP KEYSPACE created_ks_in_dse6");
                assertThat(permissions("cassandra", createdTable)).isEmpty();
                assertThat(permissions("cassandra", createdKeyspace)).isEmpty();
            }

            // on other resources nothing changes: none of their permissions is missing on DSE
            executeNet(format("GRANT ALL ON ROLE %s TO %s", role, role));
            assertThat(permissions(role, "roles/" + role)).containsExactlyInAnyOrder("ALTER", "DROP", "AUTHORIZE", "DESCRIBE");
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
            executeNet(format("DROP ROLE %s", role));
        }
    }

    /** The warning of a grant in the mode that leaves out UNMASK and SELECT_MASKED. */
    private static String notGranted(String role, String resource)
    {
        return "UNMASK and SELECT_MASKED not granted to role '" + role + "' on " + resource + ": with " +
               "storage_compatibility_mode DSE_6_8 or DSE_6_9 only the permissions DataStax Enterprise also has are " +
               "written. Grant them once the upgrade is complete (storage_compatibility_mode UPGRADING, or a later " +
               "mode, on every node)";
    }

    /** GRANT, REVOKE, the hook of a dropped resource and DROP ROLE keep the index up to date in the given mode. */
    private void checkIndexMaintained(InternodeCompatibilityMode mode, String role) throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String resource = "data/" + KEYSPACE + '/' + table;
        executeNet(format("CREATE ROLE %s WITH login = true AND password = 'secret'", role));
        DatabaseDescriptor.setInternodeCompatibilityMode(mode);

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

    private static boolean fillOwed()
    {
        return SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME,
                                           CassandraAuthorizer.RESOURCE_INDEX_FILL_OWED);
    }

    /** What the authorizer logs at INFO or above while {@code task} runs. */
    private List<String> logs(Runnable task) throws Throwable
    {
        List<String> messages = new ArrayList<>();
        withLogAppender(CassandraAuthorizer.class, appender -> {
            task.run();
            for (ILoggingEvent event : appender.list)
            {
                if (event.getLevel().isGreaterOrEqual(Level.INFO))
                    messages.add(event.getFormattedMessage());
            }
        });
        return messages;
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
