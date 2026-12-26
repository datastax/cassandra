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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.schema.UserFunctions;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.schema.Views;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The startup check of the DSE access controls on this node's replica and schema: each kind of control that would
 * widen access if dropped refuses the start in the DSE 6 mode, delegations only warn, the override drops them with a
 * warning, and nothing is read outside the mode. The rows are written as DSE leaves them, with DSE's extra columns
 * added to this software's {@code role_permissions} table.
 */
public class DseAccessControlCheckTest extends CQLTester
{
    private static final String REFUSAL = "storage_compatibility_mode DSE_6_8 refuses starting with DSE access " +
                                          "controls: this software does not enforce them; found: ";
    private static final String ROW_GRANT = "row-level grant role 'analyst' on rows/top_secret/data/ks1/table1: " +
                                            "[SELECT]";
    private static final String GRANT = "INSERT INTO system_auth.role_permissions (role, resource, permissions) " +
                                        "VALUES (?, ?, ?)";
    private static final String RESTRICT = "INSERT INTO system_auth.role_permissions " +
                                           "(role, resource, permissions, restricted) VALUES (?, ?, ?, ?)";
    private static final String ROWS = "rows/top_secret/data/ks1/table1";

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpAuth()
    {
        requireAuthentication();
    }

    @Before
    public void setUp() throws Throwable
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                               AuthKeyspace.ROLE_PERMISSIONS);
        if (table.getColumn(ColumnIdentifier.getInterned("restricted", true)) == null)
            execute("ALTER TABLE system_auth.role_permissions ADD (restricted set<text>, grantables set<text>)");
    }

    @After
    public void tearDown() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        for (String role : new String[]{ "analyst", "auditor", "delegate" })
            execute("DELETE FROM system_auth.role_permissions WHERE role = ?", role);
    }

    private static void dse6()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @Test
    public void nothingToFindOnAPlainNode() throws Throwable
    {
        execute(RESTRICT, "analyst", "data/ks1/t1", Set.of("SELECT"), Set.of());
        // a rows/ row without permissions grants nothing
        execute(GRANT, "auditor", ROWS, Set.of());
        createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH extensions = {'other': 0x02}");
        dse6();
        assertThat(warnings(DseAccessControlCheck::verifyAtStartup)).isEmpty();
    }

    @Test
    public void restrictRefusesTheStart() throws Throwable
    {
        execute(RESTRICT, "analyst", "data/ks1/t1", Set.of(), Set.of("SELECT", "MODIFY"));
        dse6();
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage(REFUSAL + "[RESTRICT role 'analyst' on data/ks1/t1: [MODIFY, SELECT]]");
    }

    @Test
    public void rowLevelGrantRefusesTheStart() throws Throwable
    {
        execute(GRANT, "analyst", ROWS, Set.of("SELECT"));
        dse6();
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage(REFUSAL + '[' + ROW_GRANT + ']');
    }

    /** DSE's {@code RESTRICT ROWS ON <table> USING tenant} leaves the extension; refused whatever its value. */
    @Test
    public void tableRestrictedToRowsRefusesTheStart() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (tenant text PRIMARY KEY, v int) " +
                                                    "WITH extensions = {'DSE_RLACA': 0x74656e616e74, 'other': 0x02}");
        dse6();
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage(REFUSAL + "[table " + table + " restricted to rows]");
    }

    /** DSE's {@code RESTRICT ROWS} on a view leaves the extension on the view. */
    @Test
    public void viewRestrictedToRowsRefusesTheStart() throws Throwable
    {
        String keyspace = "rlac_view";
        TableMetadata base = TableMetadata.builder(keyspace, "t")
                                          .addPartitionKeyColumn("tenant", UTF8Type.instance)
                                          .addClusteringColumn("k", Int32Type.instance)
                                          .addRegularColumn("v", Int32Type.instance)
                                          .build();
        TableMetadata view = TableMetadata.builder(keyspace, "t_by_v")
                                          .kind(TableMetadata.Kind.VIEW)
                                          .addPartitionKeyColumn("tenant", UTF8Type.instance)
                                          .addClusteringColumn("v", Int32Type.instance)
                                          .addClusteringColumn("k", Int32Type.instance)
                                          .extensions(Map.of(DseAccessControlCheck.RLAC_EXTENSION_KEY,
                                                             ByteBufferUtil.bytes("tenant")))
                                          .build();
        WhereClause where = WhereClause.parse("tenant IS NOT NULL AND k IS NOT NULL AND v IS NOT NULL");
        // the view's build records its status in system_distributed, which a test node has without the network
        if (Schema.instance.getKeyspaceMetadata(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME) == null)
            SchemaTestUtil.addOrUpdateKeyspace(SystemDistributedKeyspace.metadata(), true);
        SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(base),
                                                                   Views.builder()
                                                                        .put(new ViewMetadata(base.id, base.name, false,
                                                                                              where, view)).build(),
                                                                   Types.none(), UserFunctions.none()),
                                           true);
        try
        {
            dse6();
            assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
            .isInstanceOf(StartupException.class)
            .hasMessage(REFUSAL + "[view " + keyspace + ".t_by_v restricted to rows]");
        }
        finally
        {
            SchemaTestUtil.dropKeyspaceIfExist(keyspace, true);
        }
    }

    @Test
    public void everyControlIsListedInOneRefusal() throws Throwable
    {
        execute(GRANT, "analyst", ROWS, Set.of("SELECT"));
        execute(RESTRICT, "auditor", "data/ks1", Set.of("SELECT"), Set.of("MODIFY"));
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (tenant text PRIMARY KEY) " +
                                                    "WITH extensions = {'DSE_RLACA': 0xff}");
        dse6();
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessageStartingWith(REFUSAL)
        .hasMessageContaining(ROW_GRANT)
        .hasMessageContaining("RESTRICT role 'auditor' on data/ks1: [MODIFY]")
        .hasMessageContaining("table " + table + " restricted to rows");
    }

    @Test
    public void delegationsOnlyWarn() throws Throwable
    {
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions, grantables) " +
                "VALUES ('delegate', 'data/ks1', {'SELECT'}, {'SELECT'})");
        dse6();
        assertThat(warnings(DseAccessControlCheck::verifyAtStartup))
        .containsExactly("Dropping DSE AUTHORIZE FOR delegations this software does not have: " +
                         "[role 'delegate' on data/ks1: [SELECT]]");
    }

    @Test
    public void theOverrideDropsTheControlsWithAWarning() throws Throwable
    {
        execute(GRANT, "analyst", ROWS, Set.of("SELECT"));
        dse6();
        CassandraRelevantProperties override =
            CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS;
        try (WithProperties properties = new WithProperties().set(override, true))
        {
            assertThat(warnings(DseAccessControlCheck::verifyAtStartup))
            .containsExactly("Dropping DSE access controls this software does not enforce " +
                             "(cassandra.storage_compatibility_mode.ignore_dse_restrictions=true): [" +
                             ROW_GRANT + ']');
        }
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup).isInstanceOf(StartupException.class);
    }

    /** The table is read in pages: a control on a later page refuses the start too. */
    @Test
    public void aControlPastTheFirstPageRefusesTheStart() throws Throwable
    {
        for (int i = 0; i < 1001; i++)
            execute(GRANT, "analyst", "data/ks" + i, Set.of("SELECT"));
        execute(GRANT, "auditor", ROWS, Set.of("SELECT"));
        dse6();
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage(REFUSAL + "[row-level grant role 'auditor' on " + ROWS + ": [SELECT]]");
    }

    @Test
    public void nothingIsReadOutsideTheMode() throws Throwable
    {
        execute(GRANT, "analyst", ROWS, Set.of("SELECT"));
        createTable("CREATE TABLE %s (tenant text PRIMARY KEY) WITH extensions = {'DSE_RLACA': 0x74656e616e74}");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(warnings(DseAccessControlCheck::verifyAtStartup)).isEmpty();
    }

    private interface Check
    {
        void run() throws Exception;
    }

    /** Runs {@code check} and returns the WARN messages {@link DseAccessControlCheck} logged meanwhile. */
    private static List<String> warnings(Check check) throws Exception
    {
        Logger logger = (Logger) LoggerFactory.getLogger(DseAccessControlCheck.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            check.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        List<String> warnings = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
            if (event.getLevel() == Level.WARN)
                warnings.add(event.getFormattedMessage());
        return warnings;
    }
}
