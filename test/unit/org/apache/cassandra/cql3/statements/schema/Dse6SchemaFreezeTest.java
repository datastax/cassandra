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

package org.apache.cassandra.cql3.statements.schema;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.triggers.TriggersTest;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The schema freeze of the DSE 6 upgrade: every kind of schema statement that would change the schema is refused in
 * {@code DSE_6} mode, through the client path and the internal one alike, unless
 * {@code cassandra.storage_compatibility_mode.allow_ddl} is set; one that changes nothing runs. A materialized view is
 * not created in the mode, property or not.
 */
public class Dse6SchemaFreezeTest extends CQLTester
{
    private InternodeCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpNetwork() throws Exception
    {
        requireNetwork();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        DseCompatRefusals.reset();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DseCompatRefusals.reset();
    }

    @Test
    public void everySchemaStatementIsRefusedInDse6Mode() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, x int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        String index = createIndex("CREATE INDEX ON %s (x)");
        String type = createType("CREATE TYPE %s (a int)");
        String function = createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'");
        execute("CREATE TRIGGER dse6_existing_trigger ON %s USING '" + TriggersTest.TestTrigger.class.getName() + '\'');

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        String[] statements = {
            "CREATE KEYSPACE dse6_frozen WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            "ALTER KEYSPACE " + KEYSPACE + " WITH durable_writes = false",
            "DROP KEYSPACE " + KEYSPACE,
            "CREATE TABLE " + KEYSPACE + ".dse6_frozen (k int PRIMARY KEY)",
            "ALTER TABLE %s ADD w int",
            "DROP TABLE %s",
            "CREATE INDEX dse6_frozen_idx ON %s (v)",
            "CREATE CUSTOM INDEX dse6_frozen_sai ON %s (v) USING 'StorageAttachedIndex'",
            "CREATE TYPE " + KEYSPACE + ".dse6_frozen_type (a int)",
            "CREATE FUNCTION " + KEYSPACE + ".dse6_frozen_fn (a int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE java AS 'return a;'",
            "CREATE TRIGGER dse6_frozen_trigger ON %s USING '" + TriggersTest.TestTrigger.class.getName() + '\'',
            "DROP INDEX " + KEYSPACE + '.' + index,
            "ALTER TYPE " + KEYSPACE + '.' + type + " ADD b int",
            "DROP TYPE " + KEYSPACE + '.' + type,
            "CREATE AGGREGATE " + KEYSPACE + ".dse6_frozen_agg (int) SFUNC " + function.substring(function.indexOf('.') + 1) + " STYPE int",
            "DROP FUNCTION " + function,
            "DROP TRIGGER dse6_existing_trigger ON %s",
        };
        for (String statement : statements)
        {
            assertThatThrownBy(() -> execute(statement))
            .as(statement)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageStartingWith(DseUpgradeGuards.SCHEMA_FROZEN)
            .hasMessageContaining("-Dcassandra.storage_compatibility_mode.allow_ddl=true");
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(statements.length);

        // DML and reads are not affected by the freeze
        execute("INSERT INTO %s (k, v) VALUES (2, 2)");
        assertRows(execute("SELECT k, v FROM %s WHERE k = 2"), row(2, 2));
        assertThat(currentTable()).isEqualTo(table);
    }

    @Test
    public void theClientPathIsFrozenToo() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        assertThatThrownBy(() -> executeNet("ALTER TABLE " + KEYSPACE + '.' + currentTable() + " ADD w int"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith(DseUpgradeGuards.SCHEMA_FROZEN);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(1);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, currentTable()).getColumn(ColumnIdentifier.getInterned("w", false))).isNull();
    }

    @Test
    public void statementsThatChangeNothingRun() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        String index = createIndex("CREATE INDEX ON %s (v)");
        String type = createType("CREATE TYPE %s (a int)");
        String function = createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'");
        String sfunc = function.substring(function.indexOf('.') + 1);
        String aggregate = createAggregate(KEYSPACE, "int", "CREATE AGGREGATE %s (int) SFUNC " + sfunc + " STYPE int");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        // what applications issue at their start: an existing object created again, a missing one dropped
        executeNet("CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        executeNet("CREATE TABLE IF NOT EXISTS " + KEYSPACE + '.' + table + " (k int PRIMARY KEY, v int, w int)");
        execute("CREATE TABLE IF NOT EXISTS %s (k int PRIMARY KEY, v int)");
        executeNet("CREATE INDEX IF NOT EXISTS " + index + " ON " + KEYSPACE + '.' + table + " (v)");
        executeNet("CREATE TYPE IF NOT EXISTS " + KEYSPACE + '.' + type + " (a int)");
        executeNet("CREATE FUNCTION IF NOT EXISTS " + function + " (s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'");
        executeNet("CREATE AGGREGATE IF NOT EXISTS " + aggregate + " (int) SFUNC " + sfunc + " STYPE int");
        executeNet("CREATE MATERIALIZED VIEW IF NOT EXISTS " + KEYSPACE + '.' + view + " AS SELECT k, v FROM " + KEYSPACE + '.' + table +
                   " WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        executeNet("ALTER TABLE IF EXISTS " + KEYSPACE + ".dse6_missing ADD w int");
        executeNet("DROP KEYSPACE IF EXISTS dse6_missing_ks");
        executeNet("DROP TABLE IF EXISTS " + KEYSPACE + ".dse6_missing");
        executeNet("DROP INDEX IF EXISTS " + KEYSPACE + ".dse6_missing_idx");
        executeNet("DROP TYPE IF EXISTS " + KEYSPACE + ".dse6_missing_type");
        executeNet("DROP FUNCTION IF EXISTS " + KEYSPACE + ".dse6_missing_fn");
        executeNet("DROP AGGREGATE IF EXISTS " + KEYSPACE + ".dse6_missing_agg");
        executeNet("DROP MATERIALIZED VIEW IF EXISTS " + KEYSPACE + ".dse6_missing_view");
        executeNet("DROP TRIGGER IF EXISTS dse6_missing_trigger ON " + KEYSPACE + '.' + table);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
        // nothing changed: the existing table keeps its columns
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, table).getColumn(ColumnIdentifier.getInterned("w", false))).isNull();

        // the same statements are refused when they would change the schema
        assertThatThrownBy(() -> executeNet("CREATE TABLE IF NOT EXISTS " + KEYSPACE + ".dse6_new (k int PRIMARY KEY)"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith(DseUpgradeGuards.SCHEMA_FROZEN);
        assertThatThrownBy(() -> execute("DROP INDEX IF EXISTS " + KEYSPACE + '.' + index))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageStartingWith(DseUpgradeGuards.SCHEMA_FROZEN);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(2);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, "dse6_new")).isNull();
        assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).findIndexedTable(index)).isPresent();
    }

    @Test
    public void statementsThatFailToApplyFailWithTheirOwnError() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        // as without the freeze: not a refusal of the freeze, not counted
        assertThatThrownBy(() -> execute("ALTER TABLE %s ADD v int"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Column with name 'v' already exists");
        assertThatThrownBy(() -> executeNet("DROP TABLE " + KEYSPACE + ".dse6_missing"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage("Table '" + KEYSPACE + ".dse6_missing' doesn't exist");
        // a disabled feature
        boolean viewsEnabled = DatabaseDescriptor.getMaterializedViewsEnabled();
        DatabaseDescriptor.setMaterializedViewsEnabled(false);
        try
        {
            assertThatThrownBy(() -> execute("CREATE MATERIALIZED VIEW " + KEYSPACE + ".dse6_disabled_view AS SELECT k, v FROM %s " +
                                             "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageNotContaining(DseUpgradeGuards.SCHEMA_FROZEN)
            .hasMessageContaining("disabled");
        }
        finally
        {
            DatabaseDescriptor.setMaterializedViewsEnabled(viewsEnabled);
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
    }

    @Test
    public void thePropertyLiftsTheFreeze() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("ALTER TABLE %s ADD w int");
            execute("INSERT INTO %s (k, v, w) VALUES (1, 1, 1)");
            assertRows(execute("SELECT w FROM %s WHERE k = 1"), row(1));
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
        assertThatThrownBy(() -> execute("ALTER TABLE %s ADD x int")).isInstanceOf(InvalidRequestException.class)
                                                                     .hasMessageStartingWith(DseUpgradeGuards.SCHEMA_FROZEN);
    }

    /**
     * In DSE 5.1 compatibility mode the schema is frozen as in DSE_6, the refusal naming DSE 5.1, client path included,
     * and the property lifts it; a statement that changes nothing runs.
     */
    @Test
    public void theSchemaIsFrozenInDse51ModeToo() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        String frozen = DseUpgradeGuards.schemaFrozen("DSE 5.1");
        assertThat(frozen).isEqualTo("schema changes are frozen during the DSE 5.1 upgrade; run them after the " +
                                     "switch to storage_compatibility_mode UPGRADING");
        String[] statements = { "CREATE KEYSPACE dse51_frozen WITH replication = " +
                                "{'class': 'SimpleStrategy', 'replication_factor': 1}",
                                "CREATE TABLE " + KEYSPACE + ".dse51_frozen (k int PRIMARY KEY)",
                                "ALTER TABLE %s ADD w int",
                                "CREATE INDEX dse51_frozen_idx ON %s (v)",
                                "DROP TABLE %s" };
        for (String statement : statements)
        {
            assertThatThrownBy(() -> execute(statement))
            .as(statement)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(frozen + " (or start the node with -Dcassandra.storage_compatibility_mode.allow_ddl=true)");
        }
        assertThatThrownBy(() -> executeNet("ALTER TABLE " + KEYSPACE + '.' + currentTable() + " ADD w int"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageStartingWith(frozen);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(statements.length + 1);
        // a statement that changes nothing runs
        execute("CREATE TABLE IF NOT EXISTS %s (k int PRIMARY KEY, v int)");

        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("ALTER TABLE %s ADD w int");
        }
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, currentTable())
                                  .getColumn(ColumnIdentifier.getInterned("w", false))).isNotNull();
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(statements.length + 1);
    }

    /**
     * In DSE 5.1 compatibility mode no SAI index is created, even with the freeze lifted: DSE 5.1 has no SAI, and this
     * node sends its schema to no DSE 5.1 node; also when {@code default_secondary_index} makes a
     * {@code CREATE INDEX} an SAI index. The refusal is counted, and an index of another class is created.
     */
    @Test
    public void noSaiIndexIsCreatedInDse51ModeEvenWithTheFreezeLifted() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            String refusal = " was not created: with storage_compatibility_mode DSE_5_1 no Storage Attached Index " +
                             "(SAI) is created, even with -Dcassandra.storage_compatibility_mode.allow_ddl=true, " +
                             "since DSE 5.1 has no SAI and this node sends its schema to no DSE 5.1 node, so the " +
                             "index would be in the schema of the nodes of this software only; create it once the " +
                             "upgrade is complete (storage_compatibility_mode UPGRADING, or a later mode, on every " +
                             "node). A CREATE INDEX without USING creates an SAI index when default_secondary_index " +
                             "is sai";
            String[] names = { "StorageAttachedIndex", "sai", "org.apache.cassandra.index.sai.StorageAttachedIndex" };
            for (String using : names)
            {
                assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX dse51_sai ON %s (v) USING '" + using + '\''))
                .as(using)
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage("Index dse51_sai" + refusal);
            }
            // an SAI index by default_secondary_index, without USING
            String defaultIndex = DatabaseDescriptor.getDefaultSecondaryIndex();
            DatabaseDescriptor.setDefaultSecondaryIndex("sai");
            try
            {
                assertThatThrownBy(() -> execute("CREATE INDEX dse51_default ON %s (v)"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage("Index dse51_default" + refusal);
            }
            finally
            {
                DatabaseDescriptor.setDefaultSecondaryIndex(defaultIndex);
            }
            String overTheClientPath = "CREATE CUSTOM INDEX dse51_sai ON " + KEYSPACE + '.' + currentTable() +
                                       " (v) USING 'sai'";
            assertThatThrownBy(() -> executeNet(overTheClientPath))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageStartingWith("Index dse51_sai was not created: with storage_compatibility_mode DSE_5_1 no " +
                                    "Storage Attached");
            assertThat(DseCompatRefusals.count(CreateIndexStatement.DSE51_SAI_INDEX)).isEqualTo(5);
            assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).findIndexedTable("dse51_sai")).isEmpty();
            assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).findIndexedTable("dse51_default")).isEmpty();

            // a legacy secondary index is created, the freeze lifted
            execute("CREATE INDEX dse51_legacy ON %s (w)");
            assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).findIndexedTable("dse51_legacy")).isPresent();
        }
        // in DSE_6 mode, with the freeze lifted, an SAI index is created as before
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("CREATE CUSTOM INDEX dse6_sai ON %s (v) USING 'StorageAttachedIndex'");
        }
        assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).findIndexedTable("dse6_sai")).isPresent();
        assertThat(DseCompatRefusals.count(CreateIndexStatement.DSE51_SAI_INDEX)).isEqualTo(5);
    }

    @Test
    public void createMaterializedViewIsRefusedEvenWithThePropertyThatLiftsTheFreeze() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String refusal = "storage_compatibility_mode DSE_6_8 refused: CREATE MATERIALIZED VIEW: materialized views " +
                         "are not supported while the upgrade from DSE is in progress; create the view after the " +
                         "switch to storage_compatibility_mode UPGRADING";
        StorageCompatibilityMode storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        try
        {
            String create = "CREATE MATERIALIZED VIEW " + KEYSPACE + ".dse6_view AS SELECT k, v FROM " + KEYSPACE +
                            '.' + currentTable() + " WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)";
            // the refusal of the view, not the one of the freeze, which the property would lift
            assertThatThrownBy(() -> executeNet(create)).isInstanceOf(InvalidQueryException.class).hasMessage(refusal);
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                assertThatThrownBy(() -> executeNet(create)).isInstanceOf(InvalidQueryException.class)
                                                           .hasMessage(refusal);
                assertThatThrownBy(() -> execute(create.replace("VIEW ", "VIEW IF NOT EXISTS ")))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(refusal);
                // other schema changes run
                execute("ALTER TABLE %s ADD w int");
            }
            assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(3);
            assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable("dse6_view")).isNull();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        }
    }

    @Test
    public void createMaterializedViewIfNotExistsOfAnExistingViewRuns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        String create = "CREATE MATERIALIZED VIEW IF NOT EXISTS " + KEYSPACE + '.' + view + " AS SELECT k, v FROM " +
                        KEYSPACE + '.' + currentTable() + " WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)";
        // what an application issues at its start: no change, so no refusal, with the freeze or without it
        executeNet(create);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            executeNet(create);
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
        assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable(view)).isNotNull();
    }

    @Test
    public void noneModeIsUnchanged() throws Throwable
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        execute("ALTER TABLE %s ADD w int");
        execute("DROP MATERIALIZED VIEW " + KEYSPACE + '.' + view);
        execute("DROP TABLE %s");
        assertThat(DseCompatRefusals.total()).isZero();
    }
}
