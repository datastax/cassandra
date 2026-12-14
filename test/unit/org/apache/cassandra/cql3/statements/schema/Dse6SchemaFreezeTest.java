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

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.virtual.AbstractVirtualTable;
import org.apache.cassandra.db.virtual.SimpleDataSet;
import org.apache.cassandra.db.virtual.VirtualKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseCompatRefusalsCounters;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.triggers.TriggersTest;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The schema freeze of the DSE 6 upgrade: every kind of schema statement that would change the schema is refused in
 * {@code DSE_6} mode, through the client path and the internal one alike, unless
 * {@code cassandra.storage_compatibility_mode.allow_ddl} is set; one that changes nothing runs. A materialized view is
 * not created in the mode, property or not. TRUNCATE runs in the DSE 6 modes, as in the modes outside DSE's;
 * DSE_5_1 refuses TRUNCATE of a replicated table with the freeze.
 */
public class Dse6SchemaFreezeTest extends CQLTester
{
    private static final String FROZEN = "storage_compatibility_mode DSE_6_8 refuses schema change: it is not " +
                                         "available while the upgrade from DSE is in progress";
    private static final String CREATE_FUNCTION = "CREATE FUNCTION %s (s int, a int) CALLED ON NULL INPUT " +
                                                  "RETURNS int LANGUAGE java AS 'return s;'";
    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpNetwork() throws Exception
    {
        requireNetwork();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DseCompatRefusalsCounters.clear();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DseCompatRefusalsCounters.clear();
    }

    @Test
    public void everySchemaStatementIsRefusedInDse6Mode() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, x int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        String index = createIndex("CREATE INDEX ON %s (x)");
        String type = createType("CREATE TYPE %s (a int)");
        String function = createFunction(KEYSPACE, "int, int", CREATE_FUNCTION);
        execute("CREATE TRIGGER dse6_existing_trigger ON %s USING '" + TriggersTest.TestTrigger.class.getName() + '\'');

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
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
            "CREATE FUNCTION " + KEYSPACE + ".dse6_frozen_fn (a int) RETURNS NULL ON NULL INPUT RETURNS int " +
            "LANGUAGE java AS 'return a;'",
            "CREATE TRIGGER dse6_frozen_trigger ON %s USING '" + TriggersTest.TestTrigger.class.getName() + '\'',
            "DROP INDEX " + KEYSPACE + '.' + index,
            "ALTER TYPE " + KEYSPACE + '.' + type + " ADD b int",
            "DROP TYPE " + KEYSPACE + '.' + type,
            "CREATE AGGREGATE " + KEYSPACE + ".dse6_frozen_agg (int) SFUNC " +
            function.substring(function.indexOf('.') + 1) + " STYPE int",
            "DROP FUNCTION " + function,
            "DROP TRIGGER dse6_existing_trigger ON %s",
        };
        for (String statement : statements)
        {
            assertThatThrownBy(() -> execute(statement))
            .as(statement)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(FROZEN);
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
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertThatThrownBy(() -> executeNet("ALTER TABLE " + KEYSPACE + '.' + currentTable() + " ADD w int"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(FROZEN);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(1);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, currentTable())
                                  .getColumn(ColumnIdentifier.getInterned("w", false))).isNull();
    }

    @Test
    public void statementsThatChangeNothingRun() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        String index = createIndex("CREATE INDEX ON %s (v)");
        String type = createType("CREATE TYPE %s (a int)");
        String function = createFunction(KEYSPACE, "int, int", CREATE_FUNCTION);
        String sfunc = function.substring(function.indexOf('.') + 1);
        String aggregate = createAggregate(KEYSPACE, "int", "CREATE AGGREGATE %s (int) SFUNC " + sfunc + " STYPE int");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        // what applications issue at their start: an existing object created again, a missing one dropped
        executeNet("CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE +
                   " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
        executeNet("CREATE TABLE IF NOT EXISTS " + KEYSPACE + '.' + table + " (k int PRIMARY KEY, v int, w int)");
        execute("CREATE TABLE IF NOT EXISTS %s (k int PRIMARY KEY, v int)");
        executeNet("CREATE INDEX IF NOT EXISTS " + index + " ON " + KEYSPACE + '.' + table + " (v)");
        executeNet("CREATE TYPE IF NOT EXISTS " + KEYSPACE + '.' + type + " (a int)");
        executeNet("CREATE FUNCTION IF NOT EXISTS " + function +
                   " (s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'");
        executeNet("CREATE AGGREGATE IF NOT EXISTS " + aggregate + " (int) SFUNC " + sfunc + " STYPE int");
        executeNet("CREATE MATERIALIZED VIEW IF NOT EXISTS " + KEYSPACE + '.' + view + " AS SELECT k, v FROM " +
                   KEYSPACE + '.' + table +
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
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, table)
                                  .getColumn(ColumnIdentifier.getInterned("w", false))).isNull();

        // the same statements are refused when they would change the schema
        assertThatThrownBy(() -> executeNet("CREATE TABLE IF NOT EXISTS " + KEYSPACE + ".dse6_new (k int PRIMARY KEY)"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(FROZEN);
        assertThatThrownBy(() -> execute("DROP INDEX IF EXISTS " + KEYSPACE + '.' + index))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(FROZEN);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(2);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, "dse6_new")).isNull();
        assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).findIndexedTable(index)).isPresent();
    }

    @Test
    public void statementsThatFailToApplyFailWithTheirOwnError() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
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
            assertThatThrownBy(() -> execute("CREATE MATERIALIZED VIEW " + KEYSPACE +
                                             ".dse6_disabled_view AS SELECT k, v FROM %s " +
                                             "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageNotContaining(FROZEN)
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
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("ALTER TABLE %s ADD w int");
            execute("INSERT INTO %s (k, v, w) VALUES (1, 1, 1)");
            assertRows(execute("SELECT w FROM %s WHERE k = 1"), row(1));
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
        assertThatThrownBy(() -> execute("ALTER TABLE %s ADD x int")).isInstanceOf(InvalidRequestException.class)
                                                                     .hasMessage(FROZEN);
    }

    /** In the DSE 5.1 mode the schema is frozen as in DSE_6_8, client path included, and the property lifts it. */
    @Test
    public void theSchemaIsFrozenInDse51ModeToo() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        String frozen = FROZEN.replace("DSE_6_8", "DSE_5_1");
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
            .hasMessage(frozen);
        }
        assertThatThrownBy(() -> executeNet("ALTER TABLE " + KEYSPACE + '.' + currentTable() + " ADD w int"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(frozen);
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

    @Test
    public void createMaterializedViewIsRefusedEvenWithThePropertyThatLiftsTheFreeze() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String refusal = "storage_compatibility_mode DSE_6_8 refuses CREATE MATERIALIZED VIEW: it is not available " +
                         "while the upgrade from DSE is in progress";
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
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
        assertThat(DseCompatRefusals.count("CREATE MATERIALIZED VIEW")).isEqualTo(3);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isZero();
        assertThat(Schema.instance.getKeyspaceMetadata(KEYSPACE).views.getNullable("dse6_view")).isNull();
    }

    /**
     * The DSE 6 modes run TRUNCATE with the freeze, through CQL and JMX: DSE 6 keeps the truncation records after a
     * rollback.
     */
    @Test
    public void truncateRunsWithTheFreezeInTheDse6Modes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                             StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(DseUpgradeGuards.schemaChangesFrozen()).isTrue();
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            executeNet("TRUNCATE %s");
            assertEmpty(execute("SELECT k, v FROM %s"));
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            execute("TRUNCATE %s");
            assertEmpty(execute("SELECT k, v FROM %s"));
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            StorageService.instance.truncate(KEYSPACE, currentTable());
            assertEmpty(execute("SELECT k, v FROM %s"));
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.TRUNCATE)).isZero();
    }

    /**
     * DSE_5_1 refuses TRUNCATE of a replicated table with the freeze, through CQL and JMX, and the property lifts it;
     * a local table is not refused.
     */
    @Test
    public void truncateIsRefusedWithTheFreezeInTheDse51Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        String refusal = "storage_compatibility_mode DSE_5_1 refuses TRUNCATE: it is not available while the upgrade " +
                         "from DSE is in progress";
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatThrownBy(() -> execute("TRUNCATE %s")).isInstanceOf(InvalidRequestException.class)
                                                         .hasMessage(refusal);
        // prepared in the mode, refused at execution
        PreparedStatement prepared = sessionNet().prepare("TRUNCATE " + KEYSPACE + '.' + currentTable());
        assertThatThrownBy(() -> sessionNet().execute(prepared.bind()))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessage(refusal);
        assertThatThrownBy(() -> StorageService.instance.truncate(KEYSPACE, currentTable()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(refusal);
        assertRows(execute("SELECT k, v FROM %s"), row(1, 1));
        execute("TRUNCATE system.available_ranges_v2");
        StorageService.instance.truncate("system", "available_ranges_v2");

        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("TRUNCATE %s");
            assertEmpty(execute("SELECT k, v FROM %s"));
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            executeNet("TRUNCATE %s");
            assertEmpty(execute("SELECT k, v FROM %s"));
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            StorageService.instance.truncate(KEYSPACE, currentTable());
            assertEmpty(execute("SELECT k, v FROM %s"));
        }
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.TRUNCATE)).isEqualTo(3);
    }

    /**
     * In DSE_5_1 a view keeps its own refusal of TRUNCATE through CQL, and neither a view over JMX nor a virtual table
     * is counted as a refusal of the freeze.
     */
    @Test
    public void truncateInDse51ModeOfAViewAndOfAVirtualTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatThrownBy(() -> executeNet("TRUNCATE %s")).isInstanceOf(InvalidQueryException.class)
                                                            .hasMessage("storage_compatibility_mode DSE_5_1 refuses " +
                                                                        "TRUNCATE: it is not available while the " +
                                                                        "upgrade from DSE is in progress");
        assertThatThrownBy(() -> execute("TRUNCATE " + KEYSPACE + '.' + view))
        .hasMessageContaining("Cannot TRUNCATE materialized view directly");
        StorageService.instance.truncate(KEYSPACE, view);
        AtomicBoolean truncated = new AtomicBoolean();
        TableMetadata virtual = TableMetadata.builder("dse6_freeze_virtual", "t")
                                             .kind(TableMetadata.Kind.VIRTUAL)
                                             .addPartitionKeyColumn("k", Int32Type.instance)
                                             .build();
        VirtualKeyspaceRegistry.instance.register(new VirtualKeyspace("dse6_freeze_virtual", List.of(
        new AbstractVirtualTable(virtual)
        {
            public DataSet data()
            {
                return new SimpleDataSet(metadata());
            }

            @Override
            public void truncate()
            {
                truncated.set(true);
            }
        })));
        executeNet("TRUNCATE dse6_freeze_virtual.t");
        assertThat(truncated).isTrue();
        assertRows(execute("SELECT k, v FROM %s"), row(1, 1));
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.TRUNCATE)).isEqualTo(1);
    }

    /** Outside the DSE modes TRUNCATE runs as before, through CQL and JMX. */
    @Test
    public void truncateIsUnchangedOutsideTheDseModes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1,
                                                                             StorageCompatibilityMode.CASSANDRA_4,
                                                                             StorageCompatibilityMode.UPGRADING,
                                                                             StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            executeNet("TRUNCATE %s");
            assertEmpty(execute("SELECT k, v FROM %s"));
            execute("INSERT INTO %s (k, v) VALUES (1, 1)");
            StorageService.instance.truncate(KEYSPACE, currentTable());
            assertEmpty(execute("SELECT k, v FROM %s"));
        }
        assertThat(DseCompatRefusals.total()).isZero();
    }

    @Test
    public void noneModeIsUnchanged() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        execute("ALTER TABLE %s ADD w int");
        execute("DROP MATERIALIZED VIEW " + KEYSPACE + '.' + view);
        execute("DROP TABLE %s");
        assertThat(DseCompatRefusals.total()).isZero();
    }
}
