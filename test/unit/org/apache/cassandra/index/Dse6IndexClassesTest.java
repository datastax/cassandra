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

package org.apache.cassandra.index;

import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SchemaCQLHelper;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Index classes in a schema that came from DataStax Enterprise: the 6.8 name of the storage-attached index
 * resolves to ours, and an index type this software does not have is refused in every mode, DSE's included.
 */
public class Dse6IndexClassesTest extends CQLTester
{
    private static final String SOLR_INDEX = "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex";
    /** An index class that exists nowhere. */
    private static final String FOREIGN_INDEX = "com.example.MissingIndex";

    private StorageCompatibilityMode modeBefore;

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
    public void dse68ClassNameIsAnAliasOfTheStorageAttachedIndex() throws Throwable
    {
        assertThat(IndexMetadata.expandAliases("com.datastax.bdp.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());
        assertThat(IndexMetadata.expandAliases("COM.datastax.BDP.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        IndexMetadata dseSai = addDseSaiIndex();
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'two')");
        assertRows(execute("SELECT k FROM %s WHERE v = 'two'"), row(2));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.indexManager.getIndexByName("dse_sai_index")).isInstanceOf(StorageAttachedIndex.class);

        // CREATE INDEX IF NOT EXISTS with the DSE name, named or not, leaves the existing index as it is
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        execute("CREATE CUSTOM INDEX IF NOT EXISTS dse_sai_index ON %s (v) USING '" + IndexMetadata.DSE_STORAGE_ATTACHED_INDEX + "'");
        execute("CREATE CUSTOM INDEX IF NOT EXISTS ON %s (v) USING '" + IndexMetadata.DSE_STORAGE_ATTACHED_INDEX + "'");
        assertThat(currentTableMetadata().indexes).containsExactly(dseSai);
    }

    /**
     * DESCRIBE and the schema of a snapshot write the index of DSE 6.8's class as 'StorageAttachedIndex', which this
     * software and DSE 6.8 and 6.9 resolve to their storage-attached index, so that the statement runs on a new table.
     */
    @Test
    public void dse68ClassNameIsDescribedAsTheStorageAttachedIndexAlias() throws Throwable
    {
        requireNetwork();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, w text)");
        addDseSaiIndex();
        addDseSaiIndex("mixed_case_index", "w", "COM.datastax.BDP.index.StorageAttachedIndex");
        String statement = "CREATE CUSTOM INDEX dse_sai_index ON " + KEYSPACE + '.' + currentTable() +
                           " (v) USING 'StorageAttachedIndex';";
        String mixedCase = "CREATE CUSTOM INDEX mixed_case_index ON " + KEYSPACE + '.' + currentTable() +
                           " (w) USING 'StorageAttachedIndex';";
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore, StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(SchemaCQLHelper.getIndexesAsCQL(currentTableMetadata(), false)).as(mode.name())
                                                                                      .containsExactlyInAnyOrder(statement,
                                                                                                                 mixedCase);
            assertRowsNet(executeNet("DESCRIBE INDEX " + KEYSPACE + ".dse_sai_index"),
                          row(KEYSPACE, "index", "dse_sai_index", statement));
            assertRowsNet(executeNet("DESCRIBE INDEX " + KEYSPACE + ".mixed_case_index"),
                          row(KEYSPACE, "index", "mixed_case_index", mixedCase));
        }

        // the statement creates the index of this software on a new table
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        String described = currentTable();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute(statement.replace(described, table).replace("dse_sai_index", "copy_index"));
        waitForIndexQueryable("copy_index");
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("copy_index"))
        .isInstanceOf(StorageAttachedIndex.class);
    }

    /** Adds to the current table the index on v of the schema loaded from DSE 6.8, with DSE's class name. */
    private IndexMetadata addDseSaiIndex()
    {
        return addDseSaiIndex("dse_sai_index", "v", IndexMetadata.DSE_STORAGE_ATTACHED_INDEX);
    }

    /** Adds to the current table an index of the schema loaded from DSE 6.8, with the class name given. */
    private IndexMetadata addDseSaiIndex(String name, String column, String className)
    {
        TableMetadata current = currentTableMetadata();
        IndexMetadata dseSai = IndexMetadata.fromSchemaMetadata(name,
                                                                IndexMetadata.Kind.CUSTOM,
                                                                Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, className,
                                                                       IndexTarget.TARGET_OPTION_NAME, column));
        TableMetadata withDseSai = current.unbuild().indexes(current.indexes.with(dseSai)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata ksm = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(ksm.withSwapped(ksm.tables.withSwapped(withDseSai)));
        });
        waitForIndexQueryable(name);
        return dseSai;
    }

    @Test
    public void dse68ClassNameIsRefusedInNewIndexes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore, StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String className : new String[]{ IndexMetadata.DSE_STORAGE_ATTACHED_INDEX, "COM.datastax.BDP.index.StorageAttachedIndex" })
            {
                assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s (v) USING '" + className + "'"))
                .as(mode + " " + className)
                .hasMessage("Index class '" + className + "' is the DataStax Enterprise name of the storage-attached index, " +
                            "accepted only in a schema loaded from DSE; use 'StorageAttachedIndex' instead");
            }
        }
        assertThat(currentTableMetadata().indexes.isEmpty()).isTrue();
    }

    @Test
    public void unknownIndexClassIsRefusedInEveryMode() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IndexMetadata solrLike = IndexMetadata.fromSchemaMetadata("dse_solr_index",
                                                                  IndexMetadata.Kind.CUSTOM,
                                                                  Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, SOLR_INDEX,
                                                                         IndexTarget.TARGET_OPTION_NAME, "c"));
        IndexMetadata foreign = IndexMetadata.fromSchemaMetadata("foreign_index",
                                                                 IndexMetadata.Kind.CUSTOM,
                                                                 Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, FOREIGN_INDEX,
                                                                        IndexTarget.TARGET_OPTION_NAME, "c"));

        // a DSE index class is refused like any other missing class
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore, StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (IndexMetadata index : new IndexMetadata[]{ solrLike, foreign })
            {
                assertThatThrownBy(() -> cfs.indexManager.addIndex(index, true))
                .as(mode + " " + index.name)
                .hasMessageContaining("Unable to find Index class")
                .hasMessageContaining(index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME));
            }
            assertThat(cfs.indexManager.listIndexes()).isEmpty();
        }
    }

    @Test
    public void ignorePropertyIsUnchangedInEveryMode() throws Throwable
    {
        String managerMessage = "Cannot find index type " + FOREIGN_INDEX + ", but '" +
                                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.getKey() +
                                "' is true so creating noop index foreign_index";
        String message = ignorePropertyMessage("foreign_index", "c");
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore,
                                                                               StorageCompatibilityMode.DSE_6_8 })
        {
            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            Map<String, String> options = Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, FOREIGN_INDEX,
                                                 IndexTarget.TARGET_OPTION_NAME, "c");
            IndexMetadata foreign = IndexMetadata.fromSchemaMetadata("foreign_index", IndexMetadata.Kind.CUSTOM,
                                                                     options);

            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE,
                                                                      true))
            {
                withLogAppender(SecondaryIndexManager.class, managerLog -> withLogAppender(NoopIndex.class, noopLog -> {
                    cfs.indexManager.addIndex(foreign, true);
                    // the ERROR of the manager and the one of the no-op index, with the texts they always had
                    assertThat(managerLog.list).as(mode.toString())
                                               .noneMatch(e -> e.getFormattedMessage().contains("DSE_6"))
                                               .anyMatch(e -> e.getLevel() == Level.ERROR &&
                                                              e.getFormattedMessage().equals(managerMessage));
                    assertThat(noopLog.list).as(mode.toString()).hasSize(1);
                    assertThat(noopLog.list.get(0).getLevel()).as(mode.toString()).isEqualTo(Level.ERROR);
                    assertThat(noopLog.list.get(0).getFormattedMessage()).as(mode.toString()).isEqualTo(message);
                }));
                Index noop = cfs.indexManager.getIndexByName("foreign_index");
                assertThat(((NoopIndex) noop).getUnsupportedMessage()).as(mode.toString()).isEqualTo(message);
                ColumnMetadata c = currentTableMetadata().getColumn(ColumnIdentifier.getInterned("c", false));
                assertThat(noop.dependsOn(c)).as(mode.toString()).isTrue();
            }
        }
    }

    /** The message of a no-op index of the class FOREIGN_INDEX loaded because of the ignore property, on a column of the current table. */
    private static String ignorePropertyMessage(String index, String column)
    {
        return "Custom index " + KEYSPACE + '.' + index + " of type '" + FOREIGN_INDEX + "' on column " + column + " is not supported anymore. " +
               CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.getKey() + " is enabled so using an noop index that will ignore writes and won't be " +
               "queryable. Please drop this index and/or use a Storage Attached Index (SAI) instead.";
    }

    @Test
    public void tableWithUnknownIndexClassCannotBeAltered() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE, true))
        {
            // the property loads the index as a no-op index
            TableMetadata current = currentTableMetadata();
            IndexMetadata unknown = IndexMetadata.fromSchemaMetadata("foreign_index",
                                                                     IndexMetadata.Kind.CUSTOM,
                                                                     Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, FOREIGN_INDEX,
                                                                            IndexTarget.TARGET_OPTION_NAME, "v"));
            TableMetadata withUnknown = current.unbuild().indexes(current.indexes.with(unknown)).build();
            Schema.instance.transform(schema -> {
                KeyspaceMetadata ksm = schema.getNullable(KEYSPACE);
                return schema.withAddedOrUpdated(ksm.withSwapped(ksm.tables.withSwapped(withUnknown)));
            });
            assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("foreign_index")).isInstanceOf(NoopIndex.class);

            // but the table cannot be altered while the index is in its schema, in any mode
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore, StorageCompatibilityMode.DSE_6_8 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                assertThatThrownBy(() -> execute("ALTER TABLE %s ADD d int"))
                .as(mode.toString())
                .hasMessageContaining("Unable to find custom indexer class '" + FOREIGN_INDEX + "'");
            }

            // and dropping it works (the loop ends in the DSE 6 mode, whose schema freeze the property lifts)
            try (WithProperties allowDdl = new WithProperties()
                                           .set(CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                execute("DROP INDEX " + KEYSPACE + ".foreign_index");
                assertThat(currentTableMetadata().indexes.isEmpty()).isTrue();
                execute("ALTER TABLE %s ADD d int");
            }
        }
    }
}
