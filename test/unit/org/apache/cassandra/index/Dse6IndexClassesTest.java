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

import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Dse51SchemaRows;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Index classes in a schema that came from DataStax Enterprise: the 6.8 name of the storage-attached index
 * resolves to ours, and an index type this software does not have is refused in every mode, DSE's with a text of
 * its own; in the DSE 6 mode a DSE Search index is refused whatever the properties (DSE Search is not supported). In
 * the DSE 5.1 mode the same, for DSE 5.1's classes (SASI among them).
 */
public class Dse6IndexClassesTest extends CQLTester
{
    private static final String SOLR_INDEX = "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex";
    /** An index class that exists nowhere. */
    private static final String FOREIGN_INDEX = "com.example.MissingIndex";
    /** A DSE index class that is not a DSE Search one. */
    private static final String OTHER_DSE_INDEX = "com.datastax.bdp.example.MissingIndex";

    private InternodeCompatibilityMode modeBefore;

    private StorageCompatibilityMode storageModeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
    }

    @Test
    public void dse68ClassNameIsAnAliasOfTheStorageAttachedIndex() throws Throwable
    {
        assertThat(IndexMetadata.expandAliases("com.datastax.bdp.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());
        assertThat(IndexMetadata.expandAliases("COM.datastax.BDP.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());

        // an index of the schema loaded from DSE 6.8
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        TableMetadata current = currentTableMetadata();
        IndexMetadata dseSai = IndexMetadata.fromSchemaMetadata("dse_sai_index",
                                                                IndexMetadata.Kind.CUSTOM,
                                                                Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, IndexMetadata.DSE_STORAGE_ATTACHED_INDEX,
                                                                       IndexTarget.TARGET_OPTION_NAME, "v"));
        TableMetadata withDseSai = current.unbuild().indexes(current.indexes.with(dseSai)).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata ksm = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(ksm.withSwapped(ksm.tables.withSwapped(withDseSai)));
        });
        waitForIndexQueryable("dse_sai_index");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'two')");
        assertRows(execute("SELECT k FROM %s WHERE v = 'two'"), row(2));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.indexManager.getIndexByName("dse_sai_index")).isInstanceOf(StorageAttachedIndex.class);

        // CREATE INDEX IF NOT EXISTS with the DSE name, named or not, leaves the existing index as it is
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        execute("CREATE CUSTOM INDEX IF NOT EXISTS dse_sai_index ON %s (v) USING '" + IndexMetadata.DSE_STORAGE_ATTACHED_INDEX + "'");
        execute("CREATE CUSTOM INDEX IF NOT EXISTS ON %s (v) USING '" + IndexMetadata.DSE_STORAGE_ATTACHED_INDEX + "'");
        assertThat(currentTableMetadata().indexes).containsExactly(dseSai);
    }

    @Test
    public void dse68ClassNameIsRefusedInNewIndexes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        for (InternodeCompatibilityMode mode : new InternodeCompatibilityMode[]{ InternodeCompatibilityMode.NONE, InternodeCompatibilityMode.DSE_6 })
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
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

        IndexMetadata otherDse = IndexMetadata.fromSchemaMetadata("dse_other_index",
                                                                  IndexMetadata.Kind.CUSTOM,
                                                                  Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, OTHER_DSE_INDEX,
                                                                         IndexTarget.TARGET_OPTION_NAME, "c"));

        // a DSE index class is refused with a text of its own (a DSE Search one, in the DSE 6 mode, with the text of
        // that mode), any other missing class with the usual error
        for (InternodeCompatibilityMode mode : new InternodeCompatibilityMode[]{ InternodeCompatibilityMode.NONE, InternodeCompatibilityMode.DSE_6 })
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
            assertThatThrownBy(() -> cfs.indexManager.addIndex(solrLike, true))
            .as(mode.toString())
            .cause()
            .hasMessage(mode == InternodeCompatibilityMode.DSE_6 ? searchIndexRefusal("dse_solr_index", SOLR_INDEX)
                                                                 : dseOnlyIndexRefusal("dse_solr_index", SOLR_INDEX));
            assertThatThrownBy(() -> cfs.indexManager.addIndex(otherDse, true))
            .as(mode.toString())
            .cause()
            .hasMessage(dseOnlyIndexRefusal("dse_other_index", OTHER_DSE_INDEX));
            assertThatThrownBy(() -> cfs.indexManager.addIndex(foreign, true))
            .as(mode.toString())
            .hasMessageContaining("Unable to find Index class")
            .hasMessageNotContaining("DSE-only");
            assertThat(cfs.indexManager.listIndexes()).isEmpty();
        }
    }

    /** The refusal of an index of the current table of a DSE class, in every mode. */
    private String dseOnlyIndexRefusal(String index, String className)
    {
        return "Cannot load the DSE-only index " + KEYSPACE + '.' + currentTable() + '.' + index + " (" + className + "). DSE Search and the " +
               "other DSE features outside DSE core are not supported by this software, and a cluster using them cannot be upgraded: the " +
               "index must be dropped on DSE before the upgrade (a node being upgraded that refuses it: roll it back to DSE, drop the " +
               "index there and upgrade it again)";
    }

    /** The refusal of an index of the current table of a DSE Search class in DSE_6 mode. */
    private String searchIndexRefusal(String index, String className)
    {
        return "storage_compatibility_mode DSE_6_8 refused: the schema contains the DSE Search index " +
               KEYSPACE + '.' + currentTable() + '.' + index + " (" + className + "); DSE Search is not supported by " +
               "this software. Roll this node back to DSE, drop the search index there (DROP SEARCH INDEX ON " +
               KEYSPACE + '.' + currentTable() + ") and upgrade it again";
    }

    @Test
    public void searchIndexIsRefusedInDse6ModeWhateverTheProperties() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        // every DSE Search class, DSE 6's and the earlier releases' names, whatever the target
        String[][] searchIndexes = { { "t_solr_query_index", SOLR_INDEX, "solr_query" },
                                     { "thrift_index", "com.datastax.bdp.search.solr.ThriftSolrSecondaryIndex", "v" },
                                     { "legacy_index", "com.datastax.bdp.cassandra.index.solr.Cql3SolrSecondaryIndex", "v" } };
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE, true))
        {
            for (String[] search : searchIndexes)
            {
                IndexMetadata index = IndexMetadata.fromSchemaMetadata(search[0], IndexMetadata.Kind.CUSTOM,
                                                                       Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, search[1],
                                                                              IndexTarget.TARGET_OPTION_NAME, search[2]));
                assertThatThrownBy(() -> cfs.indexManager.addIndex(index, true))
                .as(search[1])
                .cause()
                .hasMessage(searchIndexRefusal(search[0], search[1]));
                assertThat(cfs.indexManager.getIndexByName(search[0])).isNull();
                // the validation of a table carrying it refuses it as a missing class, as for any other
                assertThatThrownBy(() -> index.validate(currentTableMetadata()))
                .as(search[1])
                .isInstanceOf(ConfigurationException.class)
                .hasMessage("Unable to find custom indexer class '" + search[1] + '\'');
            }
        }
        // without the mode the ignore property still loads it as a no-op index
        IndexMetadata thriftSearch = IndexMetadata.fromSchemaMetadata("thrift_index", IndexMetadata.Kind.CUSTOM,
                                                                      Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "com.datastax.bdp.search.solr.ThriftSolrSecondaryIndex",
                                                                             IndexTarget.TARGET_OPTION_NAME, "v"));
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE, true))
        {
            cfs.indexManager.addIndex(thriftSearch, true);
            assertThat(cfs.indexManager.getIndexByName("thrift_index")).isInstanceOf(NoopIndex.class);
        }
    }

    @Test
    public void ignorePropertyIsUnchangedInEveryMode() throws Throwable
    {
        String managerMessage = "Cannot find index type " + FOREIGN_INDEX + ", but '" +
                                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.getKey() +
                                "' is true so creating noop index foreign_index";
        String message = ignorePropertyMessage("foreign_index", "c");
        for (InternodeCompatibilityMode mode : new InternodeCompatibilityMode[]{ InternodeCompatibilityMode.NONE,
                                                                                 InternodeCompatibilityMode.DSE_6 })
        {
            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            Map<String, String> options = Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, FOREIGN_INDEX,
                                                 IndexTarget.TARGET_OPTION_NAME, "c");
            IndexMetadata foreign = IndexMetadata.fromSchemaMetadata("foreign_index", IndexMetadata.Kind.CUSTOM,
                                                                     options);

            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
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

            // but the table cannot be altered while the index is in its schema, in any mode (in DSE_6 the error comes
            // before the refusal of the schema freeze)
            for (InternodeCompatibilityMode mode : new InternodeCompatibilityMode[]{ InternodeCompatibilityMode.NONE, InternodeCompatibilityMode.DSE_6 })
            {
                DatabaseDescriptor.setInternodeCompatibilityMode(mode);
                assertThatThrownBy(() -> execute("ALTER TABLE %s ADD d int"))
                .as(mode.toString())
                .hasMessageContaining("Unable to find custom indexer class '" + FOREIGN_INDEX + "'");
            }

            // and dropping it works (the loop ends in DSE_6, whose schema freeze is lifted by its property)
            try (WithProperties allowDdl = new WithProperties().set(CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL,
                                                                    true))
            {
                execute("DROP INDEX " + KEYSPACE + ".foreign_index");
                assertThat(currentTableMetadata().indexes.isEmpty()).isTrue();
                execute("ALTER TABLE %s ADD d int");
            }
        }
    }

    /**
     * In DSE_5_1 mode the SASI index of the DSE 5.1.51 fixtures (its class as DSE 5.1.51 stored it in
     * {@code system_schema.indexes}), a class this software does not have, is refused as without the mode, and loads as
     * a no-op index only with the ignore property; the two DSE Search class names of DSE 5.1 are refused whatever the
     * properties, the refusal naming the mode; a new custom index must name a class that exists, with the schema freeze
     * lifted.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void dse51IndexClassesAreRefusedAsInDse6Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String found = null;
        for (List<PartitionUpdate> sstable : Dse51SchemaRows.partitions(SchemaKeyspaceTables.INDEXES))
            for (PartitionUpdate partition : sstable)
                for (Row row : partition.rows())
                {
                    ColumnMetadata options = partition.metadata().getColumn(ByteBufferUtil.bytes("options"));
                    Cell<?> cell = row.getCell(options);
                    if (Dse51SchemaRows.keyspaceOf(partition).equals(Dse51SchemaRows.KEYSPACE) && cell != null)
                    {
                        Map<String, String> values = ((MapType<String, String>) options.type).compose(cell.buffer());
                        found = values.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
                    }
                }
        String sasi = found;
        assertThat(sasi).isEqualTo("org.apache.cassandra.index.sasi.SASIIndex");
        IndexMetadata sasiIndex = IndexMetadata.fromSchemaMetadata("sasi_t_v", IndexMetadata.Kind.CUSTOM,
                                                                   Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, sasi,
                                                                          IndexTarget.TARGET_OPTION_NAME, "v"));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        assertThatThrownBy(() -> cfs.indexManager.addIndex(sasiIndex, true))
        .hasMessageContaining("Unable to find Index class")
        .hasMessageNotContaining("DSE");
        assertThatThrownBy(() -> sasiIndex.validate(currentTableMetadata()))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("Unable to find custom indexer class '" + sasi + '\'');
        assertThat(cfs.indexManager.getIndexByName("sasi_t_v")).isNull();

        try (WithProperties properties = new WithProperties().set(INDEX_UNKNOWN_IGNORE, true))
        {
            for (String className : List.of("com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex",
                                            "com.datastax.bdp.cassandra.index.solr.Cql3SolrSecondaryIndex"))
            {
                IndexMetadata index =
                    IndexMetadata.fromSchemaMetadata("solr_index", IndexMetadata.Kind.CUSTOM,
                                                     Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, className,
                                                            IndexTarget.TARGET_OPTION_NAME, "solr_query"));
                String refusal = "storage_compatibility_mode DSE_5_1 refused: the schema contains the DSE Search " +
                                 "index " + KEYSPACE + '.' + currentTable() + ".solr_index (" + className + "); DSE " +
                                 "Search is not supported by this software. Roll this node back to DSE 5.1; if no " +
                                 "other node runs this software, drop the search index there (DROP SEARCH INDEX ON " +
                                 KEYSPACE + '.' + currentTable() + ") and upgrade it again; otherwise, in the mixed " +
                                 "phase, which makes no schema or grant change (the nodes of this software do not " +
                                 "take DSE 5.1's schema changes), upgrade no further node and report to the upgrade " +
                                 "owner";
                assertThatThrownBy(() -> cfs.indexManager.addIndex(index, true)).as(className)
                .cause()
                .hasMessage(refusal);
                assertThat(cfs.indexManager.getIndexByName("solr_index")).as(className).isNull();
                // the validation of a table carrying it refuses it as a missing class, as without the mode
                assertThatThrownBy(() -> index.validate(currentTableMetadata())).as(className)
                .isInstanceOf(ConfigurationException.class)
                .hasMessage("Unable to find custom indexer class '" + className + '\'');
            }

            // the ignore property loads the SASI index as a no-op index, as without the mode
            cfs.indexManager.addIndex(sasiIndex, true);
            Index noop = cfs.indexManager.getIndexByName("sasi_t_v");
            assertThat(noop).isInstanceOf(NoopIndex.class);
            assertThat(((NoopIndex) noop).getUnsupportedMessage())
            .isEqualTo("Custom index " + KEYSPACE + ".sasi_t_v of type '" + sasi + "' on column v is not supported " +
                       "anymore. " + INDEX_UNKNOWN_IGNORE.getKey() + " is enabled so using an noop index that will " +
                       "ignore writes and won't be queryable. Please drop this index and/or use a Storage Attached " +
                       "Index (SAI) instead.");
        }

        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            assertThatThrownBy(() -> execute("CREATE CUSTOM INDEX ON %s (v) USING '" + FOREIGN_INDEX + '\''))
            .hasMessageContaining("Unable to find custom indexer class '" + FOREIGN_INDEX + '\'');
        }
    }
}
