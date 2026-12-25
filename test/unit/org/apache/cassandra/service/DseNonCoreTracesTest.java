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

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.cql3.QueryProcessor.executeOnceInternal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The startup check of the traces of the DSE features this software does not support: each kind of trace refuses the
 * start in the DSE 6 mode, one refusal lists them all, a node DSE ran as a Cassandra node has none, and nothing is read
 * outside the mode.
 */
public class DseNonCoreTracesTest extends CQLTester
{
    private static final String REFUSAL = "storage_compatibility_mode DSE_6_8 refuses starting with DSE features: " +
                                          "this software does not support them; remove them on DSE as the preflight " +
                                          "report says; found: ";
    private static final String SOLR_INDEX = "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex";
    private static final String SIMPLE = " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}";

    private StorageCompatibilityMode modeBefore;
    private File metadataBefore;
    private Path root;

    @BeforeClass
    public static void setUpSystemDistributed()
    {
        // the drop of a materialized view records it in system_distributed, which a test node has without the network
        if (Schema.instance.getKeyspaceMetadata(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME) == null)
            SchemaTestUtil.addOrUpdateKeyspace(SystemDistributedKeyspace.metadata(), true);
    }

    @Before
    public void setUp() throws Exception
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        metadataBefore = DatabaseDescriptor.getMetadataDirectory();
        root = Files.createTempDirectory("dsenoncore");
        DatabaseDescriptor.setMetadataDirectory(new File(Files.createDirectories(root.resolve("metadata"))));
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DatabaseDescriptor.setMetadataDirectory(metadataBefore);
        new File(root).deleteRecursive();
    }

    private static void dse6()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    private static String refusal()
    {
        try
        {
            DseNonCoreTraces.verifyAtStartup();
            return null;
        }
        catch (StartupException e)
        {
            assertThat(e.returnCode).isEqualTo(StartupException.ERR_WRONG_CONFIG);
            return e.getMessage();
        }
    }

    @Test
    public void aNodeDseRanAsACassandraNodeHasNoTrace() throws Exception
    {
        // DSE core's keyspaces and names that differ from the traces by case or suffix only are not traces
        for (String keyspace : new String[]{ "dse_system", "solr_admin", "hivemetastore", "dsefs2" })
            schemaChange("CREATE KEYSPACE IF NOT EXISTS " + keyspace + SIMPLE);
        // a plain file named solr.data is not DSE Search's directory
        File plainFile = new File(DatabaseDescriptor.getAllDataFileLocations()[0], DseNonCoreTraces.SOLR_DATA);
        Files.createFile(plainFile.toPath());
        try
        {
            dse6();
            // no nodes directory: a node that never ran DSE
            assertThat(refusal()).isNull();
            for (DseVersion version : DseVersion.values())
            {
                DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(), version, false);
                assertThat(refusal()).as(version.dir).isNull();
            }
        }
        finally
        {
            plainFile.delete();
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            for (String keyspace : new String[]{ "dse_system", "solr_admin", "hivemetastore", "dsefs2" })
                schemaChange("DROP KEYSPACE IF EXISTS " + keyspace);
        }
    }

    @Test
    public void aWorkloadOtherThanCassandraOfThisNodeRefusesTheStart() throws Exception
    {
        dse6();
        editNodesLocal(local -> local.put("workloads", List.of("Search", "Cassandra")));
        assertThat(refusal()).isEqualTo(REFUSAL + "[this node's workloads [Search, Cassandra]]");

        editNodesLocal(local -> local.put("graph", true));
        assertThat(refusal()).isEqualTo(REFUSAL + "[this node's graph true]");

        // the legacy single string alone
        editNodesLocal(local -> local.put("workload", "SearchAnalytics"));
        assertThat(refusal()).isEqualTo(REFUSAL + "[this node's workload SearchAnalytics]");

        // what DSE writes when it does not know the workload
        editNodesLocal(local -> local.put("workloads", List.of("Unknown")));
        assertThat(refusal()).isNull();
    }

    @Test
    public void everyKeyspaceOfAnUnsupportedFeatureRefusesTheStart() throws Throwable
    {
        for (String keyspace : List.of("dse_analytics", "HiveMetaStore", "dsefs", "cfs", "cfs_archive", "dse_advrep"))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            String quoted = '"' + keyspace + '"';
            schemaChange("CREATE KEYSPACE " + quoted + SIMPLE);
            try
            {
                dse6();
                assertThat(refusal()).as(keyspace).isEqualTo(REFUSAL + "[keyspace " + keyspace + ']');
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
                schemaChange("DROP KEYSPACE " + quoted);
            }
        }
    }

    @Test
    public void aGraphKeyspaceRefusesTheStart()
    {
        // DSE Graph's column of system_schema.keyspaces, which this software keeps
        String update = "UPDATE system_schema.keyspaces SET graph_engine = ? WHERE keyspace_name = ?";
        executeOnceInternal(update, "Core", KEYSPACE);
        try
        {
            dse6();
            assertThat(refusal()).isEqualTo(REFUSAL + "[graph keyspace " + KEYSPACE + ']');
        }
        finally
        {
            executeOnceInternal(update, null, KEYSPACE);
        }
    }

    /**
     * A DSE 6.8 Classic graph without graph_engine refuses the start: the keyspaces g and g_system, the last with the
     * graph's shared_data table. Keyspaces orders and orders_system, without that table, are no graph.
     */
    @Test
    public void aClassicGraphWithoutGraphEngineRefusesTheStart() throws Throwable
    {
        List<String> keyspaces = List.of("g", "g_system", "orders", "orders_system");
        for (String keyspace : keyspaces)
            schemaChange("CREATE KEYSPACE " + keyspace + SIMPLE);
        schemaChange("CREATE TABLE g_system.shared_data (dataspace text PRIMARY KEY)");
        schemaChange("CREATE TABLE orders_system.events (k int PRIMARY KEY)");
        try
        {
            dse6();
            assertThat(refusal()).isEqualTo(REFUSAL + "[graph keyspace g]");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            for (String keyspace : keyspaces)
                schemaChange("DROP KEYSPACE " + keyspace);
        }
    }

    @Test
    public void aSearchIndexRefusesTheStart()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        TableMetadata table = currentTableMetadata();
        IndexMetadata index = IndexMetadata.fromSchemaMetadata("t_solr_query_index", IndexMetadata.Kind.CUSTOM,
                                                               Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, SOLR_INDEX,
                                                                      IndexTarget.TARGET_OPTION_NAME, "v"));
        // DSE wrote it in the schema the node loads; here the table can only carry it as a no-op index
        swap(table.unbuild().indexes(table.indexes.with(index)).build());
        dse6();
        assertThat(refusal()).isEqualTo(REFUSAL + "[search index " + table + ".t_solr_query_index]");
    }

    @Test
    public void theClassesOfDseSearch()
    {
        assertThat(DseNonCoreTraces.isSearchIndexClass(SOLR_INDEX)).isTrue();
        assertThat(DseNonCoreTraces.isSearchIndexClass("com.datastax.bdp.search.solr.ThriftSolrSecondaryIndex")).isTrue();
        assertThat(DseNonCoreTraces.isSearchIndexClass("com.datastax.bdp.cassandra.index.solr.SolrSecondaryIndex"))
        .isTrue();
        // DSE 6.8's name of SAI is an alias of it, not DSE Search
        assertThat(DseNonCoreTraces.isSearchIndexClass(IndexMetadata.DSE_STORAGE_ATTACHED_INDEX)).isFalse();
        assertThat(DseNonCoreTraces.isSearchIndexClass("org.apache.cassandra.index.sai.StorageAttachedIndex")).isFalse();
        assertThat(DseNonCoreTraces.isSearchIndexClass(null)).isFalse();
    }

    @Test
    public void anUnreadableNodesLocalFailsTheStart() throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(),
                                                       DseVersion.DSE_6_9_26, false);
        Files.write(nodes.resolve("local"), new byte[]{ (byte) 0xc1 }); // a msgpack byte that is never used
        assertThat(refusal()).isNull();
        dse6();
        assertThatThrownBy(DseNonCoreTracesTest::refusal)
        .hasMessage("Failed to read the DSE workloads from the node metadata file " + nodes.resolve("local"));
    }

    @Test
    public void aMaterializedViewRefusesTheStart() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createViewAsync("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                      "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        dse6();
        assertThat(refusal()).isEqualTo(REFUSAL + "[materialized view " + KEYSPACE + '.' + view + ']');

        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        execute("DROP MATERIALIZED VIEW " + KEYSPACE + '.' + view);
        dse6();
        assertThat(refusal()).isNull();
    }

    @Test
    public void everyTraceIsListedInOneRefusal() throws Throwable
    {
        schemaChange("CREATE KEYSPACE dse_advrep" + SIMPLE);
        File[] dataDirectories = DatabaseDescriptor.getAllDataFileLocations();
        File solrData = new File(dataDirectories[dataDirectories.length - 1], DseNonCoreTraces.SOLR_DATA);
        solrData.createDirectoriesIfNotExists();
        try
        {
            editNodesLocal(local -> local.put("graph", true));
            dse6();
            assertThat(refusal()).isEqualTo(REFUSAL + "[this node's graph true, keyspace dse_advrep, directory " +
                                            solrData + ']');
        }
        finally
        {
            solrData.deleteRecursive();
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            schemaChange("DROP KEYSPACE dse_advrep");
        }
    }

    /**
     * DSE_5_1 refuses the traces of DSE 6 and those of DSE 5.1: the keyspaces of its Analytics and Search, and the
     * three keyspaces of a graph, named by the graph's, the last of LocalStrategy as DSE 5.1 writes it; user keyspaces
     * with the same suffixes are no trace, nor are any of these in DSE 6.
     */
    @Test
    public void theDse51ModeRefusesTheStartToo() throws Throwable
    {
        List<String> keyspaces = List.of("dse_advrep", "spark_system", "solr_admin", "g", "g_system", "g_pvt",
                                         "h_system", "h_pvt", "orders", "orders_system", "orders_pvt");
        for (String keyspace : keyspaces)
            schemaChange("CREATE KEYSPACE " + keyspace + SIMPLE);
        executeOnceInternal("UPDATE system_schema.keyspaces SET replication = {'class': '" +
                            LocalStrategy.class.getName() + "'} WHERE keyspace_name = 'g_pvt'");
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            String refusal = refusal();
            assertThat(refusal).startsWith(REFUSAL.replace("DSE_6_8", "DSE_5_1") + '[');
            List<String> found = List.of(refusal.substring(refusal.indexOf('[') + 1, refusal.length() - 1)
                                                .split(", "));
            assertThat(found).containsExactlyInAnyOrder("keyspace dse_advrep", "keyspace spark_system",
                                                        "keyspace solr_admin", "graph keyspace g");
            dse6();
            assertThat(refusal()).isEqualTo(REFUSAL + "[keyspace dse_advrep]");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            for (String keyspace : keyspaces)
                schemaChange("DROP KEYSPACE " + keyspace);
        }
    }

    @Test
    public void nothingIsReadOutsideTheMode() throws Throwable
    {
        schemaChange("CREATE KEYSPACE dse_advrep" + SIMPLE);
        try
        {
            editNodesLocal(local -> local.put("graph", true));
            assertThat(refusal()).isNull();
        }
        finally
        {
            schemaChange("DROP KEYSPACE dse_advrep");
        }
    }

    /** Puts {@code table} in the schema, its indexes of a class not found loaded as no-op indexes. */
    private static void swap(TableMetadata table)
    {
        try (WithProperties ignore = new WithProperties().set(INDEX_UNKNOWN_IGNORE, true))
        {
            Schema.instance.transform(schema -> {
                KeyspaceMetadata ksm = schema.getNullable(table.keyspace);
                return schema.withAddedOrUpdated(ksm.withSwapped(ksm.tables.withSwapped(table)));
            });
        }
    }

    /** Installs the nodes files DSE 6.9 wrote for a Cassandra node, then applies {@code edit} to nodes/local. */
    @SuppressWarnings("unchecked")
    private static void editNodesLocal(Consumer<Map<String, Object>> edit) throws Exception
    {
        Path nodes = DseFixtures.installNodesDirectory(DatabaseDescriptor.getMetadataDirectory().toPath(),
                                                       DseVersion.DSE_6_9_26, false);
        byte[] bytes = Files.readAllBytes(nodes.resolve("local"));
        Map<String, Object> local = msgpack().readValue(bytes, LinkedHashMap.class);
        edit.accept(local);
        try (OutputStream out = Files.newOutputStream(nodes.resolve("local")))
        {
            msgpack().writeValue(out, local);
        }
        assertThat(Dse6UpgradeNodesPersistence.localWorkloadsInNodesDirectory()).isNotNull();
    }

    private static ObjectMapper msgpack()
    {
        MessagePackFactory factory = new MessagePackFactory();
        factory.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
        return new ObjectMapper(factory); // checkstyle: permit this instantiation
    }
}
