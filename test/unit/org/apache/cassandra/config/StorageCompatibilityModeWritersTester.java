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

package org.apache.cassandra.config;

import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.junit.AfterClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.MemtableParams;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CONFIG;
import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.FORCE_LOAD_LOCAL_KEYSPACES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Offline tools ({@code toolInitialization}, with the node's cassandra.yaml) and clients ({@code clientInitialization},
 * with {@code -Dcassandra.client.storage_compatibility_mode}) run with the storage mode {@code NONE}, but write what a
 * node in their configured mode writes. Each subclass names a mode and what that node writes. The writes are real:
 * {@code CQLSSTableWriter} writes an sstable, with an SAI index where the mode has SAI; in a tool-initialized JVM it
 * shares the format and SAI version selection of sstablescrub, sstableupgrade and sstablesplit. One mode per class: the
 * initialization and the sstable format versions are fixed once per JVM.
 */
public abstract class StorageCompatibilityModeWritersTester
{
    private static final Pattern SAI_VERSION = Pattern.compile("SAI\\+([a-z]{2})\\+");

    @ClassRule
    public static final TemporaryFolder TEMP = new TemporaryFolder();

    // the versions the modes write, not those the test runs may set
    private static final WithProperties PROPERTIES = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                                         .clear(SAI_CURRENT_VERSION);

    private static File written;

    @AfterClass
    public static void restoreProperties()
    {
        PROPERTIES.close();
    }

    /**
     * Initializes as an offline tool reading a cassandra.yaml with {@code mode}, or without the key if it is null, and
     * {@code format}, then writes with an SAI index if {@code withIndex}.
     */
    protected static void toolInitialization(@Nullable StorageCompatibilityMode mode, String format, boolean withIndex)
    throws Exception
    {
        PROPERTIES.set(CASSANDRA_CONFIG, yaml(TEMP, mode, format).toUri().toString());
        DatabaseDescriptor.toolInitialization();
        written = write(withIndex);
    }

    /** The test cassandra.yaml with {@code mode} (none if null) and {@code format}, in {@code folder}. */
    static Path yaml(TemporaryFolder folder, @Nullable StorageCompatibilityMode mode, String format) throws Exception
    {
        URL testYaml = StorageCompatibilityModeWritersTester.class.getClassLoader().getResource("cassandra.yaml");
        // SAI refuses the ordered partitioner of the test yaml
        String yaml = new String(Files.readAllBytes(Paths.get(testYaml.toURI())), StandardCharsets.UTF_8)
                      .replaceAll("(?m)^partitioner:.*$", "partitioner: org.apache.cassandra.dht.Murmur3Partitioner") +
                      (mode == null ? "" : "\nstorage_compatibility_mode: " + mode) +
                      "\nsstable:\n  selected_format: " + format + '\n';
        Path path = folder.newFile("cassandra.yaml").toPath();
        Files.write(path, yaml.getBytes(StandardCharsets.UTF_8));
        return path;
    }

    /**
     * Initializes as a client ({@code CQLSSTableWriter}) with the property naming {@code mode}, or without it if it is
     * null, then writes.
     */
    protected static void clientInitialization(@Nullable StorageCompatibilityMode mode) throws Exception
    {
        if (mode != null)
            PROPERTIES.set(CLIENT_STORAGE_COMPATIBILITY_MODE, mode.name());
        else
            PROPERTIES.clear(CLIENT_STORAGE_COMPATIBILITY_MODE);
        PROPERTIES.set(FORCE_LOAD_LOCAL_KEYSPACES, true);
        String dataDir = TEMP.newFolder("data").getAbsolutePath();
        DatabaseDescriptor.clientInitialization(true, () -> {
            Config config = new Config();
            config.data_file_directories = new String[]{ dataDir };
            config.default_compaction = new ParameterizedClass("LeveledCompactionStrategy");
            config.num_tokens = 1;
            return config;
        });
        // as CQLSSTableWriterSAIClientTest, which builds SAI indexes in a client too
        DatabaseDescriptor.setDataDirectories(new File[]{ new File(dataDir) });
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        written = write(true);
    }

    private static File write(boolean withIndex) throws IOException
    {
        Keyspace.setInitialized();
        File dir = new File(TEMP.newFolder("ks", "t").toPath());
        CQLSSTableWriter.Builder builder = CQLSSTableWriter.builder()
                                                           .inDirectory(dir)
                                                           .forTable("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
                                                           .using("INSERT INTO ks.t (k, v) VALUES (?, ?)");
        if (withIndex)
            builder.withIndexes("CREATE INDEX t_v ON ks.t(v) USING 'sai'").withBuildIndexes(true);
        try (CQLSSTableWriter writer = builder.build())
        {
            for (int i = 0; i < 10; i++)
                writer.addRow(i, i);
        }
        return dir;
    }

    /** The sstable format and version the node writes, e.g. {@code bti-cc}. */
    protected abstract String sstableVersion();

    /** The SAI on-disk version the node writes, null for a mode without SAI. */
    @Nullable
    protected abstract Version saiVersion();

    /** Whether the node limits expirations to 2038: it does in every mode but {@code NONE}. */
    protected boolean limitsExpirationsTo2038()
    {
        return true;
    }

    /** The CQL type of {@code system_schema.tables.memtable} in the node's mode. */
    protected abstract String schemaMemtableType();

    /** Whether {@code system.compaction_history} has the {@code compaction_properties} column in the node's mode. */
    protected abstract boolean compactionHistoryHasProperties();

    @Test
    public void writesTheVersionsOfTheMode()
    {
        assertThat(DatabaseDescriptor.getStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);
        Set<String> sstables = new TreeSet<>();
        for (File file : written.tryList(f -> f.name().endsWith("-Data.db")))
        {
            Descriptor descriptor = Descriptor.fromFile(file);
            sstables.add(descriptor.version.format.name() + '-' + descriptor.version.version);
        }
        assertThat(sstables).containsExactly(sstableVersion());
        Set<String> sai = new TreeSet<>();
        for (File file : written.tryList(f -> f.name().contains("SAI")))
        {
            Matcher matcher = SAI_VERSION.matcher(file.name());
            sai.add(matcher.find() ? matcher.group(1) : Version.AA.toString());
        }
        if (saiVersion() == null)
            assertThat(sai).isEmpty();
        else
            assertThat(sai).containsExactly(saiVersion().toString());
    }

    /** A TTL expiring after 2038, refused with the default policy where the node limits expirations to 2038. */
    @Test
    public void takesTheExpirationLimitOfTheMode() throws IOException
    {
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(TEMP.newFolder("ks", "ttl").getAbsolutePath())
                                                       .forTable("CREATE TABLE ks.ttl (k int PRIMARY KEY, v int)")
                                                       .using("INSERT INTO ks.ttl (k, v) VALUES (?, ?) USING TTL ?")
                                                       .build())
        {
            if (limitsExpirationsTo2038())
                assertThatThrownBy(() -> writer.addRow(1, 1, 450_000_000))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("exceeds maximum supported expiration date of 2038-01-19T03:14:06+00:00");
            else
                writer.addRow(1, 1, 450_000_000);
        }
    }

    /** Whatever it writes, a tool or client reads the big sstables a node in {@code NONE} writes. */
    @Test
    public void readsTheSSTablesOfNone()
    {
        Descriptor descriptor = Descriptor.fromFile(new File(written, "oa-1-big-Data.db"));
        assertThat(descriptor.version.version).isEqualTo("oa");
    }

    /** The tool or client defines the system tables as the node in its mode does. */
    @Test
    public void definesTheSystemTablesOfTheMode()
    {
        TableMetadata tables = SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.TABLES);
        String memtableType = schemaMemtableType();
        assertThat(tables.getColumn(ByteBufferUtil.bytes("memtable")).type.asCQL3Type().toString())
        .isEqualTo(memtableType);
        // the memtable value the schema mutations of a table carry (only the value API, not the mutation itself);
        // a client has no memtable settings to build one
        if (DatabaseDescriptor.isToolInitialized())
        {
            MemtableParams skiplist = MemtableParams.get("skiplist");
            if ("text".equals(memtableType))
                assertThat(skiplist.asSchemaValueText()).isEqualTo("skiplist");
            else
                assertThat(skiplist.asSchemaValueMap()).containsExactly(Map.entry("class", "SkipListMemtable"));
        }
        TableMetadata history = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.COMPACTION_HISTORY);
        assertThat(history.getColumn(ByteBufferUtil.bytes("compaction_properties")) != null)
        .isEqualTo(compactionHistoryHasProperties());
    }
}
