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

import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.DataComponent;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_ALLOW_SYSTEM_PROPERTIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Offline tools (sstablescrub, sstableupgrade, sstablesplit, ...) reading a cassandra.yaml that says
 * {@code storage_compatibility_mode: DSE_6_8} do not speak the internode protocol, so for them the DSE 6 mode is
 * {@code NONE}, but they inherit its on-disk half: what they write stays readable by DSE 6 (the compression selector
 * and the trie version are checked when they write a data file). In a class of its own:
 * {@code toolInitialization} and the trie version of {@code BtiFormat} happen once per JVM.
 */
public class DseCompatibilityConfigToolTest
{
    @Test
    public void toolsInheritTheOnDiskHalfOfDse6()
    {
        try (WithProperties properties = new WithProperties()
                                         .clear(TRIE_INDEX_FORMAT_VERSION)
                                         .clear(SAI_CURRENT_VERSION)
                                         .set(CONFIG_ALLOW_SYSTEM_PROPERTIES, true)
                                         .with("cassandra.settings.storage_compatibility_mode", "DSE_6_8",
                                               "cassandra.settings.uuid_sstable_identifiers_enabled", "true",
                                               // the daemon would refuse it; a tool does not check it
                                               "cassandra.settings.paxos_variant", "v2"))
        {
            Logger logger = (Logger) LoggerFactory.getLogger(DseCompatibilityConfig.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);
            try
            {
                DatabaseDescriptor.toolInitialization();
            }
            finally
            {
                logger.detachAppender(appender);
            }
            // the mode is not announced for a tool, but forcing the uuid setting that the tool read from the yaml is
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().startsWith("Running in"));
            String uuidForced = "storage_compatibility_mode DSE_6_8 forces uuid_sstable_identifiers_enabled off";
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.WARN &&
                                                    e.getFormattedMessage().startsWith(uuidForced));
            // setting the trie version is INFO; conf/logback-tools.xml prints WARN and above only, so tools do not show it
            String trieVersionSet = DseCompatibilityConfigTest.trieVersionSetMessage();
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.INFO &&
                                                    e.getFormattedMessage().equals(trieVersionSet));

            assertThat(DseCompat.enabled()).isFalse();
            // the gate of the on-disk half, which names and writes the transaction logs as DSE 6 completes them
            // (DseTransactionLogsTest covers what follows from it)
            assertThat(DseCompat.writesForDse6()).isTrue();
            // so a tool that rewrites compaction_history or peer_events writes DSE 6's key types, which DSE 6 opens
            assertThat(compactionHistoryKeyType()).isEqualTo(UUIDType.instance);
            assertThat(peerEventsHintsDroppedType()).isEqualTo(MapType.getInstance(UUIDType.instance,
                                                                                   Int32Type.instance, true));
            // so the sstables a tool writes carry DSE 6's cell count histogram (MetadataCollectorDse6Test covers the rest)
            assertThat(MetadataCollector.defaultStatsMetadata().estimatedCellPerPartitionCount.getBucketOffsets()).hasSize(114);
            assertThat(TRIE_INDEX_FORMAT_VERSION.getString()).isEqualTo(DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(BtiFormat.getInstance().getLatestVersion().version).isEqualTo(DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version)
            .isEqualTo(DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled()).isFalse();
            assertThat(DatabaseDescriptor.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v2);
            // a tool runs with the storage mode NONE, but writes the SAI version of its configured mode
            assertThat(DatabaseDescriptor.getStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);
            assertThat(Version.current("ks")).isEqualTo(Version.AA);
            Config toolConfig = DatabaseDescriptor.getRawConfig();
            try
            {
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_9;
                assertThat(Version.current("ks")).isEqualTo(Version.CA);
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
                assertThat(Version.current("ks")).isEqualTo(Version.EC);
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.HCD_1;
                assertThat(Version.current("ks")).isEqualTo(Version.EC);
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.CASSANDRA_4;
                assertThat(Version.current("ks")).isEqualTo(Version.EC);
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.UPGRADING;
                assertThat(Version.current("ks")).isEqualTo(Version.GA);
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.NONE;
                assertThat(Version.current("ks")).isEqualTo(Version.GA);
                for (StorageCompatibilityMode other : StorageCompatibilityMode.values())
                {
                    if (other.name().startsWith("DSE_"))
                        continue;
                    toolConfig.storage_compatibility_mode = other;
                    // a tool with another storage mode does not write for DSE 6
                    assertThat(DseCompat.writesForDse6()).isFalse();
                    assertThat(compactionHistoryKeyType()).as(other.name()).isEqualTo(TimeUUIDType.instance);
                    assertThat(peerEventsHintsDroppedType())
                    .as(other.name()).isEqualTo(MapType.getInstance(TimeUUIDType.instance, Int32Type.instance, true));
                }
            }
            finally
            {
                toolConfig.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
            }

            // the compressor checks are part of the on-disk half: a tool refuses what the daemon refuses
            for (Config.FlushCompression refused : new Config.FlushCompression[]{ Config.FlushCompression.adaptive, Config.FlushCompression.none })
            {
                Config config = new Config();
                config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
                config.flush_compression = refused;
                config.uuid_sstable_identifiers_enabled = true;
                String compressor = refused == Config.FlushCompression.adaptive ? "AdaptiveCompressor" : "NoopCompressor";
                assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(DseCompatibilityConfigTest.flushCompressionRefusal(refused, compressor));
                // refused before the uuid setting is forced
                assertThat(config.uuid_sstable_identifiers_enabled).isTrue();
            }
            // the selector and the trie version come from the tool's own JVM options: refused where it writes a data
            // file, not at its initialization, which nodetool and the tools that only read sstables share
            TableMetadata metadata = TableMetadata.builder("ks", "tbl")
                                                  .addPartitionKeyColumn("k", Int32Type.instance)
                                                  .build();
            Descriptor descriptor = new Descriptor(new File(FileUtils.getTempDir(), "ks/tbl"), "ks", "tbl",
                                                   new SequenceBasedSSTableId(1),
                                                   DatabaseDescriptor.getSelectedSSTableFormat());
            try (WithProperties selector = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, "org.example.CustomSelector"))
            {
                Config dse6 = new Config();
                dse6.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
                DseCompatibilityConfig.apply(dse6);
                assertThatThrownBy(() -> DataComponent.buildWriter(descriptor, metadata, SequentialWriterOption.DEFAULT,
                                                                   new MetadataCollector(metadata.comparator),
                                                                   OperationType.WRITE))
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(DseCompatibilityConfigTest.compressionSelectorRefusal("org.example.CustomSelector"));
            }
            try (WithProperties trie = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "cc"))
            {
                Config dse6 = new Config();
                dse6.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
                DseCompatibilityConfig.apply(dse6);
                assertThatThrownBy(() -> DataComponent.buildWriter(descriptor, metadata, SequentialWriterOption.DEFAULT,
                                                                   new MetadataCollector(metadata.comparator),
                                                                   OperationType.WRITE))
                .isInstanceOf(ConfigurationException.class)
                .hasMessage("storage_compatibility_mode DSE_6_8 requires trie index format version bb, but " +
                            "cassandra.trie_index_format_version=cc: DSE 6 cannot read newer trie indexes");
            }
            // an unset option is not checked, only the version the format was initialised with, bb: the writer is built
            try (WithProperties cleared = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION))
            {
                assertThat(DseCompat.writesForDse6()).isTrue();
                File dir = new File(FileUtils.getTempDir(), "ks/tbl-" + System.nanoTime());
                dir.tryCreateDirectories();
                Descriptor written = new Descriptor(dir, "ks", "tbl", new SequenceBasedSSTableId(1),
                                                    DatabaseDescriptor.getSelectedSSTableFormat());
                try (SequentialWriter writer = DataComponent.buildWriter(written, metadata,
                                                                         SequentialWriterOption.DEFAULT,
                                                                         new MetadataCollector(metadata.comparator),
                                                                         OperationType.WRITE))
                {
                    assertThat(writer).isNotNull();
                }
                finally
                {
                    dir.deleteRecursive();
                }
            }
        }
    }

    private static AbstractType<?> compactionHistoryKeyType()
    {
        return SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.COMPACTION_HISTORY).partitionKeyType;
    }

    private static AbstractType<?> peerEventsHintsDroppedType()
    {
        return SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.LEGACY_PEER_EVENTS)
                                               .getColumn(ByteBufferUtil.bytes("hints_dropped")).type;
    }
}
