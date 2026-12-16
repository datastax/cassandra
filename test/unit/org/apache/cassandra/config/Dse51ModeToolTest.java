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
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_ALLOW_SYSTEM_PROPERTIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Offline tools reading a cassandra.yaml that says {@code storage_compatibility_mode: DSE_5_1} run with the storage
 * mode {@code NONE} and inherit the checks of its on-disk settings: the big format, {@code flush_compression} and
 * numeric generations at initialization; the compression selector and the checksum type where they write. In a class
 * of its own: {@code toolInitialization} happens once per JVM.
 */
public class Dse51ModeToolTest
{
    private static final String SETTINGS = "cassandra.settings.";

    @Test
    public void toolsInheritTheOnDiskChecksOfDse51()
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CONFIG_ALLOW_SYSTEM_PROPERTIES, true)
                                                             .with(SETTINGS + "storage_compatibility_mode", "DSE_5_1",
                                                                   SETTINGS + "uuid_sstable_identifiers_enabled",
                                                                   "true",
                                                                   SETTINGS + "sstable.selected_format", "big",
                                                                   // the daemon would refuse it; a tool does not
                                                                   SETTINGS + "paxos_variant", "v2"))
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
            String warning = "storage_compatibility_mode DSE_5_1 forces uuid_sstable_identifiers_enabled off: " +
                             "DSE 5.1 only parses numeric sstable generations";
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.WARN &&
                                                    e.getFormattedMessage().equals(warning));
            // the mode is announced by a node only
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().startsWith("Running in"));

            assertThat(DseCompat.isDse51()).isFalse();
            // the transaction logs and histograms of DSE_5_1
            assertThat(DseCompat.writesForDse()).isTrue();
            assertThat(DseCompat.writesForDse51()).isTrue();
            assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().name()).isEqualTo(BigFormat.NAME);
            assertThat(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled()).isFalse();
            assertThat(DatabaseDescriptor.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v2);
            // the version a tool writes, with the storage mode NONE, and its deletion times, capped in 2038
            assertThat(DatabaseDescriptor.getStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version)
            .isEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
            assertThat(CellData.getVersionedMaxDeletiontionTime())
            .isEqualTo((long) CellData.MAX_DELETION_TIME_2038_LEGACY_CAP);
            // the definitions of the system tables it rewrites, as DSE 5.1 reads them
            assertThat(SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.TABLES)
                                     .getColumn(ByteBufferUtil.bytes("memtable")).type.asCQL3Type().toString())
            .isEqualTo("frozen<map<text, text>>");
            assertThat(SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.COMPACTION_HISTORY)
                                     .getColumn(ByteBufferUtil.bytes("compaction_properties")))
            .isNull();

            // a tool refuses the format and the flush compressors the daemon refuses
            Config bti = new Config();
            bti.storage_compatibility_mode = DSE_5_1;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(bti))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(Dse51ModeConfigTest.bigFormatRefusal("bti"));
            Config adaptive = new Config();
            adaptive.storage_compatibility_mode = DSE_5_1;
            adaptive.sstable.selected_format = BigFormat.NAME;
            adaptive.flush_compression = Config.FlushCompression.adaptive;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(adaptive))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(Dse51ModeConfigTest.flushCompressionRefusal(Config.FlushCompression.adaptive,
                                                                     "AdaptiveCompressor"));
            // the checksum type and the compression selector come from the tool's own JVM options: refused where it
            // builds the writer of a data file, not at its initialization, which nodetool and the tools that only read
            // sstables share
            try (WithProperties checksum = new WithProperties().set(SSTABLE_CHECKSUM_TYPE, "CRC32C"))
            {
                Config config = new Config();
                config.storage_compatibility_mode = DSE_5_1;
                config.sstable.selected_format = BigFormat.NAME;
                DseCompatibilityConfig.apply(config);
                assertThatThrownBy(DseCompatibilityConfig::checkToolSSTableOutput)
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(Dse51ModeConfigTest.checksumTypeRefusal("CRC32C"));
            }
            DseCompatibilityConfig.checkToolSSTableOutput();
            String custom = "org.example.CustomSelector";
            try (WithProperties selector = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, custom))
            {
                assertThatThrownBy(DseCompatibilityConfig::checkToolSSTableOutput)
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(Dse51ModeConfigTest.compressionSelectorRefusal(custom));
            }
        }
    }
}
