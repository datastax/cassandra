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
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Clients that write sstables without reading cassandra.yaml ({@code CQLSSTableWriter}, the bulk loader) and set
 * {@code -Dcassandra.client.storage_compatibility_mode=DSE_5_1} cannot select the sstable format themselves: they get
 * the big format and numeric generations forced, each with an INFO line, write the big version of the mode, {@code me},
 * and the internode mode stays {@code NONE}. In a class of its own: {@code clientInitialization} happens once per JVM.
 */
public class Dse51ModeClientTest
{
    @Test
    public void clientsGetTheBigFormatAndNumericGenerations()
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_5_1"))
        {
            Logger ddLogger = (Logger) LoggerFactory.getLogger(DatabaseDescriptor.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            ddLogger.addAppender(appender);
            try
            {
                DatabaseDescriptor.clientInitialization();
            }
            finally
            {
                ddLogger.detachAppender(appender);
            }
            assertThat(appender.list).noneMatch(e -> e.getLevel() == Level.WARN &&
                                                     e.getFormattedMessage().contains("storage_compatibility_mode"));
            // the mode is announced by a node only
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage()
                                                      .startsWith("Running in storage_compatibility_mode DSE_5_1"));
            String format = "storage_compatibility_mode DSE_5_1 selects sstable.selected_format big in place of " +
                            "bti: DSE 5.1 only reads the big format";
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.INFO &&
                                                    e.getFormattedMessage().equals(format));
            String generations = "storage_compatibility_mode DSE_5_1 forces uuid_sstable_identifiers_enabled off";
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.INFO &&
                                                    e.getFormattedMessage().startsWith(generations));

            assertThat(DatabaseDescriptor.getInternodeCompatibilityMode()).isEqualTo(InternodeCompatibilityMode.NONE);
            assertThat(DatabaseDescriptor.isDse6SSTableOutput()).isFalse();
            // the transaction logs and the statistics of DSE_5_1
            assertThat(DatabaseDescriptor.isDseSSTableOutput()).isTrue();
            assertThat(DatabaseDescriptor.isDse51SSTableOutput()).isTrue();
            assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
            // the defaults of a client configuration are bti and uuid generations
            assertThat(new Config().sstable.selected_format).isNotEqualTo(BigFormat.NAME);
            assertThat(new Config().uuid_sstable_identifiers_enabled).isTrue();
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().name()).isEqualTo(BigFormat.NAME);
            // a client in the mode writes the big version DSE 5.1 reads (CQLSSTableWriter, for sstableloader)
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version)
            .isEqualTo(InternodeCompatibilityMode.DSE_51_BIG_VERSION);
            // and its deletion times, 32-bit in me, capped in 2038 without the storage mode too
            assertThat(CellData.getVersionedMaxDeletiontionTime())
            .isEqualTo((long) CellData.MAX_DELETION_TIME_2038_LEGACY_CAP);
            assertThat(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled()).isFalse();

            // a client configuration that already selects big: nothing to select, nothing logged about the format
            Config big = new Config();
            big.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
            big.sstable.selected_format = BigFormat.NAME;
            ddLogger.addAppender(appender);
            appender.list.clear();
            try
            {
                DatabaseDescriptor.applyInternodeCompatibilityMode(big);
            }
            finally
            {
                ddLogger.detachAppender(appender);
            }
            assertThat(big.sstable.selected_format).isEqualTo(BigFormat.NAME);
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage()
                                                      .contains("selects sstable.selected_format"));

            // the compressor checks apply to a client too
            String custom = "org.example.CustomSelector";
            try (WithProperties selector = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, custom))
            {
                Config config = new Config();
                config.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
                assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(config))
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(Dse51ModeConfigTest.compressionSelectorRefusal(custom));
            }
            // a refused checksum type leaves the configuration of the client as it was, its format included
            try (WithProperties checksum = new WithProperties().set(SSTABLE_CHECKSUM_TYPE, "CRC32C"))
            {
                Config refused = new Config();
                refused.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
                String formatBefore = refused.sstable.selected_format;
                assertThatThrownBy(() -> DatabaseDescriptor.applyInternodeCompatibilityMode(refused))
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(Dse51ModeConfigTest.checksumTypeRefusal("CRC32C"));
                assertThat(refused.sstable.selected_format).isEqualTo(formatBefore).isNotEqualTo(BigFormat.NAME);
                assertThat(refused.uuid_sstable_identifiers_enabled).isTrue();
            }
        }
    }
}
