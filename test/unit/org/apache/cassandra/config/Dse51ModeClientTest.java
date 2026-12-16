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
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.DseCompat;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Clients that write sstables without reading cassandra.yaml ({@code CQLSSTableWriter}, the bulk loader) and set
 * {@code -Dcassandra.client.storage_compatibility_mode=DSE_5_1} cannot select the sstable format themselves: they get
 * the big format and numeric generations forced, each with an INFO line, and the bti format is refused. In a class
 * of its own: {@code clientInitialization} happens once per JVM.
 */
public class Dse51ModeClientTest
{
    @Test
    public void clientsGetTheBigFormatAndNumericGenerations()
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_5_1"))
        {
            Logger logger = (Logger) LoggerFactory.getLogger(DseCompatibilityConfig.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);
            try
            {
                DatabaseDescriptor.clientInitialization();
            }
            finally
            {
                logger.detachAppender(appender);
            }
            assertThat(appender.list).noneMatch(e -> e.getLevel() == Level.WARN);
            String format = "storage_compatibility_mode DSE_5_1 selects sstable.selected_format big: DSE 5.1 only " +
                            "reads the big format";
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.INFO &&
                                                    e.getFormattedMessage().equals(format));
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.INFO && e.getFormattedMessage().startsWith(
            "storage_compatibility_mode DSE_5_1 forces uuid_sstable_identifiers_enabled off"));

            assertThat(DseCompat.isDse51()).isFalse();
            // the transaction logs and histograms of DSE_5_1
            assertThat(DseCompat.writesForDse()).isTrue();
            assertThat(DseCompat.writesForDse51()).isTrue();
            assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().name()).isEqualTo(BigFormat.NAME);
            assertThat(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled()).isFalse();
            // a client writes big me (CQLSSTableWriter, for sstableloader), its deletion times capped in 2038
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version)
            .isEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
            assertThat(CellData.getVersionedMaxDeletiontionTime())
            .isEqualTo((long) CellData.MAX_DELETION_TIME_2038_LEGACY_CAP);
            DseCompatibilityConfig.checkToolSSTableOutput();
            // the format of CQLSSTableWriter.Builder.withFormat
            DseCompatibilityConfig.checkToolSSTableFormat(BigFormat.getInstance());
            assertThatThrownBy(() -> DseCompatibilityConfig.checkToolSSTableFormat(BtiFormat.getInstance()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_5_1 requires the sstable format big, found bti: DSE 5.1 only " +
                        "reads the big format");
        }
    }
}
