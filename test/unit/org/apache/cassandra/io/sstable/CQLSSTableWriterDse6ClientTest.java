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

package org.apache.cassandra.io.sstable;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.schema.DefaultCompressionSelector;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code CQLSSTableWriter} run with {@code -Dcassandra.client.storage_compatibility_mode=DSE_6_8} writes bti
 * {@code bb}, whose local deletion times are signed 32-bit: an expiration past 2038 is refused, as on a node in the
 * mode (a TTL under 2038 is accepted), and a custom compression selector or the big format is refused when the writer
 * is built. In a class of its own: {@code clientInitialization} happens once per JVM.
 */
public class CQLSSTableWriterDse6ClientTest
{
    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    @Test
    public void testTtlPast2038() throws Exception
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_6_8");
             CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(tempFolder.newFolder().getAbsolutePath())
                                                       .forTable("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
                                                       .using("INSERT INTO ks.t (k, v) VALUES (?, ?) USING TTL ?")
                                                       .build())
        {
            assertThatThrownBy(() -> writer.addRow(1, 1, 450_000_000))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("exceeds maximum supported expiration date of 2038-01-19");
            // a day short of the cap is accepted
            int underTheCap = (int) (CellData.MAX_DELETION_TIME_2038_LEGACY_CAP - FBUtilities.nowInSeconds() - 86400);
            writer.addRow(2, 2, underTheCap);
        }
    }

    @Test
    public void testCustomCompressionSelector() throws Exception
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_6_8")
                                                             .set(SSTABLE_COMPRESSION_SELECTOR_CLASS,
                                                                  CustomSelector.class.getName()))
        {
            CQLSSTableWriter.Builder builder =
                CQLSSTableWriter.builder()
                                .inDirectory(tempFolder.newFolder().getAbsolutePath())
                                .forTable("CREATE TABLE ks.selector (k int PRIMARY KEY, v int)")
                                .using("INSERT INTO ks.selector (k, v) VALUES (?, ?)");
            assertThatThrownBy(builder::build)
            .isInstanceOf(ConfigurationException.class)
            .hasMessageStartingWith("storage_compatibility_mode DSE_6_8 requires the default compression selector, " +
                                    "but cassandra.sstable.compression.selector.class=" +
                                    CustomSelector.class.getName());
        }
    }

    @Test
    public void testBigFormatRefused() throws Exception
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_6_8"))
        {
            CQLSSTableWriter.Builder builder =
                CQLSSTableWriter.builder()
                                .inDirectory(tempFolder.newFolder().getAbsolutePath())
                                .forTable("CREATE TABLE ks.big (k int PRIMARY KEY, v int)")
                                .using("INSERT INTO ks.big (k, v) VALUES (?, ?)")
                                .withFormat(BigFormat.getInstance());
            assertThatThrownBy(builder::build)
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_6_8 requires the sstable format bti, found big: DSE 6 only " +
                        "reads its own trie format");
        }
    }

    public static class CustomSelector extends DefaultCompressionSelector
    {
    }
}
