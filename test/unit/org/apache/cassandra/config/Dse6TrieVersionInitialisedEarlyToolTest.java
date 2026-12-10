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

import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.DataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_ALLOW_SYSTEM_PROPERTIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A tool reading a cassandra.yaml that says {@code storage_compatibility_mode: DSE_6_8}, whose trie format version was
 * frozen before the mode could set it, initialises but refuses to write a data file. In a class of its own: the check
 * depends on the class initialisation order of a fresh JVM.
 */
public class Dse6TrieVersionInitialisedEarlyToolTest
{
    @Test
    public void toolRefusesToWriteATrieVersionFrozenBeforeTheModeApplies() throws Exception
    {
        try (WithProperties properties = new WithProperties()
                                         .clear(TRIE_INDEX_FORMAT_VERSION)
                                         .set(CONFIG_ALLOW_SYSTEM_PROPERTIES, true)
                                         .with("cassandra.settings.storage_compatibility_mode", "DSE_6_8"))
        {
            // freezes the trie version of this JVM at the default, cc
            Class.forName("org.apache.cassandra.io.sstable.format.bti.BtiFormat$BtiVersion", true,
                          getClass().getClassLoader());

            DatabaseDescriptor.toolInitialization();
            assertThat(TRIE_INDEX_FORMAT_VERSION.getString()).isEqualTo("bb");
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version).isEqualTo("cc");

            TableMetadata metadata = TableMetadata.builder("ks", "tbl")
                                                  .addPartitionKeyColumn("k", Int32Type.instance)
                                                  .build();
            Descriptor descriptor = new Descriptor(new File(FileUtils.getTempDir(), "ks/tbl"), "ks", "tbl",
                                                   new SequenceBasedSSTableId(1),
                                                   DatabaseDescriptor.getSelectedSSTableFormat());
            assertThatThrownBy(() -> DataComponent.buildWriter(descriptor, metadata, SequentialWriterOption.DEFAULT,
                                                               new MetadataCollector(metadata.comparator),
                                                               OperationType.WRITE))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_6_8 requires trie index format version bb, but the format " +
                        "was already initialised with cc; start with " +
                        "-Dcassandra.trie_index_format_version=bb");
        }
    }
}
