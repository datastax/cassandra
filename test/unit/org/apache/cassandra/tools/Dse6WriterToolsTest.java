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

package org.apache.cassandra.tools;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.DefaultCompressionSelector;
import org.apache.cassandra.tools.ToolRunner.ToolResult;

import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_ALLOW_SYSTEM_PROPERTIES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_UTIL_ALLOW_TOOL_REINIT_FOR_TEST;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The offline tools that rewrite sstables (sstableupgrade, sstablescrub, sstablesplit) run with a cassandra.yaml that
 * says {@code storage_compatibility_mode: DSE_6_8} refuse a compression selector or another trie version in their JVM
 * options before they snapshot or rewrite anything, and exit 1, while the initialization of a tool, which the tools
 * that only read sstables share, succeeds with them. In a class of its own: {@code toolInitialization} and the trie
 * version of {@code BtiFormat} happen once per JVM.
 */
public class Dse6WriterToolsTest extends OfflineToolUtils
{
    private static final String SELECTOR_REFUSAL = "storage_compatibility_mode DSE_6_8 requires the default " +
                                                   "compression selector, but " +
                                                   "cassandra.sstable.compression.selector.class=" +
                                                   CustomSelector.class.getName();
    private static final String PROPERTY_REFUSAL = "storage_compatibility_mode DSE_6_8 requires trie index format " +
                                                   "version bb, but cassandra.trie_index_format_version=cc";
    private static final String INITIALISED_REFUSAL = "storage_compatibility_mode DSE_6_8 requires trie index format " +
                                                      "version bb, but the format was already initialised with cc";

    @Test
    public void writerToolsRefuseBeforeWriting()
    {
        try (WithProperties properties = new WithProperties()
                                         .set(TRIE_INDEX_FORMAT_VERSION, "cc")
                                         .set(SSTABLE_COMPRESSION_SELECTOR_CLASS, CustomSelector.class.getName())
                                         .set(TEST_UTIL_ALLOW_TOOL_REINIT_FOR_TEST, true)
                                         .set(CONFIG_ALLOW_SYSTEM_PROPERTIES, true)
                                         .with("cassandra.settings.storage_compatibility_mode", "DSE_6_8"))
        {
            // the options of the tool's JVM do not stop its initialization, which is what a read-only tool needs
            DatabaseDescriptor.toolInitialization();
            assertThat(DseCompat.writesForDse6()).isTrue();
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version).isEqualTo("cc");
            assertReadOnlyToolRuns();
            assertWriterToolsRefused(SELECTOR_REFUSAL);
            // sstablescrub --manifest-check writes nothing: not refused
            ToolResult manifestCheck = ToolRunner.invokeClass(StandaloneScrubber.class,
                                                              "-m", "system_schema", "tables");
            assertThat(manifestCheck.getStderr()).doesNotContain(SELECTOR_REFUSAL);
            assertThat(manifestCheck.getExitCode()).as(manifestCheck.getStdout() + manifestCheck.getStderr())
                                                   .isNotEqualTo(1);

            try (WithProperties selector = new WithProperties().clear(SSTABLE_COMPRESSION_SELECTOR_CLASS))
            {
                assertWriterToolsRefused(PROPERTY_REFUSAL);
                try (WithProperties trie = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION))
                {
                    assertWriterToolsRefused(INITIALISED_REFUSAL);
                }
            }
        }
    }

    private static void assertReadOnlyToolRuns()
    {
        ToolResult tool = ToolRunner.invokeClass(StandaloneSSTableUtil.class, "system_schema", "tables");
        assertThat(tool.getExitCode()).as(tool.getStdout() + tool.getStderr()).isZero();
    }

    private static void assertWriterToolsRefused(String refusal)
    {
        assertRefused(ToolRunner.invokeClass(StandaloneUpgrader.class, "system_schema", "tables"), refusal);
        ToolResult scrub = ToolRunner.invokeClass(StandaloneScrubber.class, "system_schema", "tables");
        assertRefused(scrub, refusal);
        assertThat(scrub.getStdout()).doesNotContain("snapshotted");
        assertRefused(ToolRunner.invokeClass(StandaloneSplitter.class, "no-such-sstable-Data.db"), refusal);
    }

    private static void assertRefused(ToolResult tool, String refusal)
    {
        assertThat(tool.getExitCode()).as(tool.getStdout() + tool.getStderr()).isEqualTo(1);
        assertThat(tool.getStderr()).contains(refusal);
    }

    public static class CustomSelector extends DefaultCompressionSelector
    {
    }
}
