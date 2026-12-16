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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An offline tool whose big format took its version before the cassandra.yaml was read refuses to write it when the
 * configured mode writes another one. In a JVM of its own, where a node without a configured mode runs in
 * {@code HCD_1}: the version is fixed once per JVM.
 */
public class ToolStorageCompatibilityModeEarlyBigTest
{
    @Test
    public void refusesAVersionFixedTooEarly()
    {
        StorageCompatibilityModeForks.run(EarlyBig.class, "HCD_1");
    }

    /** Runs only through {@link #refusesAVersionFixedTooEarly()}. */
    public static class EarlyBig
    {
        @Rule
        public TemporaryFolder temp = new TemporaryFolder();

        @Test
        public void refusesAVersionFixedTooEarly() throws Exception
        {
            String yaml = StorageCompatibilityModeWritersTester.yaml(temp, StorageCompatibilityMode.UPGRADING, "big")
                                                               .toUri().toString();
            try (WithProperties properties = new WithProperties().set(CASSANDRA_CONFIG, yaml))
            {
                // loaded before the configuration, in the mode of a node without one
                Class.forName(BigFormat.class.getName() + "$BigVersion");
                DatabaseDescriptor.toolInitialization();
                assertThat(BigFormat.getInstance().getLatestVersion().version).isEqualTo("nb");
                assertThatThrownBy(DseCompatibilityConfig::checkToolSSTableOutput)
                .isInstanceOf(ConfigurationException.class)
                .hasMessage("storage_compatibility_mode UPGRADING requires sstable version oa, but the format was " +
                            "already initialised with nb");
            }
        }
    }
}
