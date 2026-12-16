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
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CONFIG;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An offline tool reading a cassandra.yaml in {@code CASSANDRA_4} with the format bti refuses it, as the node does. In
 * a class of its own: {@code toolInitialization} happens once per JVM.
 */
public class ToolStorageCompatibilityModeCassandra4BtiTest
{
    @Rule
    public TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void refusesBti() throws Exception
    {
        String yaml = StorageCompatibilityModeWritersTester.yaml(temp, StorageCompatibilityMode.CASSANDRA_4, "bti")
                                                           .toUri().toString();
        try (WithProperties properties = new WithProperties().set(CASSANDRA_CONFIG, yaml))
        {
            assertThatThrownBy(DatabaseDescriptor::toolInitialization)
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("Selected sstable format 'bti' is not available when in storage compatibility mode " +
                        "'CASSANDRA_4'.");
        }
    }
}
