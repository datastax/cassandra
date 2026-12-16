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

import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code CQLSSTableWriter} refuses a value of {@code -Dcassandra.client.storage_compatibility_mode} that is not a
 * storage compatibility mode when its class initialises: the refusal is the cause of the
 * {@link ExceptionInInitializerError}. In a class of its own: the class of the writer cannot be initialised again in
 * this JVM.
 */
public class CQLSSTableWriterBadModeClientTest
{
    @Test
    public void testRefusedMode()
    {
        try (WithProperties properties = new WithProperties().set(CLIENT_STORAGE_COMPATIBILITY_MODE, "dse6"))
        {
            assertThatThrownBy(CQLSSTableWriter::builder)
            .isInstanceOf(ExceptionInInitializerError.class)
            .hasCauseInstanceOf(ConfigurationException.class)
            .hasRootCauseMessage("cassandra.client.storage_compatibility_mode: dse6 is not accepted, expected one " +
                                 "of [CASSANDRA_4, HCD_1, DSE_6_8, DSE_6_9, DSE_5_1, UPGRADING, NONE]");
        }
    }
}
