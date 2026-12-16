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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A client ({@code CQLSSTableWriter}) run with {@code -Dcassandra.client.storage_compatibility_mode=CASSANDRA_4}
 * writes what the node writes: it selects big, as the node refuses bti in that mode.
 */
public class ClientStorageCompatibilityModeCassandra4Test extends StorageCompatibilityModeWritersTester
{
    @BeforeClass
    public static void initialize() throws Exception
    {
        clientInitialization(StorageCompatibilityMode.CASSANDRA_4);
    }

    @Test
    public void refusesTheBtiFormat()
    {
        assertThatThrownBy(() -> CQLSSTableWriter.builder()
                                                 .inDirectory(TEMP.newFolder("ks", "bti").getAbsolutePath())
                                                 .forTable("CREATE TABLE ks.bti (k int PRIMARY KEY, v int)")
                                                 .using("INSERT INTO ks.bti (k, v) VALUES (?, ?)")
                                                 .withFormat(BtiFormat.getInstance())
                                                 .build())
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("Selected sstable format 'bti' is not available when in storage compatibility mode " +
                    "'CASSANDRA_4'.");
    }

    @Override
    protected String sstableVersion()
    {
        return "big-nb";
    }

    @Override
    protected Version saiVersion()
    {
        return Version.EC;
    }

    @Override
    protected String schemaMemtableType()
    {
        return "frozen<map<text, text>>";
    }

    @Override
    protected boolean compactionHistoryHasProperties()
    {
        return false;
    }
}
