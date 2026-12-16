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

import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * An offline tool reading a cassandra.yaml in {@code CASSANDRA_4} (format big) writes what the node writes.
 */
public class ToolStorageCompatibilityModeCassandra4Test extends StorageCompatibilityModeWritersTester
{
    @BeforeClass
    public static void initialize() throws Exception
    {
        toolInitialization(StorageCompatibilityMode.CASSANDRA_4, "big", true);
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
