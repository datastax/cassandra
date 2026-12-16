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

package org.apache.cassandra.index.sai.cql;

import java.util.Set;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VERSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The SAI on-disk version selected by the DSE 6 storage compatibility modes: the one the DSE release writes.
 */
public class Dse6StorageModeVersionTest extends SAITester
{
    // the DSE 6 mode freezes the schema: the tests create theirs in it
    private static WithProperties allowDdl;

    private StorageCompatibilityMode storageModeBefore;

    @BeforeClass
    public static void allowDdl()
    {
        allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
    }

    @AfterClass
    public static void restoreDdlFreeze()
    {
        allowDdl.close();
    }

    @Before
    public void save()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void defaultSelectorFollowsTheStorageMode()
    {
        SAIUtil.resetCurrentVersion();
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            // the other modes before 5 write ec, which HCD 1.2 reads, unless cassandra.sai.latest.version is set
            Version expected = mode == StorageCompatibilityMode.DSE_6_8 ? Version.AA
                               : mode == StorageCompatibilityMode.DSE_6_9 ? Version.CA
                               : mode.isBefore(5) && !SAI_CURRENT_VERSION.isPresent() ? Version.EC
                               : Version.Selector.DEFAULT_VERSION;
            assertThat(Version.current(KEYSPACE)).as(mode.name()).isEqualTo(expected);
        }
    }

    @Test
    public void nonDefaultSelectorWins()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        SAIUtil.setCurrentVersion(Version.DB);
        assertThat(Version.current(KEYSPACE)).isEqualTo(Version.DB);
    }

    @Test
    public void configuredSelectorClassWins()
    {
        try (WithProperties selector = new WithProperties().set(SAI_VERSION_SELECTOR_CLASS, DbSelector.class.getName()))
        {
            // installed as at startup, when Version reads the property
            SAIUtil.setCurrentVersion(Version.Selector.fromProperty());
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                assertThat(Version.current(KEYSPACE)).as(mode.name()).isEqualTo(Version.DB);
            }
        }
        // the default selector again: the version of the mode, DSE_6_9
        SAIUtil.resetCurrentVersion();
        assertThat(Version.current(KEYSPACE)).isEqualTo(Version.CA);
    }

    public static class DbSelector implements Version.Selector
    {
        @Override
        public Version select(String keyspace)
        {
            return Version.DB;
        }
    }

    @Test
    public void flushWritesTheVersionOfTheDse68Mode()
    {
        assertFlushedIndexVersion(StorageCompatibilityMode.DSE_6_8, Version.AA);
    }

    @Test
    public void flushWritesTheVersionOfTheDse69Mode()
    {
        assertFlushedIndexVersion(StorageCompatibilityMode.DSE_6_9, Version.CA);
    }

    private void assertFlushedIndexVersion(StorageCompatibilityMode mode, Version expected)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        SAIUtil.resetCurrentVersion();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();

        assertThat(getSSTableIndexVersions(KEYSPACE, currentTable())).isEqualTo(Set.of(expected));
        assertRowCount(execute("SELECT * FROM %s WHERE v >= 0"), 2);
    }
}
