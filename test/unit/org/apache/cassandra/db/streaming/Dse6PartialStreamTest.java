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

package org.apache.cassandra.db.streaming;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A stream of a part of a big sstable, received by a node in {@code DSE_6_8} or {@code DSE_6_9} (which this JVM is
 * initialised in), is written in the format and version the mode writes, trie at {@code bb}, which DSE 6 reads,
 * rather than at the big version this software writes, which DSE 6 does not read and the mode's start refuses.
 */
public class Dse6PartialStreamTest extends CQLTester
{
    private static WithProperties allowDdl;

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void setUpClass()
    {
        // the schema is frozen in the mode
        allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BtiFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void clearAllowDdl()
    {
        allowDdl.close();
    }

    /**
     * In each DSE 6 mode a partial stream of a big sstable at the version this software writes is written at trie
     * {@code bb} with the same content, and the start check takes it; without the mode it is written as it came. The
     * source stands for any big version: the receiver writes the same whatever the sender's version.
     */
    @Test
    public void aPartialStreamOfABigSSTableIsWrittenAtTheTrieVersionOfTheMode() throws Throwable
    {
        Version bb = BtiFormat.getInstance().getVersion(DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION);
        assertThat(BtiFormat.getInstance().getLatestVersion()).isEqualTo(bb);
        Version big = BigFormat.getInstance().getLatestVersion();
        // DSE 6 does not read the big version this software writes
        assertThat(DseStartupChecks.isSSTableVersionRefused(BigFormat.NAME, big.version,
                                                             StorageCompatibilityMode.DSE_6_8)).isTrue();
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        DatabaseDescriptor.setStreamEntireSSTables(false);
        try
        {
            // the modes outside DSE come last: the start check of a DSE 6 iteration would refuse the big sstables
            // they receive
            for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.DSE_6_8,
                                                         StorageCompatibilityMode.DSE_6_9,
                                                         StorageCompatibilityMode.UPGRADING,
                                                         StorageCompatibilityMode.NONE))
            {
                createTable("CREATE TABLE %s (pk int, ck int, v text, s set<int>, PRIMARY KEY (pk, ck))");
                ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
                cfs.disableAutoCompaction();
                for (int pk = 0; pk < 4; pk++)
                    for (int ck = 0; ck < 2; ck++)
                        execute("INSERT INTO %s (pk, ck, v, s) VALUES (?, ?, ?, ?)", pk, ck, "v" + ck, Set.of(pk));
                flush();
                SSTableReader flushed = cfs.getLiveSSTables().iterator().next();
                assertThat(flushed.descriptor.version).isEqualTo(bb);
                Descriptor bigDescriptor = cfs.newSSTableDescriptor(new File(temporaryFolder.newFolder()), big);
                DseStreamTestUtil.rewrite(cfs, flushed, bigDescriptor, 4);
                SSTableReader source = SSTableReader.open(cfs, bigDescriptor, cfs.metadata);
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                try
                {
                    DseStreamTestUtil.streamToThisNode(cfs, source, false);
                    SSTableReader received = Iterables.getOnlyElement(cfs.getLiveSSTables()
                                                                         .stream()
                                                                         .filter(s -> !s.equals(flushed))
                                                                         .collect(Collectors.toList()));
                    assertThat(received.descriptor.version).as("%s", mode).isEqualTo(mode.isDse6() ? bb : big);
                    assertThat(DseStreamTestUtil.contentOf(received)).as("%s", mode)
                                                                     .isEqualTo(DseStreamTestUtil.contentOf(flushed));
                    if (mode.isDse6())
                        DseStartupChecks.checkDseArtefacts.execute(new StartupChecksOptions());
                }
                finally
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
                    source.selfRef().release();
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
    }
}
