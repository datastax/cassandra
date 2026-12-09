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

import java.io.IOException;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A stream of a whole sstable DSE 6 does not read, sent by a node outside the DSE 6 mode, is refused by a node in
 * {@code DSE_6_8} or {@code DSE_6_9}: it would be written as it came. This JVM is initialised without the mode, so that
 * it writes the trie and big versions above those DSE 6 reads.
 */
public class Dse6EntireSSTableStreamTest extends CQLTester
{
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void setUpClass()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.NONE;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BtiFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
    }

    /**
     * In each DSE 6 mode a stream of a whole trie sstable above {@code bb}, or big above {@code me}, is refused and
     * receives nothing; one at trie {@code bb} is received, and not counted as refused. In {@code UPGRADING} and
     * {@code NONE} each is received.
     */
    @Test
    public void inADse6ModeAnEntireSSTableStreamDse6DoesNotReadIsRefused() throws Throwable
    {
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        try
        {
            DatabaseDescriptor.setStreamEntireSSTables(true);
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();
            String what = "entire-sstable streams of sstables DSE 6 does not read";
            Version trie = BtiFormat.getInstance().getLatestVersion();
            Version big = BigFormat.getInstance().getLatestVersion();
            Version dse6 = BtiFormat.getInstance().getVersion(DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION);
            assertThat(trie.version).isGreaterThan(dse6.version);
            assertThat(big.version).isGreaterThan("me");
            for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.DSE_6_8,
                                                         StorageCompatibilityMode.DSE_6_9,
                                                         StorageCompatibilityMode.UPGRADING,
                                                         StorageCompatibilityMode.NONE))
            {
                for (Version version : List.of(trie, big, dse6))
                {
                    // each stream goes to a table of one flushed sstable
                    cfs.truncateBlocking();
                    for (int pk = 0; pk < 4; pk++)
                        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, 0, "v");
                    flush();
                    SSTableReader flushed = cfs.getLiveSSTables().iterator().next();
                    Descriptor descriptor = cfs.newSSTableDescriptor(new File(temporaryFolder.newFolder()), version);
                    DseStreamTestUtil.rewrite(cfs, flushed, descriptor, 4);
                    SSTableReader source = SSTableReader.open(cfs, descriptor, cfs.metadata);
                    long before = DseCompatRefusals.count(what);
                    DatabaseDescriptor.setStorageCompatibilityMode(mode);
                    try
                    {
                        if (!mode.isDse6() || version == dse6)
                        {
                            DseStreamTestUtil.streamToThisNode(cfs, source, true);
                            assertThat(cfs.getLiveSSTables()).as("%s %s", mode, version)
                                                             .hasSize(2)
                                                             .anyMatch(s -> s.descriptor.version.equals(version));
                            assertThat(DseCompatRefusals.count(what)).as("%s %s", mode, version).isEqualTo(before);
                        }
                        else
                        {
                            assertThatThrownBy(() -> DseStreamTestUtil.streamToThisNode(cfs, source, true))
                            .isInstanceOf(IOException.class)
                            .hasMessage("storage_compatibility_mode " + mode + " refuses " + what + ": DSE could " +
                                        "not read what it writes after a rollback; found: " +
                                        version.toFormatAndVersionString() + " from " +
                                        FBUtilities.getBroadcastAddressAndPort() + "; set stream_entire_sstables: " +
                                        "false on the nodes outside the mode");
                            assertThat(DseCompatRefusals.count(what)).as("%s %s", mode, version)
                                                                     .isEqualTo(before + 1);
                            assertThat(cfs.getLiveSSTables()).as("%s %s", mode, version).containsExactly(flushed);
                        }
                    }
                    finally
                    {
                        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
                        source.selfRef().release();
                        DseStreamTestUtil.deleteComponents(descriptor);
                    }
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
    }
}
