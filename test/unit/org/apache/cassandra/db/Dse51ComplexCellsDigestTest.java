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

package org.apache.cassandra.db;

import java.nio.ByteBuffer;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

/**
 * In {@code storage_compatibility_mode: DSE_5_1}, which this JVM is initialised in, memtable reads keep the cells of a
 * fetched but not queried complex column that are older than the row's primary key liveness, with their values
 * skipped, as the slice reads of sstables do and as DSE 5.1's filter rule does: a read gets the same digest from a
 * memtable and from the big {@code me} sstable its flush writes. {@code NONE} and {@code UPGRADING} still drop those
 * cells from memtables.
 */
public class Dse51ComplexCellsDigestTest extends CQLTester
{
    private static final String[] MEMTABLES = { "skiplist", "trie", "trie_stage1", "trie_stage2", "trie_stage3" };
    private static final StorageCompatibilityMode[] OTHER_MODES = { StorageCompatibilityMode.NONE,
                                                                     StorageCompatibilityMode.UPGRADING };

    private static WithProperties allowDdl;

    @BeforeClass
    public static void setUpClass()
    {
        // the schema is frozen in the mode
        allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BigFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void clearAllowDdl()
    {
        allowDdl.close();
    }

    @Test
    public void theMemtableKeepsTheOlderCellsOfANotQueriedComplexColumnAsTheSSTableDoes() throws Throwable
    {
        for (String memtable : MEMTABLES)
        {
            createTable("CREATE TABLE %s (k int, c int, v1 int, m map<int, int>, PRIMARY KEY (k, c)) " +
                        "WITH memtable = '" + memtable + '\'');
            // the map's cells are older than the row's primary key liveness
            execute("UPDATE %s USING TIMESTAMP 999 SET m = m + {1: 10} WHERE k = 1 AND c = 1");
            execute("INSERT INTO %s (k, c, v1) VALUES (1, 1, 2) USING TIMESTAMP 1000");
            ReadCommand slice = parseReadCommand("SELECT v1 FROM %s WHERE k = 1");
            ReadCommand byName = parseReadCommand("SELECT v1 FROM %s WHERE k = 1 AND c = 1");

            String[] otherInMemtable = new String[OTHER_MODES.length];
            String inMemtable;
            try
            {
                for (int i = 0; i < OTHER_MODES.length; i++)
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(OTHER_MODES[i]);
                    otherInMemtable[i] = getDigest(slice);
                    assertEquals(memtable, otherInMemtable[i], getDigest(byName));
                }
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
                inMemtable = getDigest(slice);
                assertEquals(memtable, inMemtable, getDigest(byName));
                for (String other : otherInMemtable)
                    assertNotEquals(memtable, other, inMemtable);

                flush();
                for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
                    assertEquals(memtable, "me", sstable.descriptor.version.version);
                // the sstable gives the digests the memtable gave
                assertEquals(memtable, inMemtable, getDigest(slice));
                assertEquals(memtable, inMemtable, getDigest(byName));

                // the other modes: the read by name drops the older cells as their memtable did, the slice read of
                // the sstable keeps them
                for (int i = 0; i < OTHER_MODES.length; i++)
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(OTHER_MODES[i]);
                    assertEquals(memtable, otherInMemtable[i], getDigest(byName));
                    assertEquals(memtable, inMemtable, getDigest(slice));
                }
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            }
        }
    }

    /**
     * A partition without a static value, in a table with static columns, digests as DSE 5.1.51 digests it, from a
     * memtable and from the sstable its flush writes: DSE 5.1.51 leaves the static columns out of the digest of an
     * empty static row (Cassandra 3.11's UnfilteredRowIterators.digest).
     */
    @Test
    public void anEmptyStaticRowDigestsAsDse51() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (k, s) VALUES (2, 2)");
        ReadCommand read = parseReadCommand("SELECT * FROM %s WHERE k = 1");

        assertEquals(getDigestAsDse51(read), getDigest(read));
        flush();
        assertEquals(getDigestAsDse51(read), getDigest(read));
    }

    private static String getDigest(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            ReadResponse response = command.createResponse(iterator, controller.getRepairedDataInfo());
            return ByteBufferUtil.bytesToHex(response.digest(command));
        }
    }

    /** The digest DSE 5.1.51 computes for the rows {@code command} reads: an empty static row is no static row. */
    private static String getDigestAsDse51(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            Digest digest = Digest.forReadResponse();
            UnfilteredPartitionIterators.digest(Transformation.apply(iterator, new EmptyStaticRow()), digest,
                                                command.digestVersion());
            return ByteBufferUtil.bytesToHex(ByteBuffer.wrap(digest.digest()));
        }
    }

    private static class EmptyStaticRow extends Transformation<UnfilteredRowIterator>
    {
        @Override
        protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
        {
            return Transformation.apply(partition, this);
        }

        @Override
        protected Row applyToStatic(Row row)
        {
            return row.isEmpty() ? Rows.EMPTY_STATIC_ROW : row;
        }
    }
}
