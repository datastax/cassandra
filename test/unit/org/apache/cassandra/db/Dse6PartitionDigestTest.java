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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Read digests of partitions without rows in the DSE 6 modes, against the data and digests DSE 6.8.66 and 6.9.26
 * replicas sent for the same partitions, and in the other modes.
 */
public class Dse6PartitionDigestTest extends CQLTester
{
    // the digest of nothing, which DSE sends for a partition without a deletion, static row or rows
    private static final String EMPTY = "d41d8cd98f00b204e9800998ecf8427e";

    private StorageCompatibilityMode storageMode;

    @Before
    public void saveModes()
    {
        storageMode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreModes()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageMode);
    }

    @Test
    public void testEmptyPartitionsInDseData() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        // the data DSE 6.8 (the first three) and 6.9 sent at version 11 for a partition never written, one with a
        // purged partition deletion, and one with only a static row, read without the static column; then the digest
        // this software computes of that data outside the DSE 6 modes
        String[][] responses = { { "SELECT * FROM %s WHERE k = 1634",
                                   "000e0001040000066200000000010100",
                                   "4682f5cb23697c447ba81c88d4954a63" },
                                 { "SELECT * FROM %s WHERE k = 2432",
                                   "001a0001040000098000fffffadfb5522587d0f01513bbe701000100",
                                   "81d653d711c8be1fe97819a161d6cd3a" },
                                 { "SELECT v FROM %s WHERE k = 2348",
                                   "001a0001040000092c00fffffadfb5522583e8f01513bbe700000100",
                                   "d35c0f056c8025998c4c98c15a20f01d" },
                                 { "SELECT * FROM %s WHERE k = 2112",
                                   "000e0001040000084000000000010100",
                                   "fa58b3d8436baa6a4cdd1d808078e0ad" },
                                 { "SELECT * FROM %s WHERE k = 3233",
                                   "001a00010400000ca100fffffadfb5522587d0f01513bbd801000100",
                                   "edb3b20b91f13f1fe90ad54cd624a601" },
                                 { "SELECT v FROM %s WHERE k = 3098",
                                   "001a00010400000c1a00fffffadfb5522583e8f01513bbd800000100",
                                   "334934cd32051ad618e0edad7b215965" } };
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String[] response : responses)
            {
                ReadCommand command = parseReadCommand(response[0]);
                String digest = hexDigest(dseDataResponse(response[1]), command);
                assertThat(digest).as("%s %s", mode, response[0]).isEqualTo(mode.isDse6() ? EMPTY : response[2]);
            }
        }
    }

    @Test
    public void testPartitionDeletion() throws Throwable
    {
        // deletions of a fixed time stay unpurged
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) " +
                    "WITH gc_grace_seconds = 2000000000");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 0, 0)");
        // the digests DSE replicas sent for these partitions, from memtables and sstables; then the digest this
        // software computes outside the DSE modes from an sstable, which has the static column names of the empty
        // static row read from it
        Object[][] deletions = { { DSE_6_8, 1483, 1796494815L, "857e27eb47f01857fe07841166c4eec8",
                                   "ccd8faf48246db462796c7d7065f6f00" },
                                 { DSE_6_9, 1961, 1796494801L, "c9c1f56c4e9bdfc7ed4dc9419c1389ee",
                                   "b0ba1a5c6a88ad921853352f6a7a7b3a" } };
        for (Object[] deletion : deletions)
        {
            ByteBuffer key = ByteBufferUtil.bytes((int) deletion[1]);
            new Mutation(PartitionUpdate.fullPartitionDelete(currentTableMetadata(), key, 2000, (long) deletion[2]))
            .apply();
        }

        for (boolean flushed : new boolean[]{ false, true })
        {
            if (flushed)
                flush();
            for (Object[] deletion : deletions)
            {
                ReadCommand[] commands = { Util.cmd(getCurrentColumnFamilyStore(), deletion[1]).build(),
                                           parseReadCommand("SELECT * FROM %s WHERE k = " + deletion[1]) };
                for (ReadCommand command : commands)
                {
                    DatabaseDescriptor.setStorageCompatibilityMode((StorageCompatibilityMode) deletion[0]);
                    assertThat(hexDigest(response(command.copyAsDigestQuery()), command)).isEqualTo(deletion[3]);
                    assertThat(hexDigest(response(command), command)).isEqualTo(deletion[3]);

                    for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
                    {
                        if (mode.isDse6())
                            continue;
                        DatabaseDescriptor.setStorageCompatibilityMode(mode);
                        String expected = (String) (flushed && !mode.isDse() ? deletion[4] : deletion[3]);
                        assertThat(hexDigest(response(command.copyAsDigestQuery()), command)).as("%s", mode)
                                                                                           .isEqualTo(expected);
                        assertThat(hexDigest(response(command), command)).as("%s", mode).isEqualTo(expected);
                    }
                }
            }
        }
    }

    private static String hexDigest(ReadResponse response, ReadCommand command)
    {
        return Hex.bytesToHex(ByteBufferUtil.getArray(response.digest(command)));
    }

    private static ReadResponse response(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return command.createResponse(iterator, controller.getRepairedDataInfo());
        }
    }

    /** The DSE response as a node in a DSE 6 mode, the only ones that read version 11, receives it. */
    private static ReadResponse dseDataResponse(String response) throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(response)))
        {
            return ReadResponse.serializer.deserialize(in, MessagingService.VERSION_3014);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }
}
