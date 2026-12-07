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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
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
    private InternodeCompatibilityMode internodeMode;

    @Before
    public void saveModes()
    {
        storageMode = DatabaseDescriptor.getStorageCompatibilityMode();
        internodeMode = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void restoreModes()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageMode);
        DatabaseDescriptor.setInternodeCompatibilityMode(internodeMode);
    }

    @Test
    public void testEmptyPartitionsInDseData() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        // the data DSE 6.8 (the first three) and 6.9 sent at version 11 for a partition never written, one with a purged
        // partition deletion, and one with only a static row, read without the static column
        String[][] responses = { { "SELECT * FROM %s WHERE k = 1634", "000e0001040000066200000000010100" },
                                 { "SELECT * FROM %s WHERE k = 2432", "001a0001040000098000fffffadfb5522587d0f01513bbe701000100" },
                                 { "SELECT v FROM %s WHERE k = 2348", "001a0001040000092c00fffffadfb5522583e8f01513bbe700000100" },
                                 { "SELECT * FROM %s WHERE k = 2112", "000e0001040000084000000000010100" },
                                 { "SELECT * FROM %s WHERE k = 3233", "001a00010400000ca100fffffadfb5522587d0f01513bbd801000100" },
                                 { "SELECT v FROM %s WHERE k = 3098", "001a00010400000c1a00fffffadfb5522583e8f01513bbd800000100" } };
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String[] response : responses)
            {
                ReadCommand command = parseReadCommand(response[0]);
                String digest = hexDigest(dseDataResponse(response[1]), command);
                if (mode.isDse6())
                    assertThat(digest).as("%s %s", mode, response[0]).isEqualTo(EMPTY);
                else
                    assertThat(digest).as("%s %s", mode, response[0]).isNotEqualTo(EMPTY);
            }
        }
    }

    @Test
    public void testPartitionDeletion() throws Throwable
    {
        // deletions of a fixed time stay unpurged
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 2000000000");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, 0, 0)");
        // the digests DSE replicas sent for these partitions, from memtables and sstables
        Object[][] deletions = { { DSE_6_8, 1483, 1796494815L, "857e27eb47f01857fe07841166c4eec8" },
                                 { DSE_6_9, 1961, 1796494801L, "c9c1f56c4e9bdfc7ed4dc9419c1389ee" } };
        for (Object[] deletion : deletions)
            new Mutation(PartitionUpdate.fullPartitionDelete(currentTableMetadata(), ByteBufferUtil.bytes((int) deletion[1]), 2000, (long) deletion[2])).apply();

        for (boolean flushed : new boolean[]{ false, true })
        {
            if (flushed)
                flush();
            for (Object[] deletion : deletions)
            {
                for (ReadCommand command : new ReadCommand[]{ Util.cmd(getCurrentColumnFamilyStore(), deletion[1]).build(),
                                                              parseReadCommand("SELECT * FROM %s WHERE k = " + deletion[1]) })
                {
                    DatabaseDescriptor.setStorageCompatibilityMode((StorageCompatibilityMode) deletion[0]);
                    assertThat(hexDigest(response(command.copyAsDigestQuery()), command)).isEqualTo(deletion[3]);
                    assertThat(hexDigest(response(command), command)).isEqualTo(deletion[3]);

                    // the other modes digest the static column names of the empty static row read from the sstable
                    DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
                    if (flushed)
                        assertThat(hexDigest(response(command), command)).isNotEqualTo(deletion[3]);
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

    private static ReadResponse dseDataResponse(String response) throws Throwable
    {
        try (DataInputBuffer in = new DataInputBuffer(Hex.hexToBytes(response)))
        {
            return ReadResponse.serializer.deserialize(in, MessagingService.VERSION_3014);
        }
    }
}
