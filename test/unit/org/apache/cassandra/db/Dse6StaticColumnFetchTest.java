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

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A read of some of the static columns, or of some elements of a static collection, sent at version 11 as DSE 6
 * coordinators send it, on a replica in the DSE 6 modes.
 */
public class Dse6StaticColumnFetchTest extends CQLTester
{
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
    public void testFlushedStaticRowReadForSomeStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s1 int static, s2 int static, v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, s1, s2, v) VALUES (0, 0, 1, 2, 3)");
        flush();
        ColumnMetadata s1 = currentTableMetadata().getColumn(ByteBufferUtil.bytes("s1"));

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_6_8, DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            ReadCommand command = parseReadCommand("SELECT s1 FROM %s WHERE k = 0 AND c >= 0");
            ReadCommand received = atVersion11(command);

            // the replica sends s1 only, in its data and its digest
            ReadResponse data = atVersion11(response(received, MessagingService.VERSION_3014));
            try (UnfilteredPartitionIterator partitions = data.makeIterator(command);
                 UnfilteredRowIterator partition = partitions.next())
            {
                Row staticRow = partition.staticRow();
                assertThat(staticRow.columns()).containsExactly(s1);
                assertThat(Int32Type.instance.compose(staticRow.getCell(s1).buffer())).isEqualTo(1);
            }
            ByteBuffer digest = digest(command);
            assertThat(digest(received)).isEqualTo(digest);
            assertThat(data.digest(command)).isEqualTo(digest);
            assertThat(received.columnFilter()).isEqualTo(command.columnFilter());
        }
    }

    /**
     * Elements of a static collection, read with the filter this node builds as a coordinator and with the one a DSE 6
     * coordinator sends, from a memtable and from an sstable: a replica's data and digest hold the selected element
     * only, as a DSE 6 replica's do, so its digest is that of a partition holding only that element. A replica in
     * UPGRADING reads the filter of a coordinator in a DSE 6 mode the same way.
     */
    @Test
    public void testStaticCollectionReadForSomeElements() throws Throwable
    {
        String table = "CREATE TABLE %s (k int, c int, s map<int, int> static, v int, PRIMARY KEY (k, c))";
        String both = createTable(table);
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, {1: 10, 2: 20}, 3) USING TIMESTAMP 1");
        String selectedOnly = createTable(table);
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 0, {1: 10}, 3) USING TIMESTAMP 1");
        ColumnMetadata s = currentTableMetadata().getColumn(ByteBufferUtil.bytes("s"));

        assertSelectedElementsRead(s, both, selectedOnly);
        flush(KEYSPACE, both, selectedOnly);
        assertSelectedElementsRead(s, both, selectedOnly);
    }

    private void assertSelectedElementsRead(ColumnMetadata s, String both, String selectedOnly) throws Throwable
    {
        for (String select : new String[]{ "SELECT s[1] FROM " + KEYSPACE + ".%s WHERE k = 0 AND c >= 0",
                                           "SELECT v, s[1] FROM " + KEYSPACE + ".%s WHERE k = 0 AND c = 0" })
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_6_8, DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                ReadCommand command = parseReadCommand(String.format(select, both));
                ReadCommand ofSelectedOnly = parseReadCommand(String.format(select, selectedOnly));
                // the filter DSE 6 sends queries v too: its digest is compared with that of the same filter
                ReadCommand[][] readsAndExpected = { { command, ofSelectedOnly },
                                                     { atVersion11(command), ofSelectedOnly },
                                                     { sentByDse6(command), sentByDse6(ofSelectedOnly) } };
                for (ReadCommand[] readAndExpected : readsAndExpected)
                {
                    ReadCommand read = readAndExpected[0];
                    ReadResponse data = atVersion11(response(read, MessagingService.VERSION_3014));
                    assertSelectedElementOnly(s, select, read, data);
                    assertThat(digest(read)).as(select).isEqualTo(digest(readAndExpected[1]));
                }

                DatabaseDescriptor.setStorageCompatibilityMode(UPGRADING);
                ReadCommand received = atVersion(command, MessagingService.current_version);
                assertSelectedElementOnly(s, select, received, response(received, MessagingService.current_version));
                ReadCommand receivedOfSelectedOnly = atVersion(ofSelectedOnly, MessagingService.current_version);
                assertThat(digest(received)).as(select).isEqualTo(digest(receivedOfSelectedOnly));
            }
        }
    }

    private static void assertSelectedElementOnly(ColumnMetadata s, String select, ReadCommand read, ReadResponse data)
    {
        try (UnfilteredPartitionIterator partitions = data.makeIterator(read);
             UnfilteredRowIterator partition = partitions.next())
        {
            ComplexColumnData elements = partition.staticRow().getComplexColumnData(s);
            assertThat(elements.cellsCount()).as(select).isEqualTo(1);
            assertThat(Int32Type.instance.compose(elements.getCellByIndex(0).path().get(0))).isEqualTo(1);
        }
    }

    /**
     * A selection of an element of a static collection that returns the static content of partitions without rows
     * reads as in the other modes: a partition whose only content is another element of that collection returns a
     * row without the element.
     */
    @Test
    public void testStaticCollectionHoldingAnotherElementOnly() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s map<int, int> static, v int, PRIMARY KEY (k, c))");
        execute("UPDATE %s SET s[2] = 20 WHERE k = 0");

        beforeAndAfterFlush(() -> {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_6_8, DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                assertRows(execute("SELECT s[1] FROM %s WHERE k = 0"), row((Object) null));
            }
        });
    }

    /**
     * At version 11 a DSE 6 coordinator sends a selection of an element of a collection as a filter that queries every
     * regular column, without the FETCH_ALL_REGULARS bit. As on a DSE 6 replica, the other elements of the collection
     * are still fetched: a row whose only cell is another element is returned, its value skipped.
     */
    @Test
    public void testSubSelectionSentByDse6Coordinators() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, m map<int, int>, v int, PRIMARY KEY (k, c))");
        execute("UPDATE %s SET m[1] = 10 WHERE k = 0 AND c = 0");
        ColumnMetadata m = currentTableMetadata().getColumn(ByteBufferUtil.bytes("m"));
        ColumnMetadata v = currentTableMetadata().getColumn(ByteBufferUtil.bytes("v"));

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_6_8, DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            beforeAndAfterFlush(() -> {
                SinglePartitionReadCommand command =
                    (SinglePartitionReadCommand) parseReadCommand("SELECT m[2] FROM %s WHERE k = 0 AND c = 0");
                // the filter as DSE 6 sends it at version 11: header 0x06 (HAS_QUERIED | HAS_SUB_SELECTIONS), every
                // regular column queried
                ColumnFilter sent = ColumnFilter.selectionBuilder()
                                                .add(v)
                                                .select(m, CellPath.create(Int32Type.instance.decompose(2)))
                                                .build();
                ReadCommand received = atVersion11(SinglePartitionReadCommand.create(command.metadata(),
                                                                                     command.nowInSec(),
                                                                                     sent,
                                                                                     command.rowFilter(),
                                                                                     command.limits(),
                                                                                     command.partitionKey(),
                                                                                     command.clusteringIndexFilter()));
                assertThat(received.columnFilter().fetchesAllColumns(false)).isTrue();
                try (ReadExecutionController controller = received.executionController();
                     UnfilteredPartitionIterator partitions = received.executeLocally(controller);
                     UnfilteredRowIterator partition = partitions.next())
                {
                    Row row = (Row) partition.next();
                    assertThat(row.columns()).containsExactly(m);
                    assertThat(row.getComplexColumnData(m).getCell(CellPath.create(Int32Type.instance.decompose(1)))
                                  .buffer().hasRemaining()).isFalse();
                    assertThat(partition.hasNext()).isFalse();
                }
            });
        }
    }

    private static ReadResponse response(ReadCommand command, int version)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return command.createResponse(iterator, controller.getRepairedDataInfo(), version);
        }
    }

    private static ByteBuffer digest(ReadCommand command)
    {
        ReadCommand digestCommand = command.copyAsDigestQuery();
        return response(digestCommand, MessagingService.current_version).digest(digestCommand);
    }

    /**
     * {@code command}, a selection of {@code s[1]} with a clustering restriction, with the column filter DSE 6.8 and
     * 6.9 coordinators send for it at version 11: header 0x06 ({@code HAS_QUERIED | HAS_SUB_SELECTIONS}), {@code s}
     * and every regular column queried.
     */
    private static ReadCommand sentByDse6(ReadCommand command) throws IOException
    {
        SinglePartitionReadCommand read = (SinglePartitionReadCommand) command;
        ByteBuffer bytes = ByteBufferUtil.hexToBytes("0601017301017601000173010400000001");
        ColumnFilter sent;
        try (DataInputBuffer in = new DataInputBuffer(bytes, false))
        {
            sent = ColumnFilter.serializer.deserialize(in, MessagingService.VERSION_3014, read.metadata());
        }
        return SinglePartitionReadCommand.create(read.metadata(), read.nowInSec(), sent, read.rowFilter(),
                                                 read.limits(), read.partitionKey(), read.clusteringIndexFilter());
    }

    private static ReadCommand atVersion11(ReadCommand command) throws IOException
    {
        return atVersion(command, MessagingService.VERSION_3014);
    }

    private static ReadCommand atVersion(ReadCommand command, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadCommand.serializer.serialize(command, out, version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                return ReadCommand.serializer.deserialize(in, version);
            }
        }
    }

    private static ReadResponse atVersion11(ReadResponse response) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadResponse.serializer.serialize(response, out, MessagingService.VERSION_3014);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                return ReadResponse.serializer.deserialize(in, MessagingService.VERSION_3014);
            }
        }
    }
}
