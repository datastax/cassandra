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
import java.util.Arrays;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.ArrayCell;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Read digests of frozen UDT values with fewer fields than their type: in the DSE 6 modes padded with null fields as
 * DSE 6.8 and 6.9 digest them, with the type a local read gives the cell and the schema's type for another replica's
 * data; as stored in the other modes.
 */
public class Dse6FrozenUdtDigestTest extends CQLTester
{
    private static final long NOW = 1700000000;
    private static final ByteBuffer TWO_FIELDS = TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes(2));
    private static final ByteBuffer EMPTY = ByteBufferUtil.EMPTY_BYTE_BUFFER;

    private StorageCompatibilityMode storageModeBefore;

    @Before
    public void save()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
    }

    @Test
    public void testCellDigestsInDse6Modes()
    {
        ColumnMetadata v = udtColumn();
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_6_8, DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            // the digests DSE 6.8.66 and 6.9.26 compute for the same cells
            assertCellDigest("c46e22648e2e2968856f041e4057e961", BufferCell.live(v, 1000, twoFields()));
            assertCellDigest("f6ac2670b8886673822e180d602da080", BufferCell.expiring(v, 1000, 3600, NOW, twoFields()));
            assertCellDigest("167ae36d6e2a4a47d833c4847ed1fb95", BufferCell.tombstone(v, 1000, NOW));
            assertCellDigest("8948d508603defafbfe7edac2ced00e0", BufferCell.live(v, 1000, threeFields()));
            assertCellDigest("6f0f903a8905d5f579ca4e4b45e686dd", BufferCell.live(v, 1000, EMPTY));
            // values that don't split into fields of the type are digested as stored
            assertCellDigest("fb31aeadadd4536b7ac37547665a0a59", BufferCell.live(v, 1000, fourFields()));
            assertCellDigest("fcfd2612b4384f388369ca2bcf702703",
                             BufferCell.live(v, 1000, ByteBufferUtil.bytes(Integer.MAX_VALUE)));
            assertCellDigest("fcfd2612b4384f388369ca2bcf702703",
                             new ArrayCell(v, 1000, Cell.NO_TTL, Cell.NO_DELETION_TIME,
                                           ByteArrayUtil.bytes(Integer.MAX_VALUE), null));
        }
    }

    @Test
    public void testCellDigestsInOtherModes()
    {
        ColumnMetadata v = udtColumn();
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            if (mode.isDse6())
                continue;
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertCellDigest("4e8da791b4030fc06bceebc7715a3768", BufferCell.live(v, 1000, twoFields()));
            assertCellDigest("0f8b101ca35c75e4c0089d58b59c7d5b", BufferCell.expiring(v, 1000, 3600, NOW, twoFields()));
            assertCellDigest("167ae36d6e2a4a47d833c4847ed1fb95", BufferCell.tombstone(v, 1000, NOW));
            assertCellDigest("8948d508603defafbfe7edac2ced00e0", BufferCell.live(v, 1000, threeFields()));
            assertCellDigest("167ae36d6e2a4a47d833c4847ed1fb95", BufferCell.live(v, 1000, EMPTY));
        }
    }

    @Test
    public void testWrittenBeforeAlterType() throws Throwable
    {
        ByteBuffer padded = paddedDigest();
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + type + ">)");
        execute("INSERT INTO %s (k, v) VALUES (0, ?) USING TIMESTAMP 1", TWO_FIELDS);
        flush();
        ByteBuffer stored = replicaDigest();
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        reopenSSTables();
        assertThat(keepsDigestAsRead()).isFalse();
        // as done on DSE before the upgrade: the schema freeze of the mode refuses it
        try (WithProperties allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD c int");
        }
        reopenSSTables();

        // the sstable's header has the type without c
        assertThat(keepsDigestAsRead()).isTrue();
        assertThat(replicaDigest()).isEqualTo(stored);
        assertThat(ownDataDigest()).isEqualTo(stored);
        assertThat(otherReplicaDataDigest()).isEqualTo(padded);
        assertThat(dse6DialectDataDigest()).isEqualTo(padded);
        assertOtherModesDigestAsStored(stored);

        // rewritten with the type that has c
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_9);
        compact();
        reopenSSTables();
        assertThat(keepsDigestAsRead()).isFalse();
        assertThat(replicaDigest()).isEqualTo(padded);
        assertThat(ownDataDigest()).isEqualTo(padded);
        assertThat(otherReplicaDataDigest()).isEqualTo(padded);
        assertOtherModesDigestAsStored(stored);
    }

    @Test
    public void testWrittenAfterAlterType() throws Throwable
    {
        ByteBuffer padded = paddedDigest();
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + type + ">)");
        execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD c int");
        execute("INSERT INTO %s (k, v) VALUES (0, ?) USING TIMESTAMP 1", TWO_FIELDS);
        ByteBuffer stored = replicaDigest();

        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        assertThat(keepsDigestAsRead()).isFalse();
        assertThat(replicaDigest()).isEqualTo(padded);
        assertThat(ownDataDigest()).isEqualTo(padded);
        assertThat(otherReplicaDataDigest()).isEqualTo(padded);
        assertOtherModesDigestAsStored(stored);

        flush();
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_9);
        assertThat(replicaDigest()).isEqualTo(padded);
        assertThat(ownDataDigest()).isEqualTo(padded);
        assertThat(otherReplicaDataDigest()).isEqualTo(padded);
        assertThat(dse6DialectDataDigest()).isEqualTo(padded);
        assertOtherModesDigestAsStored(stored);
    }

    @Test
    public void testOwnDataDigestMatchesReplicaDigest() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int, c int, s frozen<" + type + "> static, v frozen<" + type + ">, " +
                    "PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, s) VALUES (0, ?)", TWO_FIELDS);
        for (int c = 0; c < 10; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, TWO_FIELDS);
        execute("DELETE FROM %s WHERE k = 3");
        execute("INSERT INTO %s (k, s) VALUES (4, ?)", TWO_FIELDS);
        flush();
        execute("DELETE FROM %s WHERE k = 0 AND c >= 1 AND c < 3");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 0, ?)", TWO_FIELDS);
        execute("DELETE FROM %s WHERE k = 1");
        execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD c int");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 20, ?)", TWO_FIELDS);
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        reopenSSTables();
        // the data responses below keep the digest of their data as read
        assertThat(keepsDigestAsRead()).isTrue();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (ReadCommand command : Arrays.asList(Util.cmd(cfs, 0).build(),
                                                 Util.cmd(cfs, 0).reverse().build(),
                                                 Util.cmd(cfs, 0).columns("v").build(),
                                                 Util.cmd(cfs, 1).build(),
                                                 Util.cmd(cfs, 2).build(),
                                                 Util.cmd(cfs, 3).build(),
                                                 Util.cmd(cfs, 4).columns("v").build()))
        {
            ByteBuffer replicaDigest = response(command.copyAsDigestQuery()).digest(command);
            assertThat(response(command).digest(command)).isEqualTo(replicaDigest);
        }
    }

    /**
     * The digest of the value with c as null, written as such with the type that has c.
     */
    private ByteBuffer paddedDigest() throws Throwable
    {
        String withC = createType("CREATE TYPE %s (a int, b int, c int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v frozen<" + withC + ">)");
        execute("INSERT INTO %s (k, v) VALUES (0, {a: 1, b: 2, c: null}) USING TIMESTAMP 1");
        return replicaDigest();
    }

    private void assertOtherModesDigestAsStored(ByteBuffer stored) throws IOException
    {
        StorageCompatibilityMode dse6Mode = DatabaseDescriptor.getStorageCompatibilityMode();
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            if (mode.isDse6())
                continue;
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(keepsDigestAsRead()).isFalse();
            assertThat(replicaDigest()).isEqualTo(stored);
            assertThat(ownDataDigest()).isEqualTo(stored);
            assertThat(otherReplicaDataDigest()).isEqualTo(stored);
        }
        DatabaseDescriptor.setStorageCompatibilityMode(dse6Mode);
    }

    private ByteBuffer replicaDigest()
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build().copyAsDigestQuery();
        return response(command).digest(command);
    }

    private ByteBuffer ownDataDigest()
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build();
        return response(command).digest(command);
    }

    /**
     * Whether the response of the coordinator's own data read keeps the digest of its data as read, which only an
     * sstable written with fewer fields than the type needs in the DSE 6 modes.
     */
    private boolean keepsDigestAsRead()
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build();
        return response(command).keepsDigestAsRead();
    }

    /**
     * The digest of the data of another replica, as a coordinator receives it.
     */
    private ByteBuffer otherReplicaDataDigest() throws IOException
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build();
        return received(command, MessagingService.current_version).digest(command);
    }

    /**
     * The digest of the data of another replica sent at version 11, the DSE 6 dialect, which holds the value as stored.
     */
    private ByteBuffer dse6DialectDataDigest() throws IOException
    {
        ReadCommand command = Util.cmd(getCurrentColumnFamilyStore(), 0).build();
        ReadResponse response = received(command, MessagingService.VERSION_3014);
        try (UnfilteredPartitionIterator partitions = response.makeIterator(command);
             UnfilteredRowIterator partition = partitions.next())
        {
            Row row = (Row) partition.next();
            ColumnMetadata v = command.metadata().getColumn(ByteBufferUtil.bytes("v"));
            assertThat(row.getCell(v).buffer()).isEqualTo(TWO_FIELDS);
        }
        return response.digest(command);
    }

    /**
     * The data response of another replica, built at {@code version} as ReadCommandVerbHandler does, as a coordinator
     * receives it.
     */
    private static ReadResponse received(ReadCommand command, int version) throws IOException
    {
        ReadResponse response;
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            response = command.createResponse(iterator, controller.getRepairedDataInfo(), version);
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            ReadResponse.serializer.serialize(response, out, version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                return ReadResponse.serializer.deserialize(in, version);
            }
        }
    }

    /**
     * The response of the coordinator's own read.
     */
    private static ReadResponse response(ReadCommand command)
    {
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            return command.createLocalResponse(iterator, controller.getRepairedDataInfo());
        }
    }

    /**
     * Opens the table's sstables again from disk, as a restart does; {@code nodetool refresh} would, but the DSE 6
     * modes refuse it.
     */
    private void reopenSSTables()
    {
        LifecycleTransaction.waitForDeletions();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.clearUnsafe();
        Directories.SSTableLister lister = cfs.getDirectories().sstableLister(Directories.OnTxnErr.IGNORE);
        cfs.getTracker()
           .addInitialSSTables(SSTableReader.openAll(cfs, lister.skipTemporary(true).list().entrySet(), cfs.metadata));
    }

    private static ColumnMetadata udtColumn()
    {
        UserType udt = new UserType("ks",
                                    ByteBufferUtil.bytes("udt"),
                                    Arrays.asList(FieldIdentifier.forUnquoted("a"),
                                                  FieldIdentifier.forUnquoted("b"),
                                                  FieldIdentifier.forUnquoted("c")),
                                    Arrays.<AbstractType<?>>asList(Int32Type.instance,
                                                                   UTF8Type.instance,
                                                                   Int32Type.instance),
                                    false);
        TableMetadata table = TableMetadata.builder("ks", "t")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addRegularColumn("v", udt)
                                           .build();
        return table.getColumn(ByteBufferUtil.bytes("v"));
    }

    private static ByteBuffer twoFields()
    {
        return TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes("x"));
    }

    private static ByteBuffer threeFields()
    {
        return TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes("x"), ByteBufferUtil.bytes(2));
    }

    private static ByteBuffer fourFields()
    {
        return TupleType.buildValue(ByteBufferUtil.bytes(1), ByteBufferUtil.bytes("x"),
                                    ByteBufferUtil.bytes(2), ByteBufferUtil.bytes(3));
    }

    private static void assertCellDigest(String expected, Cell<?> cell)
    {
        Digest digest = Digest.forReadResponse();
        BTreeRow.singleCellRow(Clustering.EMPTY, cell).digest(digest);
        assertThat(Hex.bytesToHex(digest.digest())).isEqualTo(expected);
    }
}
