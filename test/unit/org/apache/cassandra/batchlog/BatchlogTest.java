/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.batchlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class BatchlogTest
{
    private static final String KEYSPACE = "BatchRequestTest";
    private static final String CF_STANDARD = "Standard";

    /** A table with every kind of column: partition key k, clustering c, static s, regular v, list l and map m. */
    private static TableMetadata CORPUS_TABLE;

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD, 1, BytesType.instance));
        CORPUS_TABLE = TableMetadata.builder(KEYSPACE, "corpus")
                                    .addPartitionKeyColumn("k", Int32Type.instance)
                                    .addClusteringColumn("c", Int32Type.instance)
                                    .addStaticColumn("s", Int32Type.instance)
                                    .addRegularColumn("v", Int32Type.instance)
                                    .addRegularColumn("l", ListType.getInstance(Int32Type.instance, true))
                                    .addRegularColumn("m", MapType.getInstance(Int32Type.instance,
                                                                               Int32Type.instance, true))
                                    .build();
    }

    /** A batch that arrives at the version the batchlog stores at is kept as received, in every mode. */
    @Test
    public void testSerialization() throws Exception
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            // given: a batch sent at the storage version of the mode
            int version = mode.storageMessagingVersion();
            List<Mutation> sent = mutations();

            // when: the node receives it in that mode
            Batch received = withMode(mode, () -> roundTrip(sent, version));

            // then: the mutations are still in their encoded form, and decode at that version to the ones sent
            assertFalse(mode.name(), received.isLocal());
            assertEquals(mode.name(), sent.size(), received.encodedMutations.size());
            Iterator<ByteBuffer> encoded = received.encodedMutations.iterator();
            for (Mutation mutation : sent)
            {
                try (DataInputBuffer in = new DataInputBuffer(encoded.next().array()))
                {
                    assertEquals(mode.name(), mutation.toString(),
                                 Mutation.serializer.deserialize(in, version).toString());
                }
            }
        }
    }

    /** A batch that arrives at a version other than the one the batchlog stores at is decoded, in every mode. */
    @Test
    public void testReceivedAtAnotherVersionIsDecoded() throws Exception
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            // given: a batch sent at a version that is not the storage version of the mode: the current version in the
            // modes that store at 12, and 12 in the modes that store at the current version
            int version = mode.storageMessagingVersion() == MessagingService.current_version
                          ? MessagingService.VERSION_40
                          : MessagingService.current_version;
            List<Mutation> sent = mutations();

            // when: the node receives it in that mode
            Batch received = withMode(mode, () -> roundTrip(sent, version));

            // then: the mutations are decoded, and equal to the ones sent
            assertTrue(mode.name(), received.isLocal());
            assertEquals(mode.name(), sent.toString(), received.decodedMutations.toString());
        }
    }

    /** Decoding a received batch fails when the node does not know its table; keeping its bytes does not. */
    @Test
    public void testUnknownTable() throws Exception
    {
        // given: a batch from a sender that knows a table this node does not. The serializer writes the table id, so
        // a copy of the metadata with a new id is enough.
        TableMetadata unknownTable = standardTable().unbuild().id(TableId.generate()).build();
        byte[] batch = batchBytes(new RowUpdateBuilder(unknownTable, FBUtilities.timestampMicros(), bytes(1))
                                  .clustering("name").add("val", "val").build());

        // when it arrives at the current version in a mode that stores at 12, it is decoded: then it fails
        withMode(StorageCompatibilityMode.HCD_1, () -> {
            assertThrows(UnknownTableException.class, () -> deserialize(batch, MessagingService.current_version));
            return null;
        });

        // when it arrives at the storage version of the mode, it is kept as received: then nothing fails
        assertKeptAsReceived(batch);
    }

    /** Decoding a received batch fails when the node does not know one of its columns; keeping its bytes does not. */
    @Test
    public void testUnknownColumn() throws Exception
    {
        // given: a batch from a sender that knows a column this node does not. The serializer writes the columns of
        // the update, so a copy of the metadata with one more column is enough.
        TableMetadata unknownColumn = standardTable().unbuild().addRegularColumn("extra", UTF8Type.instance).build();
        byte[] batch = batchBytes(new RowUpdateBuilder(unknownColumn, FBUtilities.timestampMicros(), bytes(1))
                                  .clustering("name").add("extra", "extra").build());

        // when it arrives at the current version in a mode that stores at 12, it is decoded: then it fails
        withMode(StorageCompatibilityMode.HCD_1, () -> {
            RuntimeException e = assertThrows(RuntimeException.class,
                                              () -> deserialize(batch, MessagingService.current_version));
            assertTrue(e.getMessage(), e.getMessage().startsWith("Unknown column extra"));
            return null;
        });

        // when it arrives at the storage version of the mode, it is kept as received: then nothing fails
        assertKeptAsReceived(batch);
    }

    /**
     * Asserts that the batch, received at the storage version of the mode, is kept in its encoded form. The same bytes
     * stand for a batch sent at 12 and at the current version, see {@link #testMutationBytesDoNotDependOnTheVersion}.
     */
    private static void assertKeptAsReceived(byte[] batch) throws Exception
    {
        assertFalse(withMode(StorageCompatibilityMode.HCD_1,
                             () -> deserialize(batch, MessagingService.VERSION_40)).isLocal());
        assertFalse(withMode(StorageCompatibilityMode.NONE,
                             () -> deserialize(batch, MessagingService.current_version)).isLocal());
    }

    /**
     * {@link Mutation#serializer} writes the same bytes at 12 and at the current version, whatever the mutation holds.
     * The batchlog relies on it: a batch received at the current version and stored at 12 is decoded and encoded again
     * only to make the stored version right, not because the bytes would differ. If this test fails, the two versions
     * have diverged and that assumption no longer holds.
     */
    @Test
    public void testMutationBytesDoNotDependOnTheVersion() throws IOException
    {
        // given: one mutation for each kind of content a mutation can hold
        long timestamp = FBUtilities.timestampMicros();
        List<Mutation> corpus = List.of(liveRows(timestamp),
                                        staticRow(timestamp),
                                        rangeRowAndColumnDeletions(timestamp),
                                        partitionDeletion(timestamp),
                                        expiringCells(timestamp),
                                        deletionsAfter2038(timestamp));

        for (Mutation mutation : corpus)
        {
            // when: it is serialized at 12 and at the current version
            byte[] at12 = serialized(mutation, MessagingService.VERSION_40);
            byte[] atCurrent = serialized(mutation, MessagingService.current_version);

            // then: the bytes are the same
            assertArrayEquals(mutation.toString(), at12, atCurrent);
        }
    }

    /** Partition 1: a row with a simple cell, and a row that also sets a list and a map. */
    private static Mutation liveRows(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 1).timestamp(timestamp);
        partition.row(1).add("v", 1);
        // setting a whole collection also writes a deletion of its previous content (a complex deletion)
        partition.row(2).add("v", 2).add("l", List.of(1, 2)).add("m", Map.of(1, 2));
        return partition.buildAsMutation();
    }

    /** Partition 2: only the static row. */
    private static Mutation staticRow(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 2).timestamp(timestamp);
        partition.row().add("s", 3);
        return partition.buildAsMutation();
    }

    /** Partition 3: a range tombstone over c in [1, 5], row 6 deleted, and in row 7 a cell and a list deleted. */
    private static Mutation rangeRowAndColumnDeletions(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 3).timestamp(timestamp);
        partition.addRangeTombstone().start(1).end(5);
        partition.row(6).delete();
        partition.row(7).delete("v").delete("l");
        return partition.buildAsMutation();
    }

    /** Partition 4: the whole partition deleted. */
    private static Mutation partitionDeletion(long timestamp)
    {
        return PartitionUpdate.simpleBuilder(CORPUS_TABLE, 4).timestamp(timestamp).delete().buildAsMutation();
    }

    /** Partition 5: a simple cell and a list written with a TTL of one hour. */
    private static Mutation expiringCells(long timestamp)
    {
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 5).timestamp(timestamp)
                                                                 .ttl(3600);
        partition.row(1).add("v", 1).add("l", List.of(1));
        return partition.buildAsMutation();
    }

    /**
     * Partition 6: every kind of deletion and an expiring cell, written as if the clock were after 2038. Their local
     * deletion times, in seconds, are then above {@link Integer#MAX_VALUE}: the one value that the readers at 12 and at
     * the current version do not understand the same way, so the one most likely to be written differently.
     */
    private static Mutation deletionsAfter2038(long timestamp)
    {
        long after2038InSeconds = 3_000_000_000L;
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 6).timestamp(timestamp)
                                                                 .nowInSec(after2038InSeconds);
        partition.delete();                              // partition deletion
        partition.addRangeTombstone().start(1).end(2);   // range tombstone
        partition.row(3).delete();                       // row deletion
        partition.row(4).delete("v").delete("m");        // cell deletion and complex (map) deletion
        partition.ttl(3600).row(5).add("v", 5);          // expiring cell
        return partition.buildAsMutation();
    }

    private static TableMetadata standardTable()
    {
        return Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();
    }

    private static byte[] serialized(Mutation mutation, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, version);
            return out.toByteArray();
        }
    }

    /** A batch of the mutation as a peer at the current messaging version sends it. */
    private static byte[] batchBytes(Mutation mutation) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Batch batch = Batch.createLocal(nextTimeUUID(), FBUtilities.timestampMicros(), List.of(mutation));
            Batch.serializer.serialize(batch, out, MessagingService.current_version);
            return out.toByteArray();
        }
    }

    private static Batch deserialize(byte[] bytes, int version) throws IOException
    {
        return Batch.serializer.deserialize(new DataInputBuffer(bytes), version);
    }

    private static List<Mutation> mutations()
    {
        TableMetadata cfm = standardTable();
        List<Mutation> mutations = new ArrayList<>(10);
        for (int i = 0; i < 10; i++)
        {
            mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), bytes(i))
                          .clustering("name" + i)
                          .add("val", "val" + i)
                          .build());
        }
        return mutations;
    }

    /** Serializes a local batch of the mutations at {@code version} and deserializes it, as a receiver does. */
    private static Batch roundTrip(List<Mutation> mutations, int version) throws IOException
    {
        long now = FBUtilities.timestampMicros();
        TimeUUID uuid = nextTimeUUID();
        Batch batch1 = Batch.createLocal(uuid, now, mutations);
        assertEquals(uuid, batch1.id);
        assertEquals(now, batch1.creationTime);
        assertEquals(mutations, batch1.decodedMutations);

        DataOutputBuffer out = new DataOutputBuffer();
        Batch.serializer.serialize(batch1, out, version);
        assertEquals(out.getLength(), Batch.serializer.serializedSize(batch1, version));

        Batch batch2 = Batch.serializer.deserialize(new DataInputBuffer(out.getData()), version);
        assertEquals(batch1.id, batch2.id);
        assertEquals(batch1.creationTime, batch2.creationTime);
        return batch2;
    }

    /** Runs {@code body} in the storage compatibility {@code mode} and restores it; BatchlogManagerTest uses it too. */
    static <T> T withMode(StorageCompatibilityMode mode, Callable<T> body) throws Exception
    {
        StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        try
        {
            return body.call();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(original);
        }
    }

    @Test
    public void testDseDeserialization() throws IOException
    {
        SchemaLoader.prepareServer();

        String keyspace = "testDseDeserialization";

        TableMetadata.Builder table = SchemaLoader.standardCFMD(keyspace, "batchlog", 1, BytesType.instance);
        table.id(TableId.fromString("397cb220-bedc-11ee-a2a7-39f39072efe4"));

        SchemaLoader.createKeyspace(keyspace,
                                    KeyspaceParams.simple(1),
                                    table);

        TableMetadata cfm = Keyspace.open(keyspace).getColumnFamilyStore("batchlog").metadata();

        // prepare a batch locally
        long now = 1706556356256000L;
        long mutationTimestamp = now + 10;
        TimeUUID uuid = TimeUUID.fromString("398b0a00-bedc-11ee-a2a7-39f39072efe4");

        List<Mutation> mutations = new ArrayList<>(10);
        for (int i = 0; i < 10; i++)
        {
            mutations.add(new RowUpdateBuilder(cfm, mutationTimestamp, bytes(i))
                          .clustering("name" + i)
                          .add("val", "val" + i)
                          .build());
        }
        Batch batch1 = Batch.createLocal(uuid, now, mutations);
        assertEquals(uuid, batch1.id);
        assertEquals(now, batch1.creationTime);
        assertEquals(mutations, batch1.decodedMutations);

        // deserialize the same (hopefully) batch which was serialized in dse 6.8
        File f = new File("test/data/serialization/DSE_68/batch.bin");
        assert f.exists() : f.path();

        DataInputPlus dis = new FileInputStreamPlus(f);

        int version = MessagingService.VERSION_DSE_68;
        Batch batch2 = Batch.serializer.deserialize(dis, version);

        // expect batches to be equal, i.e. downgrading from 6.8 batch to CC batch works
        assertEquals(batch1.id, batch2.id);
        assertEquals(batch1.creationTime, batch2.creationTime);
        assertEquals(batch1.decodedMutations.size(), batch2.decodedMutations.size());

        assertEquals(batch1.decodedMutations.toString(), batch2.decodedMutations.toString());
    }
}
