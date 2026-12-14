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

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD, 1, BytesType.instance));
    }

    @Test
    public void testSerialization() throws Exception
    {
        // a batch received at the version the batchlog stores at keeps its bytes, in every mode
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            int version = mode.storageMessagingVersion();
            List<Mutation> mutations = mutations();
            Batch batch2 = withMode(mode, () -> roundTrip(mutations, version));

            assertFalse(mode.name(), batch2.isLocal());
            assertEquals(mode.name(), mutations.size(), batch2.encodedMutations.size());
            Iterator<Mutation> it1 = mutations.iterator();
            Iterator<ByteBuffer> it2 = batch2.encodedMutations.iterator();
            while (it1.hasNext())
            {
                try (DataInputBuffer in = new DataInputBuffer(it2.next().array()))
                {
                    assertEquals(mode.name(), it1.next().toString(),
                                 Mutation.serializer.deserialize(in, version).toString());
                }
            }
        }
    }

    @Test
    public void testReceivedAtAnotherVersionIsDecoded() throws Exception
    {
        // at the current version in the modes that store at 12, at 12 in the others
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            int version = mode.storageMessagingVersion() == MessagingService.current_version
                          ? MessagingService.VERSION_40
                          : MessagingService.current_version;
            List<Mutation> mutations = mutations();
            Batch batch2 = withMode(mode, () -> roundTrip(mutations, version));

            assertTrue(mode.name(), batch2.isLocal());
            assertEquals(mode.name(), mutations.toString(), batch2.decodedMutations.toString());
        }
    }

    @Test
    public void testUnknownTableOrColumn() throws Exception
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();
        // the sender knows a table or a column this node does not: build the mutation on a copy of the metadata with
        // a new table id, or with an extra column, since the serializer writes the id and the columns of the update
        TableMetadata unknownTable = cfm.unbuild().id(TableId.generate()).build();
        TableMetadata unknownColumn = cfm.unbuild().addRegularColumn("extra", UTF8Type.instance).build();
        long now = FBUtilities.timestampMicros();
        byte[] withUnknownTable = batchBytes(new RowUpdateBuilder(unknownTable, now, bytes(1))
                                             .clustering("name").add("val", "val").build());
        byte[] withUnknownColumn = batchBytes(new RowUpdateBuilder(unknownColumn, now, bytes(1))
                                              .clustering("name").add("extra", "extra").build());

        // decoded on receipt, in a mode that stores at 12: the batch fails to deserialize
        withMode(StorageCompatibilityMode.HCD_1, () -> {
            assertThrows(UnknownTableException.class,
                         () -> deserialize(withUnknownTable, MessagingService.current_version));
            RuntimeException e = assertThrows(RuntimeException.class,
                                              () -> deserialize(withUnknownColumn, MessagingService.current_version));
            assertTrue(e.getMessage(), e.getMessage().startsWith("Unknown column extra"));
            return null;
        });

        // kept as received, at the storage version of the mode: not decoded, so no failure (the bytes are the same
        // at both versions, see testMutationBytesDoNotDependOnTheVersion)
        for (byte[] bytes : new byte[][]{ withUnknownTable, withUnknownColumn })
        {
            assertFalse(withMode(StorageCompatibilityMode.HCD_1,
                                 () -> deserialize(bytes, MessagingService.VERSION_40)).isLocal());
            assertFalse(withMode(StorageCompatibilityMode.NONE,
                                 () -> deserialize(bytes, MessagingService.current_version)).isLocal());
        }
    }

    /**
     * The batchlog and this guard depend on each other: a batch received at the current version is stored at the
     * storage version, and decoding it is a cost only because {@link Mutation#serializer} writes the same bytes at 12.
     */
    @Test
    public void testMutationBytesDoNotDependOnTheVersion() throws IOException
    {
        TableMetadata table = TableMetadata.builder(KEYSPACE, "corpus")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addClusteringColumn("c", Int32Type.instance)
                                           .addStaticColumn("s", Int32Type.instance)
                                           .addRegularColumn("v", Int32Type.instance)
                                           .addRegularColumn("l", ListType.getInstance(Int32Type.instance, true))
                                           .addRegularColumn("m", MapType.getInstance(Int32Type.instance,
                                                                                      Int32Type.instance, true))
                                           .build();
        long now = FBUtilities.timestampMicros();
        long past2038 = 3_000_000_000L; // in seconds, above Integer.MAX_VALUE

        List<Mutation> corpus = new ArrayList<>();
        PartitionUpdate.SimpleBuilder rows = PartitionUpdate.simpleBuilder(table, 1).timestamp(now);
        rows.row(1).add("v", 1);
        rows.row(2).add("v", 2).add("l", List.of(1, 2)).add("m", Map.of(1, 2)); // collections, complex deletions
        corpus.add(rows.buildAsMutation());
        PartitionUpdate.SimpleBuilder staticRow = PartitionUpdate.simpleBuilder(table, 2).timestamp(now);
        staticRow.row().add("s", 3);
        corpus.add(staticRow.buildAsMutation());
        PartitionUpdate.SimpleBuilder deletions = PartitionUpdate.simpleBuilder(table, 3).timestamp(now);
        deletions.addRangeTombstone().start(1).end(5);
        deletions.row(6).delete();
        deletions.row(7).delete("v").delete("l");
        corpus.add(deletions.buildAsMutation());
        corpus.add(PartitionUpdate.simpleBuilder(table, 4).timestamp(now).delete().buildAsMutation());
        PartitionUpdate.SimpleBuilder ttl = PartitionUpdate.simpleBuilder(table, 5).timestamp(now).ttl(3600);
        ttl.row(1).add("v", 1).add("l", List.of(1));
        corpus.add(ttl.buildAsMutation());
        PartitionUpdate.SimpleBuilder late = PartitionUpdate.simpleBuilder(table, 6).timestamp(now).nowInSec(past2038);
        late.delete();
        late.addRangeTombstone().start(1).end(2);
        late.row(3).delete();
        late.row(4).delete("v").delete("m");
        late.ttl(3600).row(5).add("v", 5);
        corpus.add(late.buildAsMutation());

        for (Mutation mutation : corpus)
        {
            assertArrayEquals(mutation.toString(),
                              serialized(mutation, MessagingService.VERSION_40),
                              serialized(mutation, MessagingService.current_version));
        }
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
        TableMetadata cfm = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();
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
