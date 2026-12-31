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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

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
        // the corpus table is in the schema, so that a batch received with its mutations can be decoded
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD, 1, BytesType.instance),
                                    TableMetadata.builder(KEYSPACE, "corpus")
                                                 .addPartitionKeyColumn("k", Int32Type.instance)
                                                 .addClusteringColumn("c", Int32Type.instance)
                                                 .addStaticColumn("s", Int32Type.instance)
                                                 .addRegularColumn("v", Int32Type.instance)
                                                 .addRegularColumn("l", ListType.getInstance(Int32Type.instance, true))
                                                 .addRegularColumn("m", MapType.getInstance(Int32Type.instance,
                                                                                            Int32Type.instance, true)));
        CORPUS_TABLE = Schema.instance.getTableMetadata(KEYSPACE, "corpus");
    }

    @Test
    public void testSerialization() throws IOException
    {
        TableMetadata cfm = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_STANDARD).metadata();

        long now = FBUtilities.timestampMicros();
        int version = MessagingService.current_version;
        TimeUUID uuid = nextTimeUUID();

        List<Mutation> mutations = new ArrayList<>(10);
        for (int i = 0; i < 10; i++)
        {
            mutations.add(new RowUpdateBuilder(cfm, FBUtilities.timestampMicros(), bytes(i))
                          .clustering("name" + i)
                          .add("val", "val" + i)
                          .build());
        }

        Batch batch1 = Batch.createLocal(uuid, now, mutations);
        assertEquals(uuid, batch1.id);
        assertEquals(now, batch1.creationTime);
        assertEquals(mutations, batch1.decodedMutations);

        DataOutputBuffer out = new DataOutputBuffer();
        Batch.serializer.serialize(batch1, out, version);

        assertEquals(out.getLength(), Batch.serializer.serializedSize(batch1, version));

        DataInputPlus dis = new DataInputBuffer(out.getData());
        Batch batch2 = Batch.serializer.deserialize(dis, version);

        assertEquals(batch1.id, batch2.id);
        assertEquals(batch1.creationTime, batch2.creationTime);
        assertEquals(batch1.decodedMutations.size(), batch2.size());
        // the mutations stay encoded only when the current and the storage versions agree
        assertEquals(version == StorageCompatibilityMode.current().storageMessagingVersion(), !batch2.isLocal());

        Iterator<Mutation> it1 = batch1.decodedMutations.iterator();
        Iterator<Mutation> it2 = batch2.decodedMutations.iterator();
        Iterator<ByteBuffer> it3 = batch2.encodedMutations.iterator();
        while (it1.hasNext())
        {
            if (batch2.isLocal())
            {
                assertEquals(it1.next().toString(), it2.next().toString());
                continue;
            }
            try (DataInputBuffer in = new DataInputBuffer(it3.next().array()))
            {
                assertEquals(it1.next().toString(), Mutation.serializer.deserialize(in, version).toString());
            }
        }
    }

    /**
     * A batch received at the current version is stored with the bytes its mutation has at the storage version,
     * whatever the mutation holds. From VERSION_DS_21 on, the current version serializes a mutation to other bytes than
     * 12 (a format byte after the table id, and the trie encoding for a trie partition update), so in the storage
     * compatibility modes that store at 12 (HCD_1, CASSANDRA_4, the DSE modes) {@link Batch#serializer} decodes such a
     * batch and {@link BatchlogManager#store} encodes its mutations again at 12, rather than storing the bytes as they
     * arrived under the version 12. In DSE_5_1 a LIVE complex deletion then takes at 12 the form a 32-bit reader takes
     * for LIVE (see {@code SerializationHeader.writeDeletionTime}).
     */
    @Test
    public void testReceivedMutationsAreStoredAtTheStorageVersion() throws IOException
    {
        // given: one mutation for each kind of content a mutation can hold
        long timestamp = FBUtilities.timestampMicros();
        List<Mutation> corpus = List.of(liveRows(timestamp),
                                        staticRow(timestamp),
                                        rangeRowAndColumnDeletions(timestamp),
                                        partitionDeletion(timestamp),
                                        expiringCells(timestamp),
                                        deletionsAfter2038(timestamp));

        // (the last one still serializes what its partition deletion covers: the two bounds of the range tombstone and
        // the three rows, read as the serializer reads them, after shadowing)
        PartitionUpdate after2038 = corpus.get(corpus.size() - 1).getPartitionUpdates().iterator().next();
        int markers = 0;
        int rows = 0;
        try (UnfilteredRowIterator partition = after2038.unfilteredIterator())
        {
            while (partition.hasNext())
            {
                if (partition.next().isRangeTombstoneMarker())
                    markers++;
                else
                    rows++;
            }
        }
        assertEquals(2, markers);
        assertEquals(3, rows);

        int storage = StorageCompatibilityMode.current().storageMessagingVersion();
        for (Mutation mutation : corpus)
        {
            // when: a batch of it is received at the current version
            Batch received = received(mutation, MessagingService.current_version);

            // then: the batchlog stores the bytes of the mutation at the storage version
            assertArrayEquals(mutation.toString(), serialized(mutation, storage), stored(received, storage));
        }
    }

    /** A batch of {@code mutation} serialized at {@code version} and deserialized as this node receives it. */
    private static Batch received(Mutation mutation, int version) throws IOException
    {
        Batch batch = Batch.createLocal(nextTimeUUID(), FBUtilities.timestampMicros(), List.of(mutation));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Batch.serializer.serialize(batch, out, version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                return Batch.serializer.deserialize(in, version);
            }
        }
    }

    /** The bytes {@link BatchlogManager#store} stores at {@code storage} for the single mutation of {@code batch}. */
    private static byte[] stored(Batch batch, int storage) throws IOException
    {
        if (!batch.isLocal())
            return ByteBufferUtil.getArray(batch.encodedMutations.iterator().next());
        return serialized(batch.decodedMutations.iterator().next(), storage);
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
     * Partition 6: every kind of deletion and an expiring cell, written as if the clock were after 2038. The local
     * deletion times of the deletions, in seconds, are then above {@link Integer#MAX_VALUE} in every mode: the one
     * value that the readers at 12 and at the current version do not understand the same way, so the one most likely
     * to be written differently. The expiration of the expiring cell and of its row is above it only in the storage
     * compatibility mode NONE (test-latest): in the other modes, HCD_1 among them, the default of the unit tests, it
     * is capped below 2038 when the cell is built ({@link CellData#getVersionedMaxDeletiontionTime}). The partition
     * deletion and the range tombstone are older than what they cover, or they would shadow it when the update is
     * read for serialization, and the partition deletion alone would be serialized.
     */
    private static Mutation deletionsAfter2038(long timestamp)
    {
        long after2038InSeconds = 3_000_000_000L;
        PartitionUpdate.SimpleBuilder partition = PartitionUpdate.simpleBuilder(CORPUS_TABLE, 6)
                                                                 .nowInSec(after2038InSeconds);
        partition.timestamp(timestamp - 2).delete();                              // partition deletion
        partition.timestamp(timestamp - 1).addRangeTombstone().start(1).end(4);   // range tombstone over rows 3 and 4
        partition.timestamp(timestamp);
        partition.row(3).delete();                                                // row deletion
        partition.row(4).delete("v").delete("m");                                 // cell and complex (map) deletion
        partition.ttl(3600).row(5).add("v", 5);                                   // expiring cell
        return partition.buildAsMutation();
    }

    private static byte[] serialized(Mutation mutation, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, version);
            return out.toByteArray();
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
