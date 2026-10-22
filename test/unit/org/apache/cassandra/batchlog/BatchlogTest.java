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
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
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
     * {@link Mutation#serializer} writes the same bytes at 12 and at the current version, whatever the mutation holds.
     * The batchlog relies on it: in the storage compatibility modes HCD_1 and CASSANDRA_4 it stores a batch received at
     * the current version as it arrived, under the version 12 (see {@link BatchlogManager#store}), which is right only
     * because both versions serialize a mutation to the same bytes. In DSE_5_1 it does the same, and only a LIVE
     * complex deletion differs: at 12 it takes the form a 32-bit reader takes for LIVE, which both read as LIVE (see
     * {@code SerializationHeader.writeDeletionTime}). If this test fails, the two versions have diverged and such a
     * batch has to be decoded and encoded again before it is stored.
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
