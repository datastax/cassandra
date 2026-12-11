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
package org.apache.cassandra.db.partition;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Supplier;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.primitives.Bytes;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionInfo;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdateSerializer;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CounterId;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Round-trip tests for {@link TriePartitionUpdateSerializer}, the encoding used for partition updates
 * in the commit log and in internode messages from {@link MessagingService#VERSION_DS_21} on.
 */
public class TriePartitionUpdateSerializerTest extends CQLTester
{
    private static final int VERSION = MessagingService.VERSION_DS_21;

    /**
     * A partition carrying one of everything the encoding has to deal with: a partition-level
     * deletion, a static row with a complex column, regular rows with a complex column, and a
     * range tombstone.
     */
    private TriePartitionUpdate richUpdate()
    {
        TableMetadata metadata = currentTableMetadata();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, "key0");

        // Older than everything below, so nothing it covers is shadowed away.
        builder.timestamp(1000).nowInSec(1500).delete();

        builder.timestamp(2000).nowInSec(1500);
        builder.row().add("s", 7).add("ss", ImmutableSet.of("x", "y"));
        builder.row(1).add("v", 11).add("m", ImmutableMap.of("a", "1", "b", "2"));
        builder.row(3).add("v", 33);
        builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
        builder.addRangeTombstone().start(20).end(30).exclStart().inclEnd();

        return TriePartitionUpdate.asTrieUpdate(builder.build());
    }

    private void createRichTable()
    {
        createTable("CREATE TABLE %s (k text, c int, v int, m map<text, text>, " +
                    "s int static, ss set<text> static, PRIMARY KEY(k, c))");
    }

    private static byte[] serialize(TriePartitionUpdate update) throws IOException
    {
        return serialize(update, VERSION);
    }

    private static byte[] serialize(TriePartitionUpdate update, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TriePartitionUpdateSerializer.serialize(update, out, version);
            return out.toByteArray();
        }
    }

    private TriePartitionUpdate deserialize(byte[] bytes) throws IOException
    {
        return deserialize(bytes, VERSION);
    }

    private TriePartitionUpdate deserialize(byte[] bytes, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            return TriePartitionUpdateSerializer.deserialize(in, version, DeserializationHelper.Flag.LOCAL, currentTableMetadata());
        }
    }

    /** Consume an update the way a replay or a memtable apply would. */
    private static void walk(TriePartitionUpdate update)
    {
        update.partitionLevelDeletion();
        update.deletionInfo();
        update.staticRow();
        update.rowCount();
        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            iterator.forEachRemaining(u -> {});
        }
    }

    @Test
    public void testRoundTrip() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = richUpdate();
        assertFalse("the fixture must carry a partition-level deletion",
                    update.deletionInfo().getPartitionDeletion().isLive());
        assertTrue("the fixture must carry range tombstones", update.deletionInfo().hasRanges());
        assertFalse("the fixture must carry a static row", update.staticRow().isEmpty());

        TriePartitionUpdate read = deserialize(serialize(update));

        assertEquals(update.partitionKey(), read.partitionKey());
        assertEquals(update.deletionInfo(), read.deletionInfo());
        assertEquals(update.staticRow(), read.staticRow());
        assertEquals(update.rowCount(), read.rowCount());
        assertEquals(update.dataSize(), read.dataSize());
        assertEquals(update.operationCount(), read.operationCount());
        assertEquals(update.columns(), read.columns());
        assertEquals(update.stats(), read.stats());
        assertEquals(update, read);
    }

    @Test
    public void testRoundTripOfEmptyUpdate() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update =
            TriePartitionUpdate.asTrieUpdate(PartitionUpdate.emptyUpdate(currentTableMetadata(),
                                                                         currentTableMetadata().partitioner.decorateKey(ByteBufferUtil.bytes("key0"))));

        assertEquals(update, deserialize(serialize(update)));
    }

    /**
     * Every other test here compares the encoding with itself: sizes with bytes written, and what is read with what
     * was written. A change that alters the writer and the reader alike passes all of them, and still leaves commit
     * logs already written unreadable. These are the bytes {@link MessagingService#VERSION_DS_21} writes for each shape
     * an update can take, and they must not change. A counter is pinned as the update a client write makes, as the
     * context its leader replaces that with carries the leader's host id.
     */
    @Test
    public void testWireBytesArePinned() throws Throwable
    {
        createRichTable();

        assertWireBytes("rich update", viaBTree(richUpdate()),
                        "046b65793000030380fdfffffadfb5522583e8ffffffffffa9ff6bdc00020173027373020176016d00010001814f070183"
                        + "e800010100000000000c604007010000000183e8000100000c6040070183e800010100000000000c2040070100000001"
                        + "83e8000100000c2040070183e700030100000000000c07010000000183e7000300000cf6014007010000000100000000"
                        + "010b07010000000100000000010bf73840655647381e140905018c00008042070183e700030100000000000c07010000"
                        + "000183e7000300000cf6014007010000000100000000010b07010000000100000000010bf73640188007010000000000"
                        + "0008070001000000000008f7090083e800000021080040040083e804f53840090083e83205380041090083e831053800"
                        + "410962618040400501f5090083e80000000b0809010080040083e804f538403003018000008042090083e80438004109"
                        + "0083e8043800410879788040400501f5090083e8000000070809010080040083e804f52c4018807b010601f7");
        assertWireBytes("row deletion only", viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete())),
                        "046b65793000000119fffffadfb5522587cfffffffffffa9ff6bdc0000001e070100000200000108070001000002000108"
                        + "f638010000804045000601f6");
        assertWireBytes("expiring row", viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).ttl(60).row(1).add("v", 11))),
                        "046b6579300001003dfffffadfb5522587d0ffffffffffa9ff6c183c00010176001e09020000000000000b090040040100"
                        + "000005f538010000804440400601f5");
        assertWireBytes("row without primary key liveness",
                        viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).noPrimaryKeyLivenessInfo().add("v", 11))),
                        "046b65793000010031fffffadfb5522587d000000001017600180900000000000b0700400801f538010000804440400601"
                        + "f5");
        assertWireBytes("deletions only", viaBTree(build(builder -> {
                            builder.timestamp(1000).nowInSec(1500).delete();
                            builder.timestamp(2000).nowInSec(1500);
                            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
                        })),
                        "046b65793000000200fffffadfb5522583e8ffffffffffa9ff6bdc0000003f070183e800010100000000000c2040070100"
                        + "00000183e8000100000c20400f090580000080424040070100000000000008070001000000000008f7000601f6");
        // A point deletion is written with its point side, and refused when read (testPointDeletionIsRejected).
        assertEquals("point deletion inside a range tombstone",
                     "046b65793000000100fffffadfb5522587cfffffffffffa9ff6bdc00020173027373020176016d00010001360701000001"
                     + "00000008604007010000010100000101010002000e384007000100000100000820401c0b090605840000804043000601"
                     + "f6",
                     Hex.bytesToHex(serialize(pointDeletionInsideRange())));
        // The trie keys a column by its index among the table's columns, which the indexes after the header record for
        // the columns it lists, and not by its index among those: 1 and not 0 here, for the static column and the
        // regular one alike. A cell does not name its column.
        assertWireBytes("second static and second regular column only",
                        viaBTree(build(builder -> {
                            builder.timestamp(2000).nowInSec(1500);
                            builder.row().add("ss", ImmutableSet.of("x"));
                            builder.row(1).add("m", ImmutableMap.of("a", "1"));
                        })),
                        "046b65793000020071fffffadfb5522587cfffffffffffa9ff6bdc000102737301016d0101808607010000030000000807"
                        + "0001000003000008f60140070000000105070000000105f7380100008044070100000300000008070001000003000008"
                        + "f60140070000000105070000000105f72240188009000131043800614240400501f5014004000103f538010000804409"
                        + "0001033800784240400501f5014004000103f51440188033010601f7");
        assertWireBytes("cell tombstone", viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).delete("v"))),
                        "046b6579300001002dfffffadfb5522587d0ffffffffffa9ff6bdc000001017600170901000004004004000003f5380100"
                        + "00804440400601f5");
        assertWireBytes("map element deletion",
                        viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).appendAll("m", Collections.singletonMap("a", null)))),
                        "046b6579300001003afffffadfb5522587d0ffffffffffa9ff6bdc000001016d012009010000043800614240400501f501"
                        + "4004000003f538010000804440400601f5");

        // An update that counts no row and no tombstone is flagged empty if it is (01 after the key), and not if it
        // holds the deletion of a collection, which neither count includes as the trie update builder counts (00).
        assertWireBytes("empty update",
                        TriePartitionUpdate.asTrieUpdate(PartitionUpdate.emptyUpdate(currentTableMetadata(),
                                                                                     currentTableMetadata().partitioner.decorateKey(ByteBufferUtil.bytes("key0")))),
                        "046b657930010000000000000000020601");
        assertWireBytes("collection deletion only, built",
                        viaTrieBuilder(BTreePartitionUpdate.asBTreeUpdate(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).noPrimaryKeyLivenessInfo().delete("m")))),
                        "046b65793000000000fffffadfb5522587d0ffffffffffa9ff6bdc000001016d012d0701000003000000080700010000"
                        + "03000008f60140070000000105070000000105f738010000804045000601f6");

        // Through the entry point the mutation path uses: the table id, then the format byte of the trie encoding.
        TriePartitionUpdate update = richUpdate();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(update, out, VERSION);
            byte[] written = out.toByteArray();
            int idLength = update.metadata().id.serializedSize();
            try (DataOutputBuffer id = new DataOutputBuffer())
            {
                update.metadata().id.serialize(id);
                assertArrayEquals(id.toByteArray(), Arrays.copyOf(written, idLength));
            }
            assertEquals(1, written[idLength]);
            assertArrayEquals(serialize(update), Arrays.copyOfRange(written, idLength + 1, written.length));
        }

        createTable("CREATE TABLE %s (k text, c int, cnt counter, PRIMARY KEY(k, c))");
        assertWireBytes("counter update",
                        viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("cnt", CounterContext.instance().createUpdate(5L)))),
                        "046b65793000010051fffffadfb5522587d00000000103636e74003a090000000100000000000000000000c00000000000"
                        + "00000000000000000001000000000000000527004004000003f538010000804440400601f5");
    }

    /**
     * The trie encoding exists at the versions whose partition updates carry a format byte to say which encoding
     * follows, and only there.
     */
    @Test
    public void testVersionWithoutTheEncodingIsRejected() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = richUpdate();
        byte[] bytes = serialize(update);

        for (int version : new int[]{ MessagingService.VERSION_DS_20, MessagingService.VERSION_DSE_68 })
        {
            assertThrows(IllegalArgumentException.class, () -> serialize(update, version));
            assertThrows(IllegalArgumentException.class, () -> TriePartitionUpdateSerializer.serializedSize(update, version));
            assertThrows(IllegalArgumentException.class, () -> deserialize(bytes, version));
        }
    }

    /**
     * The update as converted from a BTree update. The row and tombstone counts and the data size an update carries
     * depend on how it was built, and a simple builder builds with the table's partition update factory, which the
     * storage compatibility mode chooses. Converting from the same BTree update gives the same update in every mode.
     */
    private static TriePartitionUpdate viaBTree(TriePartitionUpdate update)
    {
        return TriePartitionUpdate.asTrieUpdate(BTreePartitionUpdate.asBTreeUpdate(update));
    }

    /**
     * A row deleted inside a range tombstone, the row deletion being a point deletion (the form the stage 3 trie
     * partitions give one), so that the marker carries the range's deletion on both of its sides.
     */
    private TriePartitionUpdate pointDeletionInsideRange() throws TrieSpaceExhaustedException
    {
        TableMetadata metadata = currentTableMetadata();
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> rowDeletion = TrieBackedRow.newTrie();
        rowDeletion.mutator((Object existing, Object update) -> update,
                            (TrieTombstoneMarker existing, TrieTombstoneMarker update) -> update,
                            (Object existing, TrieTombstoneMarker update) -> existing,
                            (TrieTombstoneMarker deletion, Object update) -> update,
                            true,
                            features -> false)
                   .apply(DeletionAwareTrie.deletionBranch(ByteComparable.EMPTY,
                                                           TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                           RangeTrie.point(ByteComparable.EMPTY,
                                                                           TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                           true,
                                                                           TrieTombstoneMarker.point(DeletionTime.build(2000, 1500),
                                                                                                     TrieTombstoneMarker.Kind.ROW))));

        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata,
                                                                              metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")),
                                                                              metadata.regularAndStaticColumns(),
                                                                              1);
        builder.add(new RangeTombstone(Slice.make(Clustering.make(ByteBufferUtil.bytes(5)), Clustering.make(ByteBufferUtil.bytes(9))),
                                       DeletionTime.build(1999, 1500)));
        builder.add(TrieBackedRow.create(metadata, Clustering.make(ByteBufferUtil.bytes(6)), rowDeletion));
        return (TriePartitionUpdate) builder.build();
    }

    private void assertWireBytes(String shape, TriePartitionUpdate update, String expectedHex) throws IOException
    {
        byte[] bytes = serialize(update);
        assertEquals(shape, expectedHex, Hex.bytesToHex(bytes));
        assertEquals(shape, update, deserialize(bytes));
    }

    /**
     * The sizing path writes the trie a second time to measure it ({@code serializedTrieSize}).
     * If the two runs ever disagreed, the commit log would get a wrong length.
     */
    @Test
    public void testSerializedSizeMatchesBytesWritten() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = richUpdate();

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long size = TriePartitionUpdateSerializer.serializedSize(update, VERSION);
            TriePartitionUpdateSerializer.serialize(update, out, VERSION);
            assertEquals(size, out.getLength());
        }

        // And through the entry point the mutation path actually uses, which adds the table id and
        // the format byte.
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long size = PartitionUpdate.serializer.serializedSize(update, VERSION);
            PartitionUpdate.serializer.serialize(update, out, VERSION);
            assertEquals(size, out.getLength());
        }
    }

    /**
     * {@link org.apache.cassandra.db.Mutation#serializedSize} sizes a mutation and the result is used to reserve the
     * commit log region that {@code serialize} then writes into, so the two must agree to the byte for every shape an
     * update can take. Counts, liveness and deletion times are all encoded as deltas or vints, whose width depends on
     * the values, which is exactly where the two can drift apart.
     */
    @Test
    public void testSerializedSizeMatchesBytesWrittenForEveryShape() throws Throwable
    {
        createRichTable();
        TableMetadata metadata = currentTableMetadata();

        assertSizeAndRoundTrip("empty update",
                               TriePartitionUpdate.asTrieUpdate(PartitionUpdate.emptyUpdate(metadata, metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")))));

        assertSizeAndRoundTrip("one row", build(builder -> {
            builder.timestamp(2000).nowInSec(1500);
            builder.row(1).add("v", 11);
        }));

        assertSizeAndRoundTrip("ten rows", build(builder -> {
            builder.timestamp(2000).nowInSec(1500);
            for (int i = 0; i < 10; ++i)
                builder.row(i).add("v", i);
        }));

        assertSizeAndRoundTrip("row with a ttl", build(builder -> {
            builder.timestamp(2000).nowInSec(1500).ttl(60);
            builder.row(1).add("v", 11);
        }));

        assertSizeAndRoundTrip("range tombstone", build(builder -> {
            builder.timestamp(2000).nowInSec(1500);
            builder.row(1).add("v", 11);
            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
        }));

        assertSizeAndRoundTrip("complex columns", build(builder -> {
            builder.timestamp(2000).nowInSec(1500);
            builder.row().add("s", 7).add("ss", ImmutableSet.of("x", "y"));
            builder.row(1).add("m", ImmutableMap.of("a", "1", "b", "2"));
        }));

        assertSizeAndRoundTrip("range tombstone without rows", build(builder -> {
            builder.timestamp(2000).nowInSec(1500);
            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
        }));

        assertSizeAndRoundTrip("row deletion without rows", build(builder -> builder.timestamp(2000).nowInSec(1500).row(6).delete()));

        assertSizeAndRoundTrip("partition deletion", build(builder -> builder.timestamp(1000).nowInSec(1500).delete()));
    }

    /**
     * A received or replayed update is consumed in several ways besides being merged into a memtable: re-serialized
     * at the storage version for the commit log (VERSION_40 in the HCD_1 storage mode, whose size check every
     * received mutation goes through), forwarded, hinted or batched at the peer's version, converted to a BTree
     * update, and walked by indexes and views. Each has to work on every shape, and above all on the ones with
     * deletions and no live rows, which schema changes and deletes produce, and agree with the update it was read
     * from. Each step runs under a time limit, as some of these walks have failed by never returning.
     */
    @Test
    public void testDeserializedUpdateConsumers() throws Throwable
    {
        createRichTable();
        for (Map.Entry<String, Consumer<PartitionUpdate.SimpleBuilder>> shape : shapes().entrySet())
            assertConsumersOfDeserialized(shape.getKey(), shape.getValue());
    }

    /**
     * The shapes an update takes, as the content a simple builder of a table with the columns of
     * {@link #createRichTable} gives it.
     */
    private static Map<String, Consumer<PartitionUpdate.SimpleBuilder>> shapes()
    {
        Map<String, Consumer<PartitionUpdate.SimpleBuilder>> shapes = new LinkedHashMap<>();
        shapes.put("plain row", builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11));
        shapes.put("row deletion and insert", builder -> {
            builder.timestamp(1999).nowInSec(1500).row(1).delete();
            builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11);
        });
        shapes.put("row deletion only", builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete());
        shapes.put("partition deletion only", builder -> builder.timestamp(1999).nowInSec(1500).delete());
        shapes.put("range tombstone only", builder -> {
            builder.timestamp(1999).nowInSec(1500);
            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
        });
        shapes.put("map overwrite", builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("m", ImmutableMap.of("a", "1")));
        shapes.put("everything", builder -> {
            builder.timestamp(1000).nowInSec(1500).delete();
            builder.timestamp(2000).nowInSec(1500);
            builder.row().add("s", 7).add("ss", ImmutableSet.of("x", "y"));
            builder.row(1).add("v", 11).add("m", ImmutableMap.of("a", "1", "b", "2"));
            builder.row(2).delete();
            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
        });
        // What UPDATE ... SET m = null, SET m = {} and DELETE m make of a row: the collection's deletion, and nothing
        // else, not even row liveness.
        shapes.put("collection deletion only", builder -> builder.timestamp(2000).nowInSec(1500).row(1).noPrimaryKeyLivenessInfo().delete("m"));
        shapes.put("static collection deletion only", builder -> builder.timestamp(2000).nowInSec(1500).row().noPrimaryKeyLivenessInfo().delete("ss"));
        return shapes;
    }

    /**
     * Paxos does not commit a proposal that is empty, so a trie update has to say whether it is as the BTree update of
     * the same content does, however it was built: by the trie update builder, as a coordinator of a trie table builds
     * it, converted from a BTree update, or read from its serialized form, in memory or, as Paxos v2 reads a proposal
     * it keeps, from its bytes. A row whose only content is the deletion of a collection is counted neither as a row
     * nor as a tombstone, and is not empty.
     */
    @Test
    public void testIsEmptyAgreesWithBTreeUpdate() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v int, m map<text, text>, " +
                    "s int static, ss set<text> static, PRIMARY KEY(k, c)) WITH memtable = 'skiplist'");
        Map<String, Consumer<PartitionUpdate.SimpleBuilder>> shapes = shapes();
        shapes.put("nothing", builder -> {});
        Map<String, ByteBuffer> fromBytes = new LinkedHashMap<>();
        Map<String, Boolean> emptiness = new LinkedHashMap<>();
        for (Map.Entry<String, Consumer<PartitionUpdate.SimpleBuilder>> shape : shapes.entrySet())
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), "key0");
            shape.getValue().accept(builder);
            PartitionUpdate btree = builder.build();
            assertTrue(shape.getKey(), btree instanceof BTreePartitionUpdate);

            TriePartitionUpdate built = viaTrieBuilder(btree);
            assertEquals(shape.getKey() + ", built", btree.isEmpty(), built.isEmpty());
            assertEquals(shape.getKey() + ", converted", btree.isEmpty(), TriePartitionUpdate.asTrieUpdate(btree).isEmpty());
            assertEquals(shape.getKey() + ", read", btree.isEmpty(), deserialize(serialize(built)).isEmpty());
            assertEquals(shape.getKey() + ", read from bytes",
                         btree.isEmpty(),
                         PartitionUpdate.PartitionUpdateSerializer.isEmpty(PartitionUpdate.toBytes(built, VERSION), VERSION, DeserializationHelper.Flag.LOCAL, built.partitionKey()));
            fromBytes.put(shape.getKey(), PartitionUpdate.toBytes(built, VERSION));
            emptiness.put(shape.getKey(), btree.isEmpty());
        }

        // The bytes say whether the update is empty without its table, as Paxos v2 reads a proposal it keeps, which
        // can be of a table dropped since.
        dropTable("DROP TABLE %s");
        for (Map.Entry<String, ByteBuffer> shape : fromBytes.entrySet())
        {
            assertEquals(shape.getKey() + ", read from bytes of a dropped table",
                         emptiness.get(shape.getKey()),
                         PartitionUpdate.PartitionUpdateSerializer.isEmpty(shape.getValue(), VERSION, DeserializationHelper.Flag.LOCAL, null));
        }
    }

    /** The update the trie update builder makes of the given update's content, as a coordinator of a trie table does. */
    private static TriePartitionUpdate viaTrieBuilder(PartitionUpdate update)
    {
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(update.metadata(), update.partitionKey(), update.columns(), 1);
        DeletionInfo deletionInfo = update.deletionInfo();
        builder.addPartitionDeletion(deletionInfo.getPartitionDeletion());
        for (Iterator<RangeTombstone> it = deletionInfo.rangeIterator(false); it.hasNext();)
            builder.add(it.next());
        builder.add(update.staticRow());
        for (Iterator<Row> rows = update.rowIterator(); rows.hasNext();)
            builder.add(rows.next());
        return (TriePartitionUpdate) builder.build();
    }

    private void assertConsumersOfDeserialized(String shape, Consumer<PartitionUpdate.SimpleBuilder> content) throws Throwable
    {
        TriePartitionUpdate original = build(content);
        byte[] bytes = serialize(original);
        Supplier<TriePartitionUpdate> received = () -> {
            try
            {
                return deserialize(bytes);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        };

        withTimeLimit(shape + ": unfilteredIterator", () -> {
            try (UnfilteredRowIterator expected = original.unfilteredIterator();
                 UnfilteredRowIterator actual = received.get().unfilteredIterator())
            {
                assertEquals(expected.partitionLevelDeletion(), actual.partitionLevelDeletion());
                assertEquals(expected.staticRow(), actual.staticRow());
                assertTrue(Iterators.elementsEqual(expected, actual));
            }
        });
        withTimeLimit(shape + ": rowsIncludingStatic", () -> assertTrue(Iterators.elementsEqual(original.rowsIncludingStatic(), received.get().rowsIncludingStatic())));
        withTimeLimit(shape + ": maxTimestamp", () -> assertEquals(original.maxTimestamp(), received.get().maxTimestamp()));
        withTimeLimit(shape + ": asBTreeUpdate", () -> assertEquals(BTreePartitionUpdate.asBTreeUpdate(original), BTreePartitionUpdate.asBTreeUpdate(received.get())));
        for (int version : Arrays.asList(MessagingService.VERSION_40, MessagingService.VERSION_DS_20, VERSION))
        {
            withTimeLimit(shape + ": re-serialized at " + version, () -> {
                TriePartitionUpdate update = received.get();
                try (DataOutputBuffer expected = new DataOutputBuffer(); DataOutputBuffer actual = new DataOutputBuffer())
                {
                    PartitionUpdate.serializer.serialize(original, expected, version);
                    long size = PartitionUpdate.serializer.serializedSize(update, version);
                    PartitionUpdate.serializer.serialize(update, actual, version);
                    assertEquals(size, actual.getLength());
                    assertArrayEquals(expected.toByteArray(), actual.toByteArray());
                }
            });
        }
    }

    private interface Step
    {
        void run() throws Exception;
    }

    private static void withTimeLimit(String step, Step body) throws Throwable
    {
        FutureTask<Void> task = new FutureTask<>(() -> {
            body.run();
            return null;
        });
        Thread thread = new Thread(task, "TriePartitionUpdateSerializerTest " + step);
        thread.setDaemon(true);
        thread.start();
        try
        {
            task.get(30, TimeUnit.SECONDS);
        }
        catch (TimeoutException e)
        {
            thread.interrupt();
            fail(step + " did not return");
        }
        catch (ExecutionException e)
        {
            throw new AssertionError(step, e.getCause());
        }
    }

    private TriePartitionUpdate build(Consumer<PartitionUpdate.SimpleBuilder> content)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), "key0");
        content.accept(builder);
        return TriePartitionUpdate.asTrieUpdate(builder.build());
    }

    /** Size the update the way the mutation path does, then write it, and check the two agree and that it reads back. */
    private void assertSizeAndRoundTrip(String shape, TriePartitionUpdate update) throws IOException
    {
        byte[] bytes = assertSizeMatchesBytesWritten(shape, update);
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            assertEquals(shape, update, PartitionUpdate.serializer.deserialize(in, VERSION, DeserializationHelper.Flag.LOCAL));
        }
    }

    /** Size the update the way the mutation path does, then write it, and check the two agree. */
    private byte[] assertSizeMatchesBytesWritten(String shape, TriePartitionUpdate update) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long size = PartitionUpdate.serializer.serializedSize(update, VERSION);
            PartitionUpdate.serializer.serialize(update, out, VERSION);
            assertEquals(shape, size, out.getLength());
            return out.toByteArray();
        }
    }

    /**
     * A row written without primary key liveness (an UPDATE) carries {@link LivenessInfo#EMPTY}, which the trie row
     * and partition code recognise by identity. It must read back as that instance, or an UPDATE turns into an
     * INSERT when it is re-proposed or re-timestamped; and it must not cost more than a row with real liveness.
     */
    @Test
    public void testEmptyLivenessRoundTrip() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate withoutLiveness = build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).noPrimaryKeyLivenessInfo().add("v", 11));
        TriePartitionUpdate withLiveness = build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11));
        assertSame(LivenessInfo.EMPTY, withoutLiveness.rowIterator().next().primaryKeyLivenessInfo());

        TriePartitionUpdate read = deserialize(serialize(withoutLiveness));
        assertSame(LivenessInfo.EMPTY, read.rowIterator().next().primaryKeyLivenessInfo());
        assertSame(LivenessInfo.EMPTY, read.withUpdatedTimestamps(3000).rowIterator().next().primaryKeyLivenessInfo());
        assertEquals(withoutLiveness, read);

        assertTrue(serialize(withoutLiveness).length < serialize(withLiveness).length);
    }

    /**
     * The counter leader rewrites each counter cell in place through {@link PartitionUpdate.CounterMark#setValue}
     * after the update may already have been sized. The write that follows must carry the new counter context, and
     * the size must be that of the bytes written.
     */
    @Test
    public void testCounterValueChangeAfterSizingIsWritten() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, cnt counter, PRIMARY KEY(k, c))");
        TriePartitionUpdate update = counterUpdate();
        PartitionUpdate.serializer.serializedSize(update, VERSION);

        setCounterValues(update);

        byte[] written;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long size = PartitionUpdate.serializer.serializedSize(update, VERSION);
            PartitionUpdate.serializer.serialize(update, out, VERSION);
            written = out.toByteArray();
            assertEquals(size, written.length);
        }

        // What a freshly built update with the same values lays out.
        TriePartitionUpdate fresh = counterUpdate();
        setCounterValues(fresh);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(fresh, out, VERSION);
            assertArrayEquals(out.toByteArray(), written);
        }
    }

    /**
     * A counter write whose leader is not the coordinator reaches the leader as a deserialized update, whose trie is
     * read in place from the message. The leader then rewrites the update's counter cells in place.
     */
    @Test
    public void testCounterUpdateReceivedByLeader() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, cnt counter, PRIMARY KEY(k, c))");

        for (int i = 0; i < 2; ++i)
        {
            Mutation received = roundTrip(new Mutation(counterUpdate()));
            new CounterMutation(received, ConsistencyLevel.ONE).applyCounterMutation();
        }

        assertRows(execute("SELECT cnt FROM %s WHERE k = 'key0' AND c = 1"), row(10L));
    }

    /**
     * A Paxos replica accepts a proposal it received from the coordinator and keeps it in its in-memory state, whose
     * cache weighs it by its heap size, and in system.paxos.
     */
    @Test
    public void testPaxosProposalReceivedByReplica() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = build(builder -> builder.row(1).add("v", 11));
        Ballot ballot = Ballot.atUnixMicrosWithLsb(FBUtilities.timestampMicros(), 0, Ballot.Flag.GLOBAL);
        Commit proposal = Commit.newProposal(ballot, update);

        Commit received;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Commit.serializer.serialize(proposal, out, VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                received = Commit.serializer.deserialize(in, VERSION);
            }
        }
        assertTrue(received.update.unsharedHeapSize() > 0);

        assertTrue(PaxosState.legacyPrepare(received).promised);
        assertTrue(PaxosState.legacyPropose(received));
        PaxosState.Snapshot state = PaxosState.unsafeGetIfPresent(update.partitionKey(), update.metadata());
        assertEquals(proposal.update, TriePartitionUpdate.asTrieUpdate(state.accepted.update));

        PaxosState.unsafeReset();
        state = SystemKeyspace.loadPaxosState(update.partitionKey(), update.metadata(), 0);
        assertEquals(proposal.update, TriePartitionUpdate.asTrieUpdate(state.accepted.update));
    }

    @Test
    public void testWithOnlyPresentColumnsOfDeserializedUpdate() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = richUpdate();
        assertEquals(update.withOnlyPresentColumns(), deserialize(serialize(update)).withOnlyPresentColumns());
        // The static row's columns are present columns too.
        TriePartitionUpdate present = (TriePartitionUpdate) update.withOnlyPresentColumns();
        assertEquals(update.columns().statics, present.columns().statics);
        assertEquals(present, deserialize(serialize(present)));
    }

    /** An empty map key of a type whose empty value has no byte-comparable form, which its cell path encodes as null. */
    @Test
    public void testEmptyIntMapKeyRoundTrip() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, m map<int, text>, PRIMARY KEY(k, c))");
        ColumnMetadata column = currentTableMetadata().getColumn(ByteBufferUtil.bytes("m"));
        TriePartitionUpdate update = build(builder -> builder.row(1).add("m", ImmutableMap.of(ByteBufferUtil.EMPTY_BYTE_BUFFER, "value")));
        assertEquals(ByteBufferUtil.EMPTY_BYTE_BUFFER, onlyElement(deserialize(serialize(update)), column));
    }

    /** A row whose liveness expires after 2038, past what a signed 32-bit local deletion time holds. */
    @Test
    public void testExpiringLivenessAfter2038RoundTrip() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v int, PRIMARY KEY(k, c))");
        TableMetadata metadata = currentTableMetadata();
        Row.Builder row = TrieBackedRow.builder(metadata.regularColumns());
        row.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        row.addPrimaryKeyLivenessInfo(LivenessInfo.withExpirationTime(2000, 60, 2_500_000_000L));
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata,
                                                                              metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")),
                                                                              metadata.regularAndStaticColumns(),
                                                                              1);
        builder.add(row.build());
        TriePartitionUpdate update = (TriePartitionUpdate) builder.build();

        assertEquals(update, deserialize(serialize(update)));
    }

    /**
     * A cell's path is read back from its key in the trie, through byte-comparable decoding, which keeps a value's
     * order but not always its bytes: a decimal loses its trailing zeros. A {@code set<decimal>} element written as 1.00
     * reads back as 1, which its type compares equal to 1.00.
     */
    @Test
    public void testDecimalCellPathReadsBackWithoutTrailingZeros() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, s set<decimal>, PRIMARY KEY(k, c)) WITH memtable = 'skiplist'");
        ColumnMetadata s = currentTableMetadata().getColumn(ByteBufferUtil.bytes("s"));
        BigDecimal written = new BigDecimal("1.00");
        TriePartitionUpdate update = build(builder -> builder.timestamp(2000).row(1).add("s", ImmutableSet.of(written)));
        assertEquals(written, DecimalType.instance.compose(onlyElement(update, s)));

        ByteBuffer read = onlyElement(deserialize(serialize(update)), s);
        assertEquals(new BigDecimal("1"), DecimalType.instance.compose(read));
        assertEquals(0, DecimalType.instance.compare(DecimalType.instance.decompose(written), read));
    }

    private static ByteBuffer onlyElement(TriePartitionUpdate update, ColumnMetadata column)
    {
        ComplexColumnData data = Iterators.getOnlyElement(update.rowIterator()).getComplexColumnData(column);
        return Iterators.getOnlyElement(data.iterator()).path().get(0);
    }

    /**
     * A cell's payload carries neither its column nor its path, which the cell's key in the trie gives, so a
     * deserialized update holds the data of its cells rather than cells. What consumes the update's trie has to take
     * that data: re-timestamping it, and building another update from its rows.
     */
    @Test
    public void testDeserializedUpdateHoldsCellData() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = richUpdate();
        TriePartitionUpdate read = deserialize(serialize(update));

        DeletionAwareTrie<Object, TrieTombstoneMarker> trie = TriePartitionUpdate.asMergableTrieWithoutPartitionPrefix(read);
        assertTrue(trie.contentOnlyTrie().filteredValuesIterator(Direction.FORWARD, CellData.class).hasNext());
        assertFalse(trie.contentOnlyTrie().filteredValuesIterator(Direction.FORWARD, Cell.class).hasNext());

        assertEquals(update.withUpdatedTimestamps(3000), read.withUpdatedTimestamps(3000));

        TriePartitionUpdate expected = rebuiltFromRows(update);
        TriePartitionUpdate rebuilt = rebuiltFromRows(read);
        assertEquals(expected, rebuilt);
        assertEquals(expected.stats(), rebuilt.stats());
        assertEquals(expected.dataSize(), rebuilt.dataSize());
    }

    /** An update built by the trie update builder from the rows of the given one. */
    private static TriePartitionUpdate rebuiltFromRows(TriePartitionUpdate update)
    {
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(update.metadata(), update.partitionKey(), update.columns(), 1);
        for (Iterator<Row> rows = update.rowsIncludingStatic(); rows.hasNext();)
            builder.add(rows.next());
        return (TriePartitionUpdate) builder.build();
    }

    /**
     * Merging a deserialized update into a trie memtable applies the memtable's deletions to the update's cell data
     * before it is merged in, and a newer row deletion leaves it out.
     */
    @Test
    public void testDeserializedUpdateUnderNewerRowDeletionInMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v int, PRIMARY KEY(k, c)) WITH memtable = 'trie'");
        execute("DELETE FROM %s USING TIMESTAMP 3000 WHERE k = 'key0' AND c = 1");
        TriePartitionUpdate update = build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11));

        new Mutation(deserialize(serialize(update))).apply();

        assertEmpty(execute("SELECT * FROM %s WHERE k = 'key0' AND c = 1"));
    }

    /**
     * The leader finds each counter cell it rewrites by its column's index among the table's columns, which is how
     * the trie keys it, and not among the columns the update happens to touch.
     */
    @Test
    public void testCounterUpdateOfOneOfSeveralCounters() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, a counter, b counter, PRIMARY KEY(k, c))");

        for (int i = 0; i < 2; ++i)
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), "key0");
            builder.timestamp(2000).row(1).add("b", CounterContext.instance().createUpdate(5L));
            new CounterMutation(new Mutation(TriePartitionUpdate.asTrieUpdate(builder.build())), ConsistencyLevel.ONE).applyCounterMutation();
        }

        assertRows(execute("SELECT a, b FROM %s WHERE k = 'key0' AND c = 1"), row(null, 10L));
    }

    /**
     * Data written before a column was dropped must not come back if the column is added again: the reader drops
     * the cells of a dropped column that are not newer than the drop, as the BTree encoding's reader does.
     */
    @Test
    public void testCellsOfDroppedAndReAddedColumnAreDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v int, w int, PRIMARY KEY(k, c))");
        TriePartitionUpdate update = build(builder -> {
            builder.timestamp(10);
            builder.row(1).add("v", 7).add("w", 8);
            builder.row(2).add("v", 9);
            builder.row(3).noPrimaryKeyLivenessInfo().add("v", 10);
        });
        byte[] trieBytes = serialize(update);
        byte[] btreeBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(BTreePartitionUpdate.asBTreeUpdate(update), out, MessagingService.VERSION_DS_20);
            btreeBytes = out.toByteArray();
        }

        alterTable("ALTER TABLE %s DROP v");
        alterTable("ALTER TABLE %s ADD v int");

        PartitionUpdate fromBTree;
        try (DataInputBuffer in = new DataInputBuffer(btreeBytes))
        {
            fromBTree = PartitionUpdate.serializer.deserialize(in, MessagingService.VERSION_DS_20, DeserializationHelper.Flag.FROM_REMOTE);
        }
        TriePartitionUpdate fromTrie = deserialize(trieBytes);

        assertEquals(TriePartitionUpdate.asTrieUpdate(fromBTree), fromTrie);
        assertEquals(2, Iterators.size(fromTrie.rowIterator()));
        for (Iterator<Row> rows = fromTrie.rowIterator(); rows.hasNext();)
            assertNull(rows.next().getCell(currentTableMetadata().getColumn(ByteBufferUtil.bytes("v"))));
    }

    /**
     * As {@link #testCellsOfDroppedAndReAddedColumnAreDropped}, for a complex column, whose complex deletions not newer
     * than the drop must not come back either. The rows left with nothing are dropped, and the counts the update
     * carries must not include them.
     */
    @Test
    public void testComplexDeletionsOfDroppedAndReAddedColumnAreDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v int, m map<text, text>, PRIMARY KEY(k, c))");
        TriePartitionUpdate update = build(builder -> {
            builder.timestamp(10).nowInSec(1500);
            builder.row(1).add("v", 7).add("m", ImmutableMap.of("a", "1"));
            builder.row(2).add("v", 9).delete("m");
            builder.row(3).noPrimaryKeyLivenessInfo().add("m", ImmutableMap.of("b", "2"));
            builder.row(4).noPrimaryKeyLivenessInfo().delete("m");
        });
        byte[] trieBytes = serialize(update);
        byte[] btreeBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(BTreePartitionUpdate.asBTreeUpdate(update), out, MessagingService.VERSION_DS_20);
            btreeBytes = out.toByteArray();
        }

        alterTable("ALTER TABLE %s DROP m");
        alterTable("ALTER TABLE %s ADD m map<text, text>");

        PartitionUpdate fromBTree;
        try (DataInputBuffer in = new DataInputBuffer(btreeBytes))
        {
            fromBTree = PartitionUpdate.serializer.deserialize(in, MessagingService.VERSION_DS_20, DeserializationHelper.Flag.FROM_REMOTE);
        }
        TriePartitionUpdate fromTrie = deserialize(trieBytes);

        assertEquals(TriePartitionUpdate.asTrieUpdate(fromBTree), fromTrie);
        assertEquals(2, Iterators.size(fromTrie.rowIterator()));
        ColumnMetadata m = currentTableMetadata().getColumn(ByteBufferUtil.bytes("m"));
        for (Iterator<Row> rows = fromTrie.rowIterator(); rows.hasNext();)
            assertNull(rows.next().getComplexColumnData(m));

        // What a sender that never had the dropped data would have sent.
        TriePartitionUpdate expected = build(builder -> {
            builder.timestamp(10).nowInSec(1500);
            builder.row(1).add("v", 7);
            builder.row(2).add("v", 9);
        });
        assertEquals(expected, fromTrie);
        assertEquals(expected.rowCount(), fromTrie.rowCount());
        assertEquals(expected.affectedRowCount(), fromTrie.affectedRowCount());
        // The data size is an estimate, and how much it counts for the same content depends on how the update was
        // built, so only check that the dropped data is not counted.
        assertTrue(fromTrie.dataSize() < update.dataSize());
    }

    /**
     * A column dropped and added again keeps its drop on record, but an update all of whose timestamps are newer than
     * the drop has nothing of it to leave out, and is read in place rather than rebuilt.
     */
    @Test
    public void testUpdateNewerThanDropOfReAddedColumnIsReadInPlace() throws Throwable
    {
        long dropTime = FBUtilities.timestampMicros();
        createDroppedAndReAddedTable(dropTime);
        TriePartitionUpdate update = build(builder -> {
            builder.timestamp(dropTime + 1).nowInSec(1500);
            builder.row().add("s", 7);
            builder.row(1).add("v", 11);
            builder.row(2).noPrimaryKeyLivenessInfo().add("v", 22);
            builder.row(3).delete();
        });

        TriePartitionUpdate read = deserialize(serialize(update));

        assertTrue(isReadInPlace(read));
        assertEquals(update, read);
        assertEquals(update.staticRow(), read.staticRow());
        assertEquals(update.rowCount(), read.rowCount());
        assertEquals(update.operationCount(), read.operationCount());
    }

    /**
     * An update with data both at the drop of a column dropped and added again and after it is rebuilt, leaving out
     * the data at the drop, as the BTree encoding's reader does.
     */
    @Test
    public void testUpdateAtDropOfReAddedColumnIsRebuilt() throws Throwable
    {
        long dropTime = FBUtilities.timestampMicros();
        createDroppedAndReAddedTable(dropTime);
        TriePartitionUpdate update = build(builder -> {
            builder.timestamp(dropTime).nowInSec(1500);
            builder.row().add("s", 7);
            builder.row(1).add("v", 11);
            builder.timestamp(dropTime + 1);
            builder.row(2).add("v", 22);
        });

        TriePartitionUpdate fromBTree = readViaBTreeEncoding(update);
        TriePartitionUpdate read = deserialize(serialize(update));

        assertFalse(isReadInPlace(read));
        assertEquals(fromBTree, read);
        assertEquals(fromBTree.staticRow(), read.staticRow());
        assertNull(read.staticRow().getCell(currentTableMetadata().getColumn(ByteBufferUtil.bytes("s"))));
        ColumnMetadata v = currentTableMetadata().getColumn(ByteBufferUtil.bytes("v"));
        assertNull(read.getRow(Clustering.make(ByteBufferUtil.bytes(1))).getCell(v));
        assertEquals(ByteBufferUtil.bytes(22), read.getRow(Clustering.make(ByteBufferUtil.bytes(2))).getCell(v).buffer());
        assertEquals(fromBTree.rowCount(), read.rowCount());
        assertEquals(fromBTree.operationCount(), read.operationCount());
    }

    /**
     * Writing a whole collection deletes what was there one microsecond before the write, so an update newer than the
     * drop of a collection column added again can still hold a complex deletion at the drop. Its stats' minimum
     * timestamp is that of the deletion, so it is rebuilt, and the deletion is left out as the BTree encoding's reader
     * leaves it out.
     */
    @Test
    public void testComplexDeletionAtDropOfReAddedColumnIsLeftOut() throws Throwable
    {
        long dropTime = FBUtilities.timestampMicros();
        createTable("CREATE TABLE %s (k text, c int, m map<text, text>, PRIMARY KEY(k, c))");
        alterTable("ALTER TABLE %s DROP m USING TIMESTAMP " + dropTime);
        alterTable("ALTER TABLE %s ADD m map<text, text>");
        TriePartitionUpdate update = build(builder -> builder.timestamp(dropTime + 1).nowInSec(1500)
                                                             .row(1).add("m", ImmutableMap.of("a", "1")));
        assertEquals(dropTime, update.stats().minTimestamp);

        TriePartitionUpdate fromBTree = readViaBTreeEncoding(update);
        TriePartitionUpdate read = deserialize(serialize(update));

        assertFalse(isReadInPlace(read));
        assertEquals(fromBTree, read);
        ColumnMetadata m = currentTableMetadata().getColumn(ByteBufferUtil.bytes("m"));
        ComplexColumnData data = read.getRow(Clustering.make(ByteBufferUtil.bytes(1))).getComplexColumnData(m);
        assertTrue(data.complexDeletion().isLive());
        assertEquals(1, data.cellsCount());
    }

    /**
     * Stats that saw no timestamp carry TIMESTAMP_EPOCH as their minimum timestamp, so that value bounds nothing, and
     * an update whose stats carry it is rebuilt even when the drop is older still.
     */
    @Test
    public void testUpdateWithEpochMinTimestampIsRebuilt() throws Throwable
    {
        createDroppedAndReAddedTable(EncodingStats.TIMESTAMP_EPOCH - 1);
        TriePartitionUpdate update = build(builder -> builder.timestamp(EncodingStats.TIMESTAMP_EPOCH).row(1).add("v", 11));
        assertEquals(EncodingStats.TIMESTAMP_EPOCH, update.stats().minTimestamp);

        TriePartitionUpdate read = deserialize(serialize(update));

        assertFalse(isReadInPlace(read));
        assertEquals(readViaBTreeEncoding(update), read);
        assertEquals(update, read);
    }

    /**
     * The update is checked against the latest drop of its columns: with timestamps newer than the drop of one column
     * but not of another dropped later, it is rebuilt, and the cells of the column dropped later are left out. The
     * column iterated first, v, is the one dropped later, so taking the last drop seen rather than the latest fails.
     */
    @Test
    public void testUpdateBetweenDropsOfReAddedColumnsIsRebuilt() throws Throwable
    {
        long firstDropTime = FBUtilities.timestampMicros();
        long secondDropTime = firstDropTime + 10;
        createTable("CREATE TABLE %s (k text, c int, v int, w int, PRIMARY KEY(k, c))");
        alterTable("ALTER TABLE %s DROP w USING TIMESTAMP " + firstDropTime);
        alterTable("ALTER TABLE %s ADD w int");
        alterTable("ALTER TABLE %s DROP v USING TIMESTAMP " + secondDropTime);
        alterTable("ALTER TABLE %s ADD v int");
        TriePartitionUpdate update = build(builder -> builder.timestamp(firstDropTime + 1).nowInSec(1500)
                                                             .row(1).add("v", 11).add("w", 12));

        TriePartitionUpdate fromBTree = readViaBTreeEncoding(update);
        TriePartitionUpdate read = deserialize(serialize(update));

        assertFalse(isReadInPlace(read));
        assertEquals(fromBTree, read);
        Row row = read.getRow(Clustering.make(ByteBufferUtil.bytes(1)));
        assertNull(row.getCell(currentTableMetadata().getColumn(ByteBufferUtil.bytes("v"))));
        assertEquals(ByteBufferUtil.bytes(12), row.getCell(currentTableMetadata().getColumn(ByteBufferUtil.bytes("w"))).buffer());
    }

    /**
     * An update made from a BTree update built without stats carries NO_STATS whatever its content, so its minimum
     * timestamp bounds nothing even when the drop is below it, and the update is rebuilt to leave out the cell not
     * newer than the drop.
     */
    @Test
    public void testUpdateWithNoStatsIsRebuilt() throws Throwable
    {
        long dropTime = EncodingStats.TIMESTAMP_EPOCH - 10;
        createDroppedAndReAddedTable(dropTime);
        TableMetadata metadata = currentTableMetadata();
        Row.Builder row = BTreeRow.unsortedBuilder();
        row.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        row.addPrimaryKeyLivenessInfo(LivenessInfo.create(dropTime, 1500));
        row.addCell(BufferCell.live(metadata.getColumn(ByteBufferUtil.bytes("v")), dropTime, ByteBufferUtil.bytes(11)));
        TriePartitionUpdate update = TriePartitionUpdate.asTrieUpdate(BTreePartitionUpdate.singleRowUpdate(metadata, ByteBufferUtil.bytes("key0"), row.build()));
        assertEquals(EncodingStats.NO_STATS, update.stats());

        TriePartitionUpdate fromBTree = readViaBTreeEncoding(update);
        TriePartitionUpdate read = deserialize(serialize(update));

        assertFalse(isReadInPlace(read));
        assertEquals(fromBTree, read);
        assertNull(read.getRow(Clustering.make(ByteBufferUtil.bytes(1))).getCell(metadata.getColumn(ByteBufferUtil.bytes("v"))));
    }

    /** A table whose regular column v and static column s were both dropped at the given time and added again. */
    private void createDroppedAndReAddedTable(long dropTime)
    {
        createTable("CREATE TABLE %s (k text, c int, v int, s int static, PRIMARY KEY(k, c))");
        alterTable("ALTER TABLE %s DROP (v, s) USING TIMESTAMP " + dropTime);
        alterTable("ALTER TABLE %s ADD (v int, s int static)");
    }

    /** Whether the update reads the bytes it was deserialized from in place, rather than having been rebuilt in memory. */
    private static boolean isReadInPlace(TriePartitionUpdate update)
    {
        return TriePartitionUpdate.asMergableTrieWithoutPartitionPrefix(update) instanceof OnDiskDeletionAwareTrie;
    }

    /** Write the update in the BTree encoding and read it back, as a node on the version before the trie encoding would. */
    private static TriePartitionUpdate readViaBTreeEncoding(TriePartitionUpdate update) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            PartitionUpdate.serializer.serialize(BTreePartitionUpdate.asBTreeUpdate(update), out, MessagingService.VERSION_DS_20);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                return TriePartitionUpdate.asTrieUpdate(PartitionUpdate.serializer.deserialize(in, MessagingService.VERSION_DS_20, DeserializationHelper.Flag.FROM_REMOTE));
            }
        }
    }

    /**
     * The trie keys each column by its position among the table's columns on the node that built it. A node that has
     * added a column the sender has not yet seen numbers the columns differently, and has to read the update with its
     * own numbering: here the added columns sort first, so every existing column moves.
     */
    @Test
    public void testReceiverHasAddedColumns() throws Throwable
    {
        createSchemaChangeTable();
        byte[] bytes = serialize(build(this::schemaChangeContent));

        alterTable("ALTER TABLE %s ADD a int");
        alterTable("ALTER TABLE %s ADD a_s int static");

        assertReadAsLocalUpdate(bytes, build(this::schemaChangeContent));
        assertRows(execute("SELECT c, a, a_s, b, d, m, s FROM %s WHERE k = 'key0'"),
                   row(1, null, null, 1, 42, map("x", "1"), 7),
                   row(2, null, null, 2, null, null, 7));
    }

    /** As {@link #testReceiverHasAddedColumns}, with a column the receiver has dropped and the sender has not. */
    @Test
    public void testReceiverHasDroppedColumn() throws Throwable
    {
        createSchemaChangeTable();
        byte[] bytes = serialize(build(this::schemaChangeContent));

        alterTable("ALTER TABLE %s DROP b");

        TriePartitionUpdate expected = build(builder -> {
            builder.timestamp(1000).nowInSec(1500).delete();
            builder.timestamp(2000).nowInSec(1500);
            builder.row().add("s", 7);
            builder.row(1).add("d", 42).add("m", ImmutableMap.of("x", "1"));
            builder.row(2).delete("m");
            builder.row(3).delete();
            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
        });
        assertReadAsLocalUpdate(bytes, expected);
        assertRows(execute("SELECT c, d, m, s FROM %s WHERE k = 'key0'"),
                   row(1, 42, map("x", "1"), 7),
                   row(2, null, null, 7));
    }

    /** A row deleted inside an older range tombstone, read by a node that has dropped a column of the update. */
    @Test
    public void testReceiverHasDroppedColumnOfRowDeletedInsideRangeTombstone() throws Throwable
    {
        createSchemaChangeTable();
        byte[] bytes = serialize(build(builder -> {
            builder.timestamp(1000).nowInSec(1500);
            builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
            builder.timestamp(2000).nowInSec(1500);
            builder.row(1).add("b", 1).add("d", 42);
            builder.row(7).delete();
        }));

        alterTable("ALTER TABLE %s DROP b");

        new Mutation(deserialize(bytes)).apply();
        assertRows(execute("SELECT c, d FROM %s WHERE k = 'key0'"), row(1, 42));
    }

    /**
     * A partition deletion and the deletion of one of its rows at the same timestamp, the row deletion added after
     * a newer deletion of the row's collection, as a batch whose statements carry their own timestamps adds them.
     */
    @Test
    public void testPartitionAndRowDeletionAtOneTimestampRoundTrip() throws Throwable
    {
        createRichTable();
        TableMetadata metadata = currentTableMetadata();
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata,
                                                                              metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")),
                                                                              metadata.regularAndStaticColumns(),
                                                                              1);
        builder.addPartitionDeletion(DeletionTime.build(1000, 1500));
        ColumnMetadata column = metadata.getColumn(ByteBufferUtil.bytes("m"));
        Row.Builder row = BTreeRow.unsortedBuilder();
        row.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        row.addComplexDeletion(column, DeletionTime.build(1999, 1500));
        row.addCell(BufferCell.live(column, 2000, ByteBufferUtil.bytes("1"), CellPath.create(ByteBufferUtil.bytes("a"))));
        builder.add(row.build());
        builder.add(BTreeRow.emptyDeletedRow(Clustering.make(ByteBufferUtil.bytes(1)), Row.Deletion.regular(DeletionTime.build(1000, 1500))));
        TriePartitionUpdate update = (TriePartitionUpdate) builder.build();

        assertEquals(update, deserialize(serialize(update)));
    }

    /** As {@link #testPartitionAndRowDeletionAtOneTimestampRoundTrip}, with a range tombstone in place of the row deletion. */
    @Test
    public void testPartitionDeletionAndRangeTombstoneAtOneTimestampRoundTrip() throws Throwable
    {
        createRichTable();
        TableMetadata metadata = currentTableMetadata();
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata,
                                                                              metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")),
                                                                              metadata.regularAndStaticColumns(),
                                                                              1);
        builder.addPartitionDeletion(DeletionTime.build(1000, 1500));
        builder.add(new RangeTombstone(Slice.make(Clustering.make(ByteBufferUtil.bytes(1)), Clustering.make(ByteBufferUtil.bytes(5))),
                                       DeletionTime.build(3000, 1500)));
        builder.add(new RangeTombstone(Slice.make(Clustering.make(ByteBufferUtil.bytes(1)), Clustering.make(ByteBufferUtil.bytes(9))),
                                       DeletionTime.build(1000, 1500)));
        TriePartitionUpdate update = (TriePartitionUpdate) builder.build();

        assertEquals(update, deserialize(serialize(update)));
    }

    /** As {@link #testReceiverHasDroppedColumn}, with the dropped column's name taken by a clustering column since. */
    @Test
    public void testReceiverRenamedClusteringColumnToDroppedColumnName() throws Throwable
    {
        createSchemaChangeTable();
        byte[] bytes = serialize(build(builder -> builder.timestamp(2000).row(1).add("b", 1).add("d", 42)));

        alterTable("ALTER TABLE %s DROP b");
        alterTable("ALTER TABLE %s RENAME c TO b");

        assertReadAsLocalUpdate(bytes, build(builder -> builder.timestamp(2000).row(1).add("d", 42)));
        assertRows(execute("SELECT b, d FROM %s WHERE k = 'key0'"), row(1, 42));
    }

    /** As {@link #testReceiverRenamedClusteringColumnToDroppedColumnName}, with a dropped collection. */
    @Test
    public void testReceiverRenamedClusteringColumnToDroppedMapName() throws Throwable
    {
        createSchemaChangeTable();
        byte[] bytes = serialize(build(builder -> builder.timestamp(2000).row(1).add("d", 42).add("m", ImmutableMap.of("x", "1"))));

        alterTable("ALTER TABLE %s DROP m");
        alterTable("ALTER TABLE %s RENAME c TO m");

        assertReadAsLocalUpdate(bytes, build(builder -> builder.timestamp(2000).row(1).add("d", 42)));
        assertRows(execute("SELECT m, d FROM %s WHERE k = 'key0'"), row(1, 42));
    }

    /** A sender that has added columns the receiver has not seen yet, which the update does not use. */
    @Test
    public void testSenderHasAddedColumns() throws Throwable
    {
        createSchemaChangeTable();
        TableMetadata senderMetadata = currentTableMetadata().unbuild()
                                                             .addRegularColumn("a", Int32Type.instance)
                                                             .addStaticColumn("a_s", Int32Type.instance)
                                                             .build();

        assertReadAsLocalUpdate(serialize(build(senderMetadata, this::schemaChangeContent)), build(this::schemaChangeContent));
    }

    /** A sender that has dropped a column the receiver still has. */
    @Test
    public void testSenderHasDroppedColumn() throws Throwable
    {
        createSchemaChangeTable();
        TableMetadata senderMetadata = currentTableMetadata().unbuild()
                                                             .removeRegularOrStaticColumn(ColumnIdentifier.getInterned("b", true))
                                                             .build();
        Consumer<PartitionUpdate.SimpleBuilder> content = builder -> {
            builder.timestamp(2000).nowInSec(1500);
            builder.row().add("s", 7);
            builder.row(1).add("d", 42).add("m", ImmutableMap.of("x", "1"));
            builder.row(2).delete("m");
        };

        assertReadAsLocalUpdate(serialize(build(senderMetadata, content)), build(content));
    }

    private void createSchemaChangeTable()
    {
        createTable("CREATE TABLE %s (k text, c int, b int, d int, m map<text, text>, s int static, PRIMARY KEY(k, c))");
    }

    /** Every kind of content whose trie key carries a column: simple and complex cells, static and regular, and a
     * complex-column deletion, next to the row, range and partition deletions that carry none. */
    private void schemaChangeContent(PartitionUpdate.SimpleBuilder builder)
    {
        builder.timestamp(1000).nowInSec(1500).delete();
        builder.timestamp(2000).nowInSec(1500);
        builder.row().add("s", 7);
        builder.row(1).add("b", 1).add("d", 42).add("m", ImmutableMap.of("x", "1"));
        builder.row(2).add("b", 2).delete("m");
        builder.row(3).delete();
        builder.addRangeTombstone().start(5).end(9).inclStart().exclEnd();
    }

    /** Read the bytes as a node with the current schema would, check the result, and apply it. */
    private void assertReadAsLocalUpdate(byte[] bytes, TriePartitionUpdate expected) throws IOException
    {
        TriePartitionUpdate read = deserialize(bytes);
        assertEquals(expected, read);
        assertEquals(expected.staticRow(), read.staticRow());
        assertEquals(expected.deletionInfo(), read.deletionInfo());
        // Looking each column up by its key checks that the trie keys it by this node's numbering.
        for (Iterator<Row> rows = expected.rowsIncludingStatic(); rows.hasNext();)
        {
            Row row = rows.next();
            Row readRow = row.isStatic() ? read.staticRow() : read.getRow(row.clustering());
            for (ColumnData data : row)
                assertEquals(data, readRow.getColumnData(data.column()));
        }
        new Mutation(read).apply();
    }

    private TriePartitionUpdate build(TableMetadata metadata, Consumer<PartitionUpdate.SimpleBuilder> content)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, "key0");
        content.accept(builder);
        return TriePartitionUpdate.asTrieUpdate(builder.build());
    }

    private Mutation roundTrip(Mutation mutation) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, out, VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                return Mutation.serializer.deserialize(in, VERSION, DeserializationHelper.Flag.FROM_REMOTE);
            }
        }
    }

    private TriePartitionUpdate counterUpdate()
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), "key0");
        builder.timestamp(2000).row(1).add("cnt", CounterContext.instance().createUpdate(5L));
        return TriePartitionUpdate.asTrieUpdate(builder.build());
    }

    private static void setCounterValues(PartitionUpdate update)
    {
        for (PartitionUpdate.CounterMark mark : update.collectCounterMarks())
            mark.setValue(CounterContext.instance().createGlobal(CounterId.fromInt(1), 1234567L, 5L));
    }

    /**
     * Merging a row's liveness into an existing one adjusted the update's data size by assignment instead of by
     * increment, which drove it negative whenever the merged liveness was smaller than the one it replaced (an
     * expiring liveness overwritten by a newer non-expiring one), and the reader then rejected the update as corrupt.
     */
    @Test
    public void testLivenessMergeKeepsDataSize() throws Throwable
    {
        createRichTable();
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0"));
        ColumnMetadata v = metadata.getColumn(ByteBufferUtil.bytes("v"));
        Clustering<?> clustering = Clustering.make(ByteBufferUtil.bytes(1));

        PartitionUpdate.Builder merging = TriePartitionUpdate.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 2);
        Row.Builder first = BTreeRow.unsortedBuilder();
        first.newRow(clustering);
        first.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(1000, 100, 1500));
        first.addCell(BufferCell.live(v, 1000, ByteBufferUtil.bytes(5)));
        merging.add(first.build());
        Row.Builder second = BTreeRow.unsortedBuilder();
        second.newRow(clustering);
        second.addPrimaryKeyLivenessInfo(LivenessInfo.create(2000, 1500));
        merging.add(second.build());
        TriePartitionUpdate merged = (TriePartitionUpdate) merging.build();

        // The same content added as a single row, so no merge happens.
        PartitionUpdate.Builder single = TriePartitionUpdate.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        Row.Builder row = BTreeRow.unsortedBuilder();
        row.newRow(clustering);
        row.addPrimaryKeyLivenessInfo(LivenessInfo.create(2000, 1500));
        row.addCell(BufferCell.live(v, 1000, ByteBufferUtil.bytes(5)));
        single.add(row.build());

        assertEquals(single.build().dataSize(), merged.dataSize());
        assertEquals(merged, deserialize(serialize(merged)));
    }

    /**
     * The reader walks the serialized trie in place, following pointers that run backwards from the
     * root. A payload that has lost bytes must be rejected rather than followed off the end.
     */
    @Test
    public void testTruncatedPayloadIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(richUpdate());

        for (int length = 0; length < bytes.length; ++length)
        {
            byte[] truncated = Arrays.copyOf(bytes, length);
            try
            {
                walk(deserialize(truncated));
                fail("Truncating to " + length + " of " + bytes.length + " bytes was accepted");
            }
            catch (IOException | RuntimeException expected)
            {
                // Any rejection will do; what must not happen is a silent accept, a hang or an
                // allocation sized from a corrupt length.
            }
        }
    }

    /**
     * Content lengths inside the trie are stored as vints read backwards from the node that carries
     * them, and are offsets back from that node. {@link org.apache.cassandra.db.tries.OnDiskCursor}
     * rejects one that reaches before the start of the payload; check that the rejection reaches a
     * caller of the serializer rather than being followed into a wild read or allocation.
     */
    @Test
    public void testCorruptTrieContentLengthIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(richUpdate());

        // The writer emits the root last, so the last byte of the trie block is the root's node
        // code and the one before it is the leading byte of its content-length vint. 0xFF makes
        // that a nine-byte vint whose value reaches far before the start of the payload.
        bytes[bytes.length - 2] = (byte) 0xFF;

        assertCorruptionRejected(bytes, "Corrupt serialized trie");
    }

    /**
     * A deletion branch holds deletion markers only, so a payload in one that is tagged as live content is corrupt. It
     * must be rejected the way the reader rejects other corrupt bytes, rather than be read as live content.
     */
    @Test
    public void testLiveContentTagInDeletionBranchIsRejected() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete()));
        byte[] bytes = serialize(update);

        // The trie is written last. The writer emits a deletion branch before the node that holds it, so this one
        // starts with the tag of the row deletion's first marker.
        int trieStart = trieStart(bytes);
        assertEquals(7, bytes[trieStart]);

        for (int tag : new int[]{ 4, 5, 6, 8, 9 })
        {
            bytes[trieStart] = (byte) tag;
            assertCorruptionRejected(bytes, "in a deletion branch");
        }
    }

    /**
     * A deletion marker never holds a live deletion, which is what a deletion time whose timestamp is
     * {@link Long#MIN_VALUE} reads back as.
     */
    @Test
    public void testLiveDeletionTimeInMarkerIsRejected() throws Throwable
    {
        createRichTable();
        // Timestamps are written as deltas from the update's smallest one, which is the deletion's own here.
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(Long.MAX_VALUE).nowInSec(1500).row(1).delete()));
        assertEquals(Long.MAX_VALUE, update.stats().minTimestamp);
        byte[] bytes = serialize(update);

        // The first marker: its tag, the presence of its left side, and the delta of that side's timestamp. Raising
        // the delta by one wraps the timestamp round to Long.MIN_VALUE.
        int marker = trieStart(bytes);
        assertArrayEquals(new byte[]{ 7, 1, 0 }, Arrays.copyOfRange(bytes, marker, marker + 3));
        bytes[marker + 2] = 1;

        assertCorruptionRejected(bytes, "Live deletion time");
    }

    /**
     * A deletion marker with the same deletion on both sides and neither a point deletion nor a level marker changes
     * nothing, and the writer never writes one.
     */
    @Test
    public void testMarkerChangingNothingIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(pointDeletionInsideRange());

        // The row deletion's marker: the range's deletion on its left and right, the row's as its point deletion, and
        // no level marker. Dropping the point deletion leaves the bytes of its deletion time unread.
        byte[] pointMarker = { 7, 1, 0, 0, 1, 1, 0, 0, 1, 1, 1, 0, 2, 0 };
        int marker = Bytes.indexOf(bytes, pointMarker);
        assertTrue(marker > 0);
        bytes[marker + 9] = 0;
        bytes[marker + 10] = 0;

        assertCorruptionRejected(bytes, "nothing else");
    }

    /**
     * The live branch holds live content only, so a payload in it that is tagged as a deletion marker is corrupt.
     */
    @Test
    public void testMarkerTagInDataBranchIsRejected() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11)));
        byte[] bytes = serialize(update);

        // The update has no deletion branch, so the trie starts with the tag of its first live payload, a cell.
        int payload = trieStart(bytes);
        assertEquals(9, bytes[payload]);
        bytes[payload] = 7;

        assertCorruptionRejected(bytes, "Unknown content type tag: 7");
    }

    /**
     * A cell used to be written under tag 3 with its column's index and its cell path, before the cell's key in the
     * trie was left to give them, and its bytes read as a cell of the current layout are wrong without being invalid.
     * These are the bytes that layout wrote for the expiring row of {@link #testWireBytesArePinned}. Its cell, 03 00 02
     * 00 00 00 00 00 00 0b, is the tag, the column's index, then the flags, the deltas of the timestamp, local deletion
     * time and TTL, and the value; read as the current layout, it is a cell that is not expiring, with a timestamp delta
     * of 2 and a seven-byte value. Tag 3 is no longer used, so that they are rejected.
     */
    @Test
    public void testCellOfEarlierLayoutIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = Hex.hexToBytes("046b6579300001003dfffffadfb5522587d0ffffffffffa9ff6c183c00010176001f0300020000000000000b0a00400401"
                                      + "00000005f538010000804440400601f5");

        assertCorruptionRejected(bytes, "Unknown content type tag: 3");
    }

    /**
     * A cell whose fields reach past the end of its payload, and so leave no value, is corrupt.
     */
    @Test
    public void testCellFieldsPastPayloadEndAreRejected() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).delete("v")));
        byte[] bytes = serialize(update);

        // The cell tombstone: its tag, its flags, and the deltas of its timestamp and local deletion time. Flagged as
        // expiring instead, it has a TTL read from the byte after its payload.
        int payload = trieStart(bytes);
        assertArrayEquals(new byte[]{ 9, 1, 0, 0 }, Arrays.copyOfRange(bytes, payload, payload + 4));
        bytes[payload + 1] = 2;

        assertCorruptionRejected(bytes, "Cell read 1 bytes past the end of its payload");
    }

    /**
     * Whether a cell is a counter is not written: a live cell of a counter table is one, and has its local shards
     * cleared as the BTree encoding's reader clears them, and a deleted one is not, nor is a cell of another table.
     */
    @Test
    public void testCounterCellsAreTheLiveCellsOfCounterTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, cnt counter, PRIMARY KEY(k, c))");
        TriePartitionUpdate live = viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("cnt", CounterContext.instance().createUpdate(5L))));
        TriePartitionUpdate deleted = viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).delete("cnt")));
        assertTrue(onlyCell(deserialize(serialize(live))).isCounterCell());
        assertFalse(onlyCell(deserialize(serialize(deleted))).isCounterCell());
        assertEquals(deleted, deserialize(serialize(deleted)));

        createRichTable();
        assertFalse(onlyCell(deserialize(serialize(viaBTree(build(builder -> builder.timestamp(2000).row(1).add("v", 11)))))).isCounterCell());
    }

    private static Cell<?> onlyCell(TriePartitionUpdate update)
    {
        Iterator<Row> rows = update.rowIterator();
        Cell<?> cell = Iterators.getOnlyElement(rows.next().cells().iterator());
        assertFalse(rows.hasNext());
        return cell;
    }

    /**
     * Every payload is read to the end of the slot the trie gives it and no further; one that is not has bytes that
     * are not what the writer wrote.
     */
    @Test
    public void testPayloadNotReadToItsEndIsRejected() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete()));
        byte[] bytes = serialize(update);

        // The row deletion's first marker: present on its left with a deletion time and kind, absent on its right,
        // no point deletion, and a row level marker. Marking the left side absent has the rest of it read as the right
        // side, the point deletion and the level marker, three bytes short of its end.
        int marker = trieStart(bytes);
        assertArrayEquals(new byte[]{ 7, 1, 0, 0, 2, 0, 0, 1 }, Arrays.copyOfRange(bytes, marker, marker + 8));
        bytes[marker + 1] = 0;

        assertCorruptionRejected(bytes, "Read 5 bytes of a payload of 8");
    }

    /**
     * Any empty liveness is written as {@link LivenessInfo#EMPTY}, under a tag of its own, and reads back as that
     * instance, which the trie row and partition code recognise by identity. One under the tag of a non-empty
     * liveness is corrupt, and would read back as another instance.
     */
    @Test
    public void testEmptyLivenessUnderLivenessTagIsRejected() throws Throwable
    {
        createRichTable();
        // Timestamps are written as deltas from the update's smallest one, which is the row's own here.
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(Long.MAX_VALUE).nowInSec(1500).row(1).add("v", 11)));
        assertEquals(Long.MAX_VALUE, update.stats().minTimestamp);
        byte[] bytes = serialize(update);

        // The row's liveness: its tag, not expiring, and the delta of its timestamp. Raising the delta by one wraps
        // the timestamp round to Long.MIN_VALUE, which is LivenessInfo.NO_TIMESTAMP.
        byte[] liveness = { 4, 0, 0 };
        int payload = Bytes.indexOf(Arrays.copyOfRange(bytes, trieStart(bytes), bytes.length), liveness) + trieStart(bytes);
        assertTrue(payload >= trieStart(bytes));
        assertEquals(-1, Bytes.indexOf(Arrays.copyOfRange(bytes, payload + 1, bytes.length), liveness));
        bytes[payload + 2] = 1;

        assertCorruptionRejected(bytes, "Empty liveness under the tag of a non-empty one");
    }

    /**
     * The flags after the key say whether the update is empty, which an update that counts a row or a tombstone is
     * not.
     */
    @Test
    public void testUpdateFlaggedEmptyThatCountsRowsIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11))));
        // The key, key0, is written after its length, and the flags follow it.
        int flags = 5;
        assertEquals(0, bytes[flags]);

        byte[] corrupt = bytes.clone();
        corrupt[flags] = 1;
        assertDeserializationRejected(corrupt, "Partition update flagged as empty counts rows=1, tombstones=0");
    }

    private void assertDeserializationRejected(byte[] bytes, String expectedMessage)
    {
        IOException e = assertThrows(IOException.class, () -> deserialize(bytes));
        assertEquals(expectedMessage, e.getMessage());
    }

    /**
     * As {@link Cell.Serializer} and the BTree encoding do, the reader ignores the bits of a cell's flags and of an
     * update's flags that it does not know, so that a flag that adds no field can be added without a new messaging
     * version.
     */
    @Test
    public void testUnknownFlagsAreIgnored() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).ttl(60).row(1).add("v", 11)));
        byte[] bytes = serialize(update);

        // The update has no deletion branch, so the trie starts with its first live payload, the cell: its tag, its
        // flags, the deltas of its timestamp, local deletion time and TTL from the update's smallest ones, and its value.
        int payload = trieStart(bytes);
        assertArrayEquals(new byte[]{ 9, 2, 0, 0, 0, 0, 0, 0, 11 }, Arrays.copyOfRange(bytes, payload, payload + 9));
        for (int flag = 0x04; flag <= 0x80; flag <<= 1)
        {
            byte[] withFlag = bytes.clone();
            withFlag[payload + 1] |= (byte) flag;
            assertEquals(update, deserialize(withFlag));
        }

        TriePartitionUpdate empty = TriePartitionUpdate.asTrieUpdate(PartitionUpdate.emptyUpdate(currentTableMetadata(), update.partitionKey()));
        for (int flag = 0x02; flag <= 0x80; flag <<= 1)
        {
            assertUpdateFlagIgnored(update, flag, false);
            assertUpdateFlagIgnored(empty, flag, true);
        }
    }

    /** With the flag set as well, the update's bytes still say whether it is empty, and read back as the update. */
    private void assertUpdateFlagIgnored(TriePartitionUpdate update, int flag, boolean isEmpty) throws IOException
    {
        byte[] bytes = ByteBufferUtil.getArray(PartitionUpdate.toBytes(update, VERSION));
        // The table id and the format byte come before the key, key0 after its length, and the flags follow it.
        int flags = update.metadata().id.serializedSize() + 1 + 5;
        assertEquals(isEmpty ? 1 : 0, bytes[flags]);
        bytes[flags] |= (byte) flag;

        assertEquals(isEmpty, PartitionUpdate.PartitionUpdateSerializer.isEmpty(ByteBuffer.wrap(bytes), VERSION, DeserializationHelper.Flag.LOCAL, update.partitionKey()));
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            assertEquals(update, PartitionUpdate.serializer.deserialize(in, VERSION, DeserializationHelper.Flag.LOCAL));
        }
    }

    /**
     * A deletion kind is written as its code, and one past the last code is corrupt.
     */
    @Test
    public void testInvalidDeletionKindIsRejected() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate update = viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete()));
        byte[] bytes = serialize(update);

        // The row deletion's first marker, as in testPayloadNotReadToItsEndIsRejected: its left side's kind is ROW.
        int marker = trieStart(bytes);
        assertArrayEquals(new byte[]{ 7, 1, 0, 0, 2, 0, 0, 1 }, Arrays.copyOfRange(bytes, marker, marker + 8));
        bytes[marker + 4] = 4;

        assertCorruptionRejected(bytes, "Invalid deletion kind code: 4");
    }

    /** Where the trie starts in the bytes written for an update, the trie being written last. */
    private int trieStart(byte[] bytes) throws IOException
    {
        TriePartitionUpdate read = deserialize(bytes);
        assertTrue(isReadInPlace(read));
        return bytes.length - (int) ((OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker>) TriePartitionUpdate.asMergableTrieWithoutPartitionPrefix(read)).sizeInBytes();
    }

    private void assertCorruptionRejected(byte[] bytes, String expectedMessage)
    {
        IOException e = assertThrows(IOException.class, () -> deserialize(bytes));
        assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
    }

    /** The bytes written for an update, with its trie replaced by the given bytes. */
    private byte[] withTrie(byte[] bytes, byte[] trie) throws IOException
    {
        int trieStart = trieStart(bytes);
        int lengthStart = trieStart - TypeSizes.sizeofUnsignedVInt(bytes.length - trieStart);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.write(bytes, 0, lengthStart);
            out.writeUnsignedVInt32(trie.length);
            out.write(trie);
            return out.toByteArray();
        }
    }

    /**
     * Rejects a trie whose prefix nodes, the nodes that give the content of a node with children, are each followed
     * by another prefix node rather than by the node of their children.
     */
    @Test
    public void testChainedPrefixNodesAreRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11))));

        // Each prefix node holds a partition marker, 06 of length 01, and has a child (code F5).
        byte[] trie = new byte[3 * 20_000];
        for (int i = 0; i < trie.length; i += 3)
        {
            trie[i] = 6;
            trie[i + 1] = 1;
            trie[i + 2] = (byte) 0xF5;
        }
        assertCorruptionRejected(withTrie(bytes, trie), "prefix node followed by node code 245");
    }

    /**
     * Rejects, without walking all its paths, a trie whose nodes each point to the same child twice, so that the
     * number of paths, each of them a valid row, doubles with every node.
     */
    @Test
    public void testSharedChildrenAreRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c blob, v int, PRIMARY KEY(k, c))");
        byte[] bytes = serialize(build(builder -> builder.timestamp(2000).row(ByteBufferUtil.bytes(1)).add("v", 1)));

        try (DataOutputBuffer trie = new DataOutputBuffer())
        {
            // A row's liveness (tag 04, not expiring, timestamp delta 0) in a leaf of 3 bytes, under a chain of the
            // bytes that end a blob clustering, 00 38, written in reverse.
            trie.write(Hex.hexToBytes("04000003" + "380041"));
            // Sparse nodes with the children 01 and 02, whose pointers, the explicit one 00 and the implicit one, both
            // give the node before.
            for (int i = 0; i < 60; ++i)
                trie.write(Hex.hexToBytes("00020180"));
            // The separator that starts the clustering, 40, in a chain, and the root, with the partition marker.
            trie.write(Hex.hexToBytes("4040" + "0601f5"));

            byte[] crafted = withTrie(bytes, trie.toByteArray());
            withTimeLimit("deserialize", () -> assertCorruptionRejected(crafted, "takes more than"));
        }
    }

    /** Rejects a column index that reads back negative, as the index of a column this node does not have reads. */
    @Test
    public void testNegativeColumnIndexIsRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v int, PRIMARY KEY(k, c))");
        byte[] bytes = serialize(build(builder -> builder.timestamp(2000).row(1).add("v", 11)));

        // The index of the update's only column, 0, then the trie's length, in a byte.
        int trieStart = trieStart(bytes);
        assertEquals(bytes.length - trieStart, bytes[trieStart - 1]);
        int index = trieStart - 2;
        assertEquals(0, bytes[index]);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.write(bytes, 0, index);
            out.writeUnsignedVInt32(-1);
            out.write(bytes, index + 1, bytes.length - index - 1);
            assertDeserializationRejected(out.toByteArray(), "Invalid column index 4294967295");
        }
    }

    /** Rejects a trie with a cell where a row's liveness goes. */
    @Test
    public void testCellAtRowLivenessIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11))));

        // The row's liveness: its tag, not expiring, and the delta of its timestamp. Under the tag of a cell, the same
        // bytes are a cell with no flags, the same timestamp and an empty value.
        int trieStart = trieStart(bytes);
        int liveness = Bytes.indexOf(Arrays.copyOfRange(bytes, trieStart, bytes.length), new byte[]{ 4, 0, 0 }) + trieStart;
        assertTrue(liveness >= trieStart);
        bytes[liveness] = 9;

        assertCorruptionRejected(bytes, "Cell outside a row");
    }

    /** Rejects a trie whose deletion branch opens a range deletion and does not close it. */
    @Test
    public void testUnclosedDeletionRangeIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete())));

        // The deletion branch: in a leaf of 8 bytes, the marker that opens a range deletion (tag 07, no left side, a
        // right side with timestamp and local deletion time deltas 0 and the kind RANGE, no point deletion and no level
        // marker), under a chain of the inclusive start bound of clustering 5, 40 80000005 20, written in reverse. Then
        // the root: an empty slot for the branch's position, which is right before it, and the partition marker.
        byte[] trie = Hex.hexToBytes("070001000001000008" + "20050000804045" + "000601f6");

        assertCorruptionRejected(withTrie(bytes, trie), "not closed");
    }

    /** Rejects an update whose trie is empty, without the partition marker every update's trie has. */
    @Test
    public void testEmptyTrieIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("v", 11))));

        assertDeserializationRejected(withTrie(bytes, new byte[0]), "Partition update's trie without a partition marker at its root");
    }

    /** Rejects a trie with a cell of a complex column that is not under its column's marker. */
    @Test
    public void testComplexCellWithoutColumnMarkerIsRejected() throws Throwable
    {
        createRichTable();
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata column = metadata.getColumn(ByteBufferUtil.bytes("m"));
        CellPath path = CellPath.create(ByteBufferUtil.bytes("a"));
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> row = TrieBackedRow.newTrie();
        row.putRecursive(ByteComparable.EMPTY, LivenessInfo.EMPTY, (existing, update) -> update);
        row.putRecursive(v -> ByteSource.concat(TrieBackedRow.columnKey(metadata.regularAndStaticColumns().regulars, column),
                                                TrieBackedRow.cellPathKey(column, path, v)),
                         BufferCell.live(column, 2000, ByteBufferUtil.bytes("1"), path),
                         (existing, update) -> update);
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata,
                                                                              metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")),
                                                                              metadata.regularAndStaticColumns(),
                                                                              1);
        builder.add(TrieBackedRow.create(metadata, Clustering.make(ByteBufferUtil.bytes(1)), row));

        assertCorruptionRejected(serialize((TriePartitionUpdate) builder.build()), "without its column's marker");
    }

    /** Rejects a point deletion, which only the stage 3 trie partitions give, and which a row's deletion cannot merge with. */
    @Test
    public void testPointDeletionIsRejected() throws Throwable
    {
        createRichTable();
        assertCorruptionRejected(serialize(pointDeletionInsideRange()), "Point deletion");
    }

    /** Rejects a trie with a range deletion at a complex column's key, inside a row. */
    @Test
    public void testRangeDeletionInsideRowIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).delete("m"))));

        // The markers of the collection's deletion: tag 07, then the deletion on one side (present, timestamp and local
        // deletion time deltas 0, kind COLUMN) and none on the other, no point deletion and no level marker. Their
        // kinds made RANGE.
        int trieStart = trieStart(bytes);
        for (String marker : new String[]{ "0700010000030000", "0701000003000000" })
        {
            int at = Bytes.indexOf(Arrays.copyOfRange(bytes, trieStart, bytes.length), Hex.hexToBytes(marker)) + trieStart;
            assertTrue(at >= trieStart);
            int kind = marker.startsWith("070001") ? at + 5 : at + 4;
            assertEquals(3, bytes[kind]);
            bytes[kind] = 1;
        }

        assertCorruptionRejected(bytes, "of complex column m in a row deleted by");
    }

    /** Rejects a trie whose range deletion is closed at the end of a row inside it, rather than at a bound. */
    @Test
    public void testRangeClosedAtRowIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete())));

        try (DataOutputBuffer trie = new DataOutputBuffer())
        {
            // The deletion branch. The row at clustering 1 (key 40 80000001 38): a prefix node with no child whose
            // markers, written ascent first, are the row's end, from its ROW deletion to none, with a row level marker,
            // and its start, from a RANGE deletion to the ROW one, with a row level marker.
            trie.write(Hex.hexToBytes("070100000200000108" + "07010000010100000200010b" + "f6"));
            // The start bound of clustering 1 (40 80000001 20): a leaf opening the RANGE deletion.
            trie.write(Hex.hexToBytes("070001000001000008"));
            // A sparse node of two children, 20 and 38, with the explicit pointer 9 to the second, under a chain of
            // 40 80000001 written in reverse.
            trie.write(Hex.hexToBytes("09382080" + "010000804044"));
            // The root: an empty slot for the branch's position, right before it, and the partition marker.
            trie.write(Hex.hexToBytes("000601f6"));

            assertCorruptionRejected(withTrie(bytes, trie.toByteArray()), "that leaves the deletion");
        }
    }

    /**
     * Rejects a row level marker that starts a deletion of another kind than a row's, here a collection's, which the
     * readers of the row would take as the deletion of a column at the row's key.
     */
    @Test
    public void testRowDeletionOfAnotherKindIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete())));
        // The row's first marker: tag 07, no left side, a right side with timestamp and local deletion time deltas 0
        // and the kind ROW (02), no point deletion and a row level marker.
        setDeletionKind(bytes, "0700010000020001", 3);
        assertCorruptionRejected(bytes, "that starts a deletion of kind COLUMN");
    }

    /**
     * Rejects a row deletion whose markers lost their row level markers: a deletion outside a row, below the root, that
     * is not a range tombstone, which the readers of the row would take as the deletion of a column at the row's key.
     */
    @Test
    public void testRowDeletionWithoutRowLevelMarkersIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete())));
        // The row's markers, each ending with its row level marker: the one that starts the row's deletion and the one
        // that ends it.
        int trieStart = trieStart(bytes);
        for (String marker : new String[]{ "0700010000020001", "0701000002000001" })
        {
            int at = Bytes.indexOf(Arrays.copyOfRange(bytes, trieStart, bytes.length), Hex.hexToBytes(marker)) + trieStart;
            assertTrue(at >= trieStart);
            bytes[at + 7] = 0;
        }

        assertCorruptionRejected(bytes, "outside a row, at a key that is neither the root nor a range tombstone bound");
    }

    /** Rejects a row level marker that is not repeated on the return path of the row's key. */
    @Test
    public void testRowNotClosedAtItsKeyIsRejected() throws Throwable
    {
        createRichTable();
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(1999).nowInSec(1500).row(1).delete())));

        // The deletion branch: a range deletion R (timestamp delta 0, kind RANGE 01) opened at the inclusive start bound
        // of clustering 1 (40 80000001 20); the row at clustering 1 (40 80000001 38) whose row level marker goes from R
        // to the row's deletion D (timestamp delta 1, kind ROW 02) with no marker on the row's return path; and D,
        // labelled RANGE, ended at the inclusive end bound of clustering 2 (40 80000002 60).
        try (DataOutputBuffer trie = new DataOutputBuffer())
        {
            // The end bound: a leaf under the chain 60.
            trie.write(Hex.hexToBytes("0701010001000000" + "08" + "6040"));
            // The row, a leaf of 11 bytes, then the start bound, a leaf of 8 bytes, under a sparse node of the two,
            // 20 and 38, whose explicit pointer 9 skips the start bound's leaf.
            trie.write(Hex.hexToBytes("0701000001010100020001" + "0b"));
            trie.write(Hex.hexToBytes("0700010000010000" + "08"));
            trie.write(Hex.hexToBytes("09382080"));
            // A sparse node of clusterings 1 and 2, whose explicit pointer 0x19 skips the 25 bytes of the node of 1,
            // under the chain of 40 800000 written in reverse, and the root.
            trie.write(Hex.hexToBytes("19020180" + "0000804043" + "000601f6"));

            assertCorruptionRejected(withTrie(bytes, trie.toByteArray()), "Row level marker without one on the return path of its key");
        }
    }

    /** A deleted collection cell with the local deletion time that marks it invalid is reported as an invalid deletion. */
    @Test
    public void testInvalidDeletionTimeOfCollectionCellIsReported() throws Throwable
    {
        createRichTable();
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata column = metadata.getColumn(ByteBufferUtil.bytes("m"));
        Row.Builder row = BTreeRow.unsortedBuilder();
        row.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        row.addCell(BufferCell.tombstone(column, 2000, Cell.INVALID_DELETION_TIME, CellPath.create(ByteBufferUtil.bytes("a"))));
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata,
                                                                              metadata.partitioner.decorateKey(ByteBufferUtil.bytes("key0")),
                                                                              metadata.regularAndStaticColumns(),
                                                                              1);
        builder.add(row.build());

        TriePartitionUpdate read = deserialize(serialize((TriePartitionUpdate) builder.build()));
        assertTrue(read.getRow(Clustering.make(ByteBufferUtil.bytes(1))).getComplexColumnData(column).hasInvalidDeletions());
    }

    /** Sets the kind of the right side of the only marker of the given bytes in the trie of an update. */
    private void setDeletionKind(byte[] bytes, String marker, int kind) throws IOException
    {
        int trieStart = trieStart(bytes);
        int at = Bytes.indexOf(Arrays.copyOfRange(bytes, trieStart, bytes.length), Hex.hexToBytes(marker)) + trieStart;
        assertTrue(at >= trieStart);
        bytes[at + 5] = (byte) kind;
    }

    /** Rejects a counter cell whose context's header does not fit in it. */
    @Test
    public void testCounterContextWithoutRoomForItsHeaderIsRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, cnt counter, PRIMARY KEY(k, c))");
        ByteBuffer context = CounterContext.instance().createGlobal(CounterId.generate(), 1L, 1L);
        byte[] bytes = serialize(viaBTree(build(builder -> builder.timestamp(2000).nowInSec(1500).row(1).add("cnt", context))));

        // The context's first two bytes count the shards its header lists; a negative count asks for its local shards
        // to be cleared.
        int at = Bytes.indexOf(bytes, ByteBufferUtil.getArray(context));
        assertTrue(at > 0);
        bytes[at] = (byte) 0x80;
        bytes[at + 1] = 1;

        assertDeserializationRejected(bytes, "Counter context of " + context.remaining() + " bytes too short for its header");
    }

    /**
     * Rows whose clusterings differ only in their last byte, one for each of its values, and whose sizes put them under
     * a bitmap node with a child for every transition.
     */
    @Test
    public void testRowForEveryLastClusteringByte() throws Throwable
    {
        createTable("CREATE TABLE %s (k text, c int, v blob, PRIMARY KEY(k, c))");
        TriePartitionUpdate update = build(builder -> {
            builder.timestamp(2000);
            for (int c = 0; c < 256; ++c)
                builder.row(c).add("v", ByteBuffer.allocate(242));
        });

        assertEquals(update, deserialize(serialize(update)));
    }

    /**
     * Reads of a partition read in place that stop before the end of what they walk give back the cursors they take:
     * over a file, each holds a buffer until it is closed.
     */
    @Test
    public void testReadsThatStopEarlyReleaseTheirCursors() throws Throwable
    {
        createRichTable();
        TriePartitionUpdate read = deserialize(serialize(build(builder -> {
            builder.timestamp(2000).nowInSec(1500);
            builder.row(1).noPrimaryKeyLivenessInfo().add("v", 11).appendAll("m", ImmutableMap.of("a", "1", "b", "2"));
            builder.row(2).delete("m");
            builder.row(3).add("v", 33);
        })));
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> trie =
            (OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker>) TriePartitionUpdate.asMergableTrieWithoutPartitionPrefix(read);
        TrieUtil.CountingRebuffererFactory factory = new TrieUtil.CountingRebuffererFactory(trie.rebuffererFactory());
        // No row or tombstone counted, so that isEmpty looks for deletions.
        TrieBackedPartition partition = new TrieBackedPartition(read.partitionKey(), read.columns(), read.stats(), 0, 0,
                                                                TrieUtil.readThrough(trie, factory), read.metadata());
        ColumnMetadata m = currentTableMetadata().getColumn(ByteBufferUtil.bytes("m"));

        Map<String, Runnable> reads = new LinkedHashMap<>();
        reads.put("isEmpty", partition::isEmpty);
        reads.put("lastRow", partition::lastRow);
        reads.put("unfilteredIterator closed after its first row", () -> {
            try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
            {
                iterator.next();
            }
        });
        reads.put("row isEmpty", () -> partition.getRow(Clustering.make(ByteBufferUtil.bytes(1))).isEmpty());
        reads.put("row isEmptyAfterDeletion", () -> partition.getRow(Clustering.make(ByteBufferUtil.bytes(1))).isEmptyAfterDeletion());
        reads.put("row getComplexColumnData", () -> partition.getRow(Clustering.make(ByteBufferUtil.bytes(1))).getComplexColumnData(m));
        reads.put("complex column getCellByIndex", () -> partition.getRow(Clustering.make(ByteBufferUtil.bytes(1))).getComplexColumnData(m).getCellByIndex(0));
        reads.put("row hasComplexDeletion", () -> partition.getRow(Clustering.make(ByteBufferUtil.bytes(2))).hasComplexDeletion());

        List<String> leaking = new ArrayList<>();
        for (Map.Entry<String, Runnable> r : reads.entrySet())
        {
            int before = factory.outstanding;
            r.getValue().run();
            if (factory.outstanding != before)
                leaking.add(r.getKey() + " (" + (factory.outstanding - before) + ")");
        }
        assertEquals("Reads leaving rebufferers outstanding", new ArrayList<>(), leaking);
    }
}
