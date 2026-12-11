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

package org.apache.cassandra.utils.redaction;

import java.nio.ByteBuffer;
import java.util.Arrays;

import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.AbstractBTreePartition;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.ArtificialBoundMarker;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.virtual.VirtualMutation;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.utils.CellWithSource;
import org.apache.cassandra.index.sai.utils.RowWithSource;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.assertj.core.api.Assertions;

/**
 * Tests for the {@code toString} methods that can redact the user data they print.
 */
public class RedactionTest
{
    private static final String SECRET = "secret";

    private static TableMetadata metadata;
    private static ColumnMetadata v;
    private static ColumnMetadata m;
    private static ColumnMetadata counter;

    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.daemonInitialization();

        metadata = TableMetadata.builder("ks", "t")
                                .partitioner(Murmur3Partitioner.instance)
                                .addPartitionKeyColumn("pk", UTF8Type.instance)
                                .addClusteringColumn("ck", UTF8Type.instance)
                                .addStaticColumn("s", UTF8Type.instance)
                                .addRegularColumn("v", UTF8Type.instance)
                                .addRegularColumn("m", MapType.getInstance(UTF8Type.instance, UTF8Type.instance, true))
                                .build();
        v = metadata.getColumn(ByteBufferUtil.bytes("v"));
        m = metadata.getColumn(ByteBufferUtil.bytes("m"));

        TableMetadata counterMetadata = TableMetadata.builder("ks", "c")
                                                     .partitioner(Murmur3Partitioner.instance)
                                                     .addPartitionKeyColumn("pk", UTF8Type.instance)
                                                     .addRegularColumn("c", CounterColumnType.instance)
                                                     .build();
        counter = counterMetadata.getColumn(ByteBufferUtil.bytes("c"));
    }

    private static ByteBuffer secret(String suffix)
    {
        return ByteBufferUtil.bytes(SECRET + '_' + suffix);
    }

    private static void assertRedacted(String string)
    {
        Assertions.assertThat(string).doesNotContain(SECRET);
    }

    private static void assertNotRedacted(String string, String... expected)
    {
        Assertions.assertThat(string).contains(expected);
    }

    private static Clustering<ByteBuffer> clustering()
    {
        return Clustering.make(secret("ck"));
    }

    private static PartitionUpdate update()
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, "secret_pk");
        builder.row().add("s", "secret_s");
        builder.row("secret_ck")
               .add("v", "secret_v")
               .add("m", ImmutableMap.of("secret_mk", "secret_mv"));
        return builder.build();
    }

    private static RangeTombstone rangeTombstone()
    {
        Slice slice = Slice.make(Clustering.make(secret("rt_start")), Clustering.make(secret("rt_end")));
        return new RangeTombstone(slice, DeletionTime.build(1, 10));
    }

    @Test
    public void testAbstractType()
    {
        ByteBuffer text = secret("text");
        ByteBuffer bigText = ByteBuffer.allocate(101);
        ByteBuffer integer = ByteBufferUtil.bytes(123456789);

        // buffers
        Assertions.assertThat(UTF8Type.instance.getString(text, ByteBufferAccessor.instance, Redaction.NONE)).isEqualTo("secret_text");
        Assertions.assertThat(UTF8Type.instance.getString(text, ByteBufferAccessor.instance, Redaction.REDACT)).isEqualTo("?");
        Assertions.assertThat(UTF8Type.instance.getString(bigText, ByteBufferAccessor.instance, Redaction.REDACT)).isEqualTo("?[>100B]");

        // fixed-length types don't get size hints
        Assertions.assertThat(Int32Type.instance.getString(integer, ByteBufferAccessor.instance, Redaction.NONE)).isEqualTo("123456789");
        Assertions.assertThat(Int32Type.instance.getString(integer, ByteBufferAccessor.instance, Redaction.REDACT)).isEqualTo("?");

        // arrays
        byte[] bytes = ByteBufferUtil.getArray(text);
        Assertions.assertThat(UTF8Type.instance.getString(bytes, ByteArrayAccessor.instance, Redaction.NONE)).isEqualTo("secret_text");
        Assertions.assertThat(UTF8Type.instance.getString(bytes, ByteArrayAccessor.instance, Redaction.REDACT)).isEqualTo("?");

        // nulls
        Assertions.assertThat(UTF8Type.instance.getString(null, ByteBufferAccessor.instance, Redaction.REDACT)).isEqualTo("?");
    }

    @Test
    public void testClustering()
    {
        Clustering<ByteBuffer> clustering = clustering();
        Assertions.assertThat(clustering.toString(metadata)).isEqualTo("ck=?");
        Assertions.assertThat(clustering.toString(metadata, Redaction.NONE)).isEqualTo("ck=secret_ck");
        Assertions.assertThat(clustering.toString(metadata, Redaction.REDACT)).isEqualTo("ck=?");

        // arrays
        Clustering<byte[]> arrayClustering = ByteArrayAccessor.factory.clustering(ByteBufferUtil.getArray(secret("ck")));
        Assertions.assertThat(arrayClustering.toString(metadata)).isEqualTo("ck=?");
        Assertions.assertThat(arrayClustering.toString(metadata, Redaction.REDACT)).isEqualTo("ck=?");

        // special clusterings don't have values
        for (Redaction redaction : Redaction.values())
        {
            Assertions.assertThat(Clustering.STATIC_CLUSTERING.toString(metadata, redaction)).isEqualTo("STATIC");
            Assertions.assertThat(Clustering.EMPTY.toString(metadata, redaction)).isEqualTo("EMPTY");
            Assertions.assertThat(ByteArrayAccessor.factory.clustering().toString(metadata, redaction)).isEqualTo("EMPTY");
        }
    }

    @Test
    public void testClusteringBound()
    {
        ClusteringBound<ByteBuffer> bound = ClusteringBound.inclusiveStartOf(clustering());
        String expectedNotRedacted = "INCL_START_BOUND(secret_ck)";
        String expectedRedacted = "INCL_START_BOUND(?)";

        Assertions.assertThat(bound.toString(metadata)).isEqualTo(expectedRedacted);
        Assertions.assertThat(bound.toString(metadata, Redaction.NONE)).isEqualTo(expectedNotRedacted);
        Assertions.assertThat(bound.toString(metadata, Redaction.REDACT)).isEqualTo(expectedRedacted);
        Assertions.assertThat(bound.toString(metadata.comparator, Redaction.NONE)).isEqualTo(expectedNotRedacted);
        Assertions.assertThat(bound.toString(metadata.comparator, Redaction.REDACT)).isEqualTo(expectedRedacted);
    }

    @Test
    public void testSlice()
    {
        Slice slice = Slice.make(Clustering.make(secret("start")), Clustering.make(secret("end")));
        Assertions.assertThat(slice.toString(metadata.comparator, Redaction.NONE)).isEqualTo("[secret_start, secret_end]");
        Assertions.assertThat(slice.toString(metadata.comparator, Redaction.REDACT)).isEqualTo("[?, ?]");

        // special slice with no values
        for (Redaction redaction : Redaction.values())
            Assertions.assertThat(Slice.ALL.toString(metadata.comparator, redaction)).isEqualTo("ALL");

        // clustering prefix values
        Clustering<ByteBuffer> clustering = clustering();
        Assertions.assertThat(clustering.stringAt(0, metadata.comparator, Redaction.NONE)).isEqualTo("secret_ck");
        Assertions.assertThat(clustering.stringAt(0, metadata.comparator, Redaction.REDACT)).isEqualTo("?");
    }

    @Test
    public void testRangeTombstone()
    {
        RangeTombstone rt = rangeTombstone();
        String deletion = "deletedAt=1, localDeletion=10";

        Assertions.assertThat(rt.toString(metadata.comparator, Redaction.NONE)).isEqualTo("[secret_rt_start, secret_rt_end]@" + deletion);
        Assertions.assertThat(rt.toString(metadata.comparator, Redaction.REDACT)).isEqualTo("[?, ?]@" + deletion);
    }

    @Test
    public void testDeletionInfo()
    {
        MutableDeletionInfo deletionInfo = new MutableDeletionInfo(DeletionTime.build(5, 50));
        deletionInfo.add(rangeTombstone(), metadata.comparator);

        assertNotRedacted(deletionInfo.toString(Redaction.NONE), "secret_rt_start", "secret_rt_end");
        Assertions.assertThat(deletionInfo.toString(Redaction.REDACT)).contains("[?, ?]");
        assertRedacted(deletionInfo.toString(Redaction.REDACT));

        // by default, it's redacted
        Assertions.assertThat(deletionInfo.toString()).isEqualTo(deletionInfo.toString(Redaction.REDACT));

        // no ranges, no values
        MutableDeletionInfo noRanges = new MutableDeletionInfo(DeletionTime.build(5, 50));
        Assertions.assertThat(noRanges.toString(Redaction.NONE)).isEqualTo(noRanges.toString(Redaction.REDACT));
    }

    @Test
    public void testCell()
    {
        // simple cell
        Cell<?> cell = BufferCell.live(v, 1, secret("v"));
        Assertions.assertThat(cell.toString()).isEqualTo("[v=? ts=1]");
        Assertions.assertThat(cell.toString(Redaction.NONE)).isEqualTo("[v=secret_v ts=1]");
        Assertions.assertThat(cell.toString(Redaction.REDACT)).isEqualTo("[v=? ts=1]");
        Assertions.assertThat(Cells.valueString(cell, Redaction.NONE)).isEqualTo("secret_v");
        Assertions.assertThat(Cells.valueString(cell, Redaction.REDACT)).isEqualTo("?");
        Assertions.assertThat(Cells.valueString(cell, UTF8Type.instance, Redaction.NONE)).isEqualTo("secret_v");
        Assertions.assertThat(Cells.valueString(cell, UTF8Type.instance, Redaction.REDACT)).isEqualTo("?");

        // expiring cell
        cell = BufferCell.expiring(v, 1, 100, 10, secret("v"));
        assertNotRedacted(cell.toString(Redaction.NONE), "secret_v", "ttl=100");
        Assertions.assertThat(cell.toString(Redaction.REDACT)).startsWith("[v=? ").contains("ttl=100");

        // tombstone
        cell = BufferCell.tombstone(v, 1, 10);
        Assertions.assertThat(cell.toString(Redaction.NONE)).isEqualTo(cell.toString(Redaction.REDACT)).contains("<tombstone>");

        // value that is not valid for its type
        cell = BufferCell.live(v, 1, ByteBuffer.wrap(new byte[]{ (byte) 0xff, (byte) 0xfe, (byte) 0xfd }));
        assertNotRedacted(cell.toString(Redaction.NONE), "0xfffefd");
        Assertions.assertThat(cell.toString(Redaction.REDACT)).startsWith("[v=? ").doesNotContain("0xfffefd");

        // collection cell
        cell = BufferCell.live(m, 1, secret("mv"), CellPath.create(secret("mk")));
        Assertions.assertThat(cell.toString()).isEqualTo("[m[?]=? ts=1]");
        Assertions.assertThat(cell.toString(Redaction.NONE)).isEqualTo("[m[secret_mk]=secret_mv ts=1]");
        Assertions.assertThat(cell.toString(Redaction.REDACT)).isEqualTo("[m[?]=? ts=1]");

        // collection tombstone
        cell = BufferCell.tombstone(m, 1, 10, CellPath.create(secret("mk")));
        assertNotRedacted(cell.toString(Redaction.NONE), "secret_mk", "<tombstone>");
        Assertions.assertThat(cell.toString(Redaction.REDACT)).isEqualTo("[m[?]=<tombstone> ts=1 ldt=10]");

        // counter cell
        cell = BufferCell.live(counter, 1, CounterContext.instance().createLocal(424242));
        Assertions.assertThat(cell.toString()).isEqualTo("[c=? ts=1]");
        Assertions.assertThat(cell.toString(Redaction.NONE)).isEqualTo("[c=424242 ts=1]");
        Assertions.assertThat(cell.toString(Redaction.REDACT)).isEqualTo("[c=? ts=1]");
    }

    @Test
    public void testCellWithSource()
    {
        Cell<ByteBuffer> cell = BufferCell.live(v, 1, secret("v"));
        Cell<ByteBuffer> cellWithSource = new CellWithSource<>(cell, new SequenceBasedSSTableId(1));
        Assertions.assertThat(cellWithSource.toString(Redaction.NONE)).isEqualTo(cell.toString(Redaction.NONE));
        Assertions.assertThat(cellWithSource.toString(Redaction.REDACT)).isEqualTo(cell.toString(Redaction.REDACT));
        assertRedacted(cellWithSource.toString(Redaction.REDACT));
    }

    @Test
    public void testRow()
    {
        Row row = update().getRow(clustering());
        Assertions.assertThat(row).isNotNull();

        // the overloads without explicit redaction are redacted by default
        assertRedacted(row.toString(metadata));
        assertRedacted(row.toString(metadata, false));
        assertRedacted(row.toString(metadata, true));
        assertRedacted(row.toString(metadata, true, true));
        assertNotRedacted(row.toString(metadata, true, true, Redaction.NONE), "secret_ck", "secret_v", "secret_mk", "secret_mv");

        for (boolean includeClusteringKeys : new boolean[]{ true, false })
        {
            for (boolean fullDetails : new boolean[]{ true, false })
            {
                String redacted = row.toString(metadata, includeClusteringKeys, fullDetails, Redaction.REDACT);
                assertRedacted(redacted);
                Assertions.assertThat(redacted).contains("v=?", fullDetails ? "m[?]=?" : "{? -> ?}");
                if (includeClusteringKeys)
                    Assertions.assertThat(redacted).contains("ck=?");
            }
        }

        // static row
        Row staticRow = update().staticRow();
        assertNotRedacted(staticRow.toString(metadata, true, true, Redaction.NONE), "secret_s");
        assertRedacted(staticRow.toString(metadata, true, true, Redaction.REDACT));
    }

    @Test
    public void testRowWithSource()
    {
        Row row = update().getRow(clustering());
        Assertions.assertThat(row).isNotNull();

        Row rowWithSource = new RowWithSource(row, new SequenceBasedSSTableId(1));

        Assertions.assertThat(rowWithSource.toString(metadata)).isEqualTo(row.toString(metadata));
        Assertions.assertThat(rowWithSource.toString(metadata, true)).isEqualTo(row.toString(metadata, true));
        Assertions.assertThat(rowWithSource.toString(metadata, true, true)).isEqualTo(row.toString(metadata, true, true));
        for (Redaction redaction : Redaction.values())
            Assertions.assertThat(rowWithSource.toString(metadata, true, true, redaction)).isEqualTo(row.toString(metadata, true, true, redaction));
        assertRedacted(rowWithSource.toString(metadata, true, true, Redaction.REDACT));
    }

    @Test
    public void testRangeTombstoneMarkers()
    {
        DeletionTime deletion = DeletionTime.build(1, 10);

        Unfiltered open = RangeTombstoneBoundMarker.inclusiveOpen(false, clustering(), deletion);
        Assertions.assertThat(open.toString(metadata)).isEqualTo("Marker INCL_START_BOUND(?)@1/10");
        Assertions.assertThat(open.toString(metadata, true)).isEqualTo("Marker INCL_START_BOUND(?)@1/10");
        Assertions.assertThat(open.toString(metadata, true, true)).isEqualTo("Marker INCL_START_BOUND(?)@1/10");
        Assertions.assertThat(open.toString(metadata, true, true, Redaction.NONE)).isEqualTo("Marker INCL_START_BOUND(secret_ck)@1/10");
        Assertions.assertThat(open.toString(metadata, true, true, Redaction.REDACT)).isEqualTo("Marker INCL_START_BOUND(?)@1/10");

        Unfiltered boundary = RangeTombstoneBoundaryMarker.exclusiveCloseInclusiveOpen(false, clustering(), deletion, DeletionTime.build(2, 20));
        assertRedacted(boundary.toString(metadata));
        assertNotRedacted(boundary.toString(metadata, true, true, Redaction.NONE), "secret_ck");
        Assertions.assertThat(boundary.toString(metadata, true, true, Redaction.REDACT)).contains("(?)");
        assertRedacted(boundary.toString(metadata, true, true, Redaction.REDACT));

        Unfiltered artificial = new ArtificialBoundMarker(ClusteringBound.inclusiveStartOf(clustering()).artificialLowerBound(false));
        Assertions.assertThat(artificial.toString(metadata)).isEqualTo("LowerBoundMarker SSTABLE_LOWER_BOUND(?)");
        Assertions.assertThat(artificial.toString(metadata, true, true, Redaction.NONE)).isEqualTo("LowerBoundMarker SSTABLE_LOWER_BOUND(secret_ck)");
        Assertions.assertThat(artificial.toString(metadata, true, true, Redaction.REDACT)).isEqualTo("LowerBoundMarker SSTABLE_LOWER_BOUND(?)");
    }

    @Test
    public void testPartition()
    {
        PartitionUpdate update = update();
        String[] secrets = { "secret_pk", "secret_ck", "secret_s", "secret_v", "secret_mk", "secret_mv" };

        // update, whose implementation depends on the configuration
        checkPartition(update, secrets);

        // immutable BTree partition
        ImmutableBTreePartition btreePartition = ImmutableBTreePartition.create(update.unfilteredIterator());
        checkPartition(btreePartition, secrets);
        Assertions.assertThat(btreePartition.toString(Redaction.REDACT)).isEqualTo(btreePartition.toString());

        // trie-backed partition, that doesn't have an overload with redaction
        TrieBackedPartition triePartition = TrieBackedPartition.fromIterator(update.unfilteredIterator());
        assertRedacted(triePartition.toString());
        assertRedacted(Partition.toString(triePartition, Redaction.REDACT));
        assertRedacted(triePartition.toString(Redaction.REDACT));
        assertNotRedacted(triePartition.toString(Redaction.NONE), secrets);
        assertNotRedacted(Partition.toString(triePartition, Redaction.NONE), secrets);
    }

    private static void checkPartition(Partition partition, String... secrets)
    {
        // by default, the partition is redacted
        String redacted = partition.toString();
        assertRedacted(redacted);
        Assertions.assertThat(redacted).contains("key=?", "ck=?", "v=?", "m[?]=?");

        if (partition instanceof AbstractBTreePartition)
            Assertions.assertThat(partition.toString(Redaction.REDACT)).isEqualTo(redacted);
        Assertions.assertThat(Partition.toString(partition, Redaction.REDACT)).isEqualTo(redacted);
        assertRedacted(Partition.toString(partition, true, Redaction.REDACT));
        assertRedacted(Partition.toString(partition, false, Redaction.REDACT));

        // with no redaction, we get the user data
        if (partition instanceof AbstractBTreePartition)
            assertNotRedacted(partition.toString(Redaction.NONE), secrets);
        assertNotRedacted(Partition.toString(partition, Redaction.NONE), secrets);
        assertNotRedacted(Partition.toString(partition, true, Redaction.NONE), secrets);
        assertNotRedacted(Partition.toString(partition, false, Redaction.NONE), secrets);

        // full details are only included when requested
        Assertions.assertThat(Partition.toString(partition, true, Redaction.NONE))
                  .contains("ts=")
                  .isNotEqualTo(Partition.toString(partition, false, Redaction.NONE));
    }

    @Test
    public void testCommit()
    {
        Commit commit = new Commit(Ballot.atUnixMicrosWithLsb(1, 1, Ballot.Flag.NONE), update());
        assertRedacted(commit.toString());
        assertRedacted(Commit.Proposal.of(commit.ballot, commit.update).toString());
        Assertions.assertThat(Commit.Proposal.of(commit.ballot, commit.update).toString()).startsWith("Proposal(").contains("key=?");
    }

    /**
     * The message of the exception is written to the server logs, so it should not include user data.
     */
    @Test
    public void testTombstoneOverwhelmingException()
    {
        DecoratedKey key = metadata.partitioner.decorateKey(secret("pk"));
        TombstoneOverwhelmingException e = new TombstoneOverwhelmingException(1000, "SELECT * FROM ks.t WHERE pk = ?",
                                                                              metadata, key, clustering());
        assertRedacted(e.getMessage());
        Assertions.assertThat(e.getMessage()).contains("Scanned over 1000 tombstones during query 'SELECT * FROM ks.t WHERE pk = ?'",
                                                       "partion key was ((?), ?))");
    }

    @Test
    public void testDecoratedKey()
    {
        DecoratedKey key = metadata.partitioner.decorateKey(secret("pk"));
        assertRedacted(key.toString());
        Assertions.assertThat(key.toString()).isEqualTo(key.toString(Redaction.REDACT));
        Assertions.assertThat(key.toString(Redaction.REDACT)).isEqualTo("DecoratedKey(?, ?)");
        Assertions.assertThat(key.toString()).doesNotContain(key.getToken().toString());
        assertNotRedacted(key.toString(Redaction.NONE), ByteBufferUtil.bytesToHex(secret("pk")));
        Assertions.assertThat(key.toString(Redaction.NONE)).contains(key.getToken().toString());
    }

    @Test
    public void testMutation()
    {
        PartitionUpdate update = update();
        Mutation mutation = new Mutation(update);
        String[] secrets = { "secret_ck", "secret_s", "secret_v", "secret_mk", "secret_mv" };
        String hexKey = ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes("secret_pk"));

        // by default, the mutation is redacted, both deeply and shallowly
        String redacted = mutation.toString();
        assertRedacted(redacted);
        Assertions.assertThat(redacted).doesNotContain(hexKey)
                  .startsWith("Mutation(keyspace='ks', key='?', modifications=[")
                  .contains("key=?", "ck=?", "v=?", "m[?]=?");
        Assertions.assertThat(mutation.toString(Redaction.REDACT)).isEqualTo(redacted);
        Assertions.assertThat(mutation.toString(Redaction.REDACT, false)).isEqualTo(redacted);

        String redactedShallow = mutation.toString(Redaction.REDACT, true);
        assertRedacted(redactedShallow);
        Assertions.assertThat(redactedShallow).doesNotContain(hexKey);
        Assertions.assertThat(mutation.toString(Redaction.REDACT, true)).isEqualTo(redactedShallow);

        // with no redaction, we get the user data
        String clear = mutation.toString(Redaction.NONE);
        assertNotRedacted(clear, secrets);
        Assertions.assertThat(clear).startsWith("Mutation(keyspace='ks', key='" + hexKey + "', modifications=[")
                  .contains("secret_pk");
        Assertions.assertThat(mutation.toString(Redaction.NONE, false)).isEqualTo(clear);

        // shallow representations don't include the modifications, but they do include the key
        String clearShallow = mutation.toString(Redaction.NONE, true);
        Assertions.assertThat(clearShallow).contains("key='" + hexKey + "'")
                  .doesNotContain(secrets)
                  .isNotEqualTo(clear);

        // mutations with several tables
        TableMetadata other = TableMetadata.builder("ks", "other")
                                           .partitioner(Murmur3Partitioner.instance)
                                           .addPartitionKeyColumn("pk", UTF8Type.instance)
                                           .addRegularColumn("v", UTF8Type.instance)
                                           .build();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(other, "secret_pk");
        builder.row().add("v", "secret_other");
        Mutation merged = Mutation.merge(Arrays.asList(mutation, new Mutation(builder.build())));
        assertRedacted(merged.toString());
        assertNotRedacted(merged.toString(Redaction.NONE), "secret_v", "secret_other");
    }

    @Test
    public void testCounterMutation()
    {
        Mutation mutation = new Mutation(update());
        CounterMutation counterMutation = new CounterMutation(mutation, ConsistencyLevel.ONE);
        String hexKey = ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes("secret_pk"));

        String redacted = counterMutation.toString();
        assertRedacted(redacted);
        Assertions.assertThat(redacted).doesNotContain(hexKey).startsWith("CounterMutation(Mutation(keyspace='ks', key='?'");
        Assertions.assertThat(counterMutation.toString(Redaction.REDACT)).isEqualTo(redacted);
        assertRedacted(counterMutation.toString(Redaction.REDACT, true));

        assertNotRedacted(counterMutation.toString(Redaction.NONE), "secret_ck", "secret_v", hexKey);
        Assertions.assertThat(counterMutation.toString(Redaction.NONE, true)).contains(hexKey).doesNotContain("secret_v");
    }

    @Test
    public void testVirtualMutation()
    {
        VirtualMutation mutation = new VirtualMutation(update());
        String[] secrets = { "secret_ck", "secret_s", "secret_v", "secret_mk", "secret_mv" };
        String hexKey = ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes("secret_pk"));

        String redacted = mutation.toString();
        assertRedacted(redacted);
        Assertions.assertThat(redacted).doesNotContain(hexKey).contains("DecoratedKey(?, ?)", "ck=?");
        Assertions.assertThat(mutation.toString(Redaction.REDACT)).isEqualTo(redacted);
        assertRedacted(mutation.toString(Redaction.REDACT, true));

        assertNotRedacted(mutation.toString(Redaction.NONE), secrets);
        assertNotRedacted(mutation.toString(Redaction.NONE), hexKey);
        Assertions.assertThat(mutation.toString(Redaction.NONE, true)).contains(hexKey).doesNotContain(secrets);
    }

    @Test
    public void testSlices()
    {
        Slice slice = Slice.make(Clustering.make(secret("ck0")), Clustering.make(secret("ck1")));
        Slices slices = Slices.with(metadata.comparator, slice);
        assertRedacted(slices.toString());
        Assertions.assertThat(slices.toString()).isEqualTo(slices.toString(Redaction.REDACT));
        Assertions.assertThat(slices.toString(Redaction.REDACT)).isEqualTo("{[?, ?]}");
        assertNotRedacted(slices.toString(Redaction.NONE), "secret_ck0", "secret_ck1");
    }

    @Test
    public void testRowFilter()
    {
        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(v, Operator.EQ, secret("v"));
        RowFilter filter = builder.build();
        assertRedacted(filter.toString());
        Assertions.assertThat(filter.toString()).isEqualTo(filter.toString(Redaction.REDACT));
        Assertions.assertThat(filter.toString(Redaction.REDACT)).isEqualTo("v = ?");
        assertNotRedacted(filter.toString(Redaction.NONE), RowFilter.SimpleExpression.truncateValue("'secret_v'"));
    }

    @Test
    public void testDataRange()
    {
        DecoratedKey key = metadata.partitioner.decorateKey(secret("pk"));
        DataRange range = new DataRange(new Bounds<>(key, key), new ClusteringIndexSliceFilter(Slices.ALL, false));
        assertRedacted(range.toString(metadata));
        Assertions.assertThat(range.toString(metadata)).isEqualTo(range.toString(metadata, Redaction.REDACT));
        Assertions.assertThat(range.toString(metadata, Redaction.REDACT)).contains("range=[?, ?]");
        assertNotRedacted(range.toString(metadata, Redaction.NONE), "secret_pk");
    }

    @Test
    public void testReadCommand()
    {
        DecoratedKey key = metadata.partitioner.decorateKey(secret("pk"));
        SinglePartitionReadCommand single = SinglePartitionReadCommand.fullPartitionRead(metadata, 0, key);
        assertRedacted(single.toString());
        Assertions.assertThat(single.toString()).isEqualTo(single.toString(Redaction.REDACT));
        Assertions.assertThat(single.toString(Redaction.REDACT)).contains("key=?");
        assertNotRedacted(single.toString(Redaction.NONE), "secret_pk");

        PartitionRangeReadCommand range = PartitionRangeReadCommand.allDataRead(metadata, 0);
        assertRedacted(range.toString());
        Assertions.assertThat(range.toString()).isEqualTo(range.toString(Redaction.REDACT));
    }

    @Test
    public void testResultSet()
    {
        ColumnSpecification cs1 = new ColumnSpecification("ks", "t", new ColumnIdentifier("pk", true), UTF8Type.instance);
        ColumnSpecification cs2 = new ColumnSpecification("ks", "t", new ColumnIdentifier("v", true), UTF8Type.instance);
        ResultSet.ResultMetadata resultMetadata = new ResultSet.ResultMetadata(Arrays.asList(cs1, cs2));
        ResultSet rs = new ResultSet(resultMetadata);
        rs.addRow(Arrays.asList(secret("pk"), secret("v")));
        rs.addRow(Arrays.asList(secret("pk2"), null));

        // default is redacted
        assertRedacted(rs.toString());
        Assertions.assertThat(rs.toString()).isEqualTo(rs.toString(Redaction.REDACT));
        Assertions.assertThat(rs.toString(Redaction.REDACT)).contains(" | ? | ?\n", " | ? | null\n");

        // not redacted
        assertNotRedacted(rs.toString(Redaction.NONE), "secret_pk", "secret_v", "secret_pk2");
        Assertions.assertThat(rs.toString(Redaction.NONE)).contains(" | secret_pk | secret_v\n", " | secret_pk2 | null\n");

        // without metadata
        ResultSet.ResultMetadata noMetadata = new ResultSet.ResultMetadata(Arrays.asList(cs1, cs2));
        noMetadata.setSkipMetadata();
        ResultSet rsNoMetadata = new ResultSet(noMetadata);
        rsNoMetadata.addRow(Arrays.asList(secret("pk"), secret("v")));
        assertRedacted(rsNoMetadata.toString());
        Assertions.assertThat(rsNoMetadata.toString()).isEqualTo(rsNoMetadata.toString(Redaction.REDACT));
        Assertions.assertThat(rsNoMetadata.toString(Redaction.REDACT)).contains(" | ? | ?\n");
        assertNotRedacted(rsNoMetadata.toString(Redaction.NONE), ByteBufferUtil.bytesToHex(secret("pk")), ByteBufferUtil.bytesToHex(secret("v")));

        // ResultMessage.Rows
        ResultMessage.Rows rows = new ResultMessage.Rows(rs);
        assertRedacted(rows.toString());
        Assertions.assertThat(rows.toString()).isEqualTo(rows.toString(Redaction.REDACT));
        Assertions.assertThat(rows.toString(Redaction.REDACT)).isEqualTo("ROWS " + rs.toString(Redaction.REDACT));
        assertNotRedacted(rows.toString(Redaction.NONE), "secret_pk", "secret_v", "secret_pk2");
        Assertions.assertThat(rows.toString(Redaction.NONE)).isEqualTo("ROWS " + rs.toString(Redaction.NONE));
    }
}
