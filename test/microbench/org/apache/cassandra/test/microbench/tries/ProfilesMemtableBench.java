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

package org.apache.cassandra.test.microbench.tries;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/// Puts and reads of user-profile rows (a map and two sets per row) in a memtable that holds many partitions, each
/// loaded with a full insert, i.e. with complex deletions of its collections. Updates are built as the CQL layer
/// builds them and applied with `Memtable.put`, so a put includes the memtable's conversion of the update.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1)
@Threads(1)
@State(Scope.Benchmark)
public class ProfilesMemtableBench extends CQLTester
{
    static final int ATTRIBUTE_KEYS = 48;
    static final int ATTRIBUTES_PER_PROFILE = 12;
    static final int TAG_NAMES = 400;
    static final int TAGS_PER_PROFILE = 6;
    static final int VALUES = 4096;
    static final long LOAD_TIMESTAMP = 1_000_000_000L;
    static final long NOW_IN_SECONDS = 1_700_000_000L;

    public enum Update
    {
        /// `SET attributes[k] = v, last_seen = ?`
        PUT_ATTR,
        /// `SET tags = tags + {t}`
        ADD_TAG,
        /// `SET tags = tags - {t}`
        REMOVE_TAG,
        /// `SET attributes = {12 entries}, last_seen = ?`
        REPLACE_ATTRS
    }

    @Param({ "PUT_ATTR", "ADD_TAG", "REMOVE_TAG", "REPLACE_ATTRS" })
    Update update;

    /// NEWER: every update is newer than the deletions in its partition. OLDER: every update is older than the loaded
    /// collection deletions, so its collection cells are dropped.
    @Param({ "NEWER", "OLDER" })
    String timestamps;

    @Param({ "200000" })
    int partitions;

    @Param({ "trie" })
    String memtableConfig;

    ColumnFamilyStore cfs;
    TableMetadata metadata;
    PartitionUpdate.Factory factory;
    Memtable memtable;
    ColumnMetadata name, email, attributes, tags, devices, lastSeen;
    ByteBuffer[] attributeKeys = new ByteBuffer[ATTRIBUTE_KEYS];
    ByteBuffer[] tagNames = new ByteBuffer[TAG_NAMES];
    ByteBuffer[] values = new ByteBuffer[VALUES];
    long op;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CQLTester.setUpClass();
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } AND durable_writes = false");
        String table = createTable(keyspace, "CREATE TABLE %s (user_id bigint PRIMARY KEY, name text, email text, " +
                                             "attributes map<text, text>, tags set<text>, devices set<bigint>, " +
                                             "last_seen bigint) WITH memtable = '" + memtableConfig + "'");
        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        metadata = cfs.metadata();
        factory = metadata.partitionUpdateFactory();
        name = column("name");
        email = column("email");
        attributes = column("attributes");
        tags = column("tags");
        devices = column("devices");
        lastSeen = column("last_seen");
        for (int i = 0; i < ATTRIBUTE_KEYS; ++i)
            attributeKeys[i] = UTF8Type.instance.decompose("attr_" + i);
        for (int i = 0; i < TAG_NAMES; ++i)
            tagNames[i] = UTF8Type.instance.decompose("tag_" + i);
        String[] words = "lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor".split(" ");
        for (int i = 0; i < VALUES; ++i)
        {
            StringBuilder sb = new StringBuilder();
            for (int j = 0; j < 6; ++j)
                sb.append(j == 0 ? "" : " ").append(words[hash(i, j) % words.length]);
            values[i] = UTF8Type.instance.decompose(sb.toString());
        }

        memtable = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
        for (long pk = 0; pk < partitions; ++pk)
            put(load(pk));
    }

    @TearDown(Level.Trial)
    public void teardown() throws Throwable
    {
        OpOrder.Barrier barrier = Keyspace.writeOrder.newBarrier();
        memtable.switchOut(barrier, new AtomicReference<>(new Memtable.LastCommitLogPosition(CommitLog.instance.getCurrentPosition())));
        barrier.issue();
        memtable.discard();
        CommitLog.instance.shutdownBlocking();
        CQLTester.tearDownClass();
        CQLTester.cleanup();
    }

    private ColumnMetadata column(String name)
    {
        return metadata.getColumn(ByteBufferUtil.bytes(name));
    }

    private static int hash(long a, long b)
    {
        long h = a * 0x9E3779B97F4A7C15L + b * 0xC2B2AE3D27D4EB4FL;
        h ^= h >>> 31;
        h *= 0xBF58476D1CE4E5B9L;
        h ^= h >>> 29;
        return (int) (h & Integer.MAX_VALUE);
    }

    private DecoratedKey key(long pk)
    {
        return metadata.partitioner.decorateKey(LongType.instance.decompose(pk));
    }

    private PartitionUpdate partitionUpdate(long pk, Row row)
    {
        PartitionUpdate.Builder builder = factory.builder(metadata, key(pk), metadata.regularAndStaticColumns(), 1);
        builder.add(row);
        return builder.build();
    }

    private void addAttributes(Row.Builder builder, long seed, long timestamp)
    {
        builder.addComplexDeletion(attributes, DeletionTime.build(timestamp - 1, NOW_IN_SECONDS));
        int firstKey = hash(seed, 0) % ATTRIBUTE_KEYS;
        for (int i = 0; i < ATTRIBUTES_PER_PROFILE; ++i)
            builder.addCell(BufferCell.live(attributes, timestamp, values[hash(seed, i + 100) % VALUES],
                                            CellPath.create(attributeKeys[(firstKey + i) % ATTRIBUTE_KEYS])));
    }

    /// The initial insert of a profile.
    private PartitionUpdate load(long pk)
    {
        Row.Builder builder = factory.rowBuilder(metadata.regularColumns(), false);
        builder.newRow(Clustering.EMPTY);
        long ts = LOAD_TIMESTAMP;
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(ts, NOW_IN_SECONDS));
        builder.addCell(BufferCell.live(name, ts, UTF8Type.instance.decompose("user " + pk)));
        builder.addCell(BufferCell.live(email, ts, UTF8Type.instance.decompose("user." + pk + "@example.com")));
        addAttributes(builder, pk, ts);
        builder.addComplexDeletion(tags, DeletionTime.build(ts - 1, NOW_IN_SECONDS));
        for (int i = 0; i < TAGS_PER_PROFILE; ++i)
            builder.addCell(BufferCell.live(tags, ts, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(tagNames[hash(pk, i + 200) % TAG_NAMES])));
        builder.addComplexDeletion(devices, DeletionTime.build(ts - 1, NOW_IN_SECONDS));
        for (int i = 0; i < 3; ++i)
            builder.addCell(BufferCell.live(devices, ts, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(LongType.instance.decompose((long) hash(pk, i + 300)))));
        builder.addCell(BufferCell.live(lastSeen, ts, LongType.instance.decompose(pk)));
        return partitionUpdate(pk, builder.build());
    }

    /// The next update of the benchmark, for a random partition.
    private PartitionUpdate next()
    {
        long i = ++op;
        long pk = hash(i, 7) % partitions;
        long ts = timestamps.equals("NEWER") ? LOAD_TIMESTAMP + i : LOAD_TIMESTAMP - 1000 - i % 1000;
        Row.Builder builder = factory.rowBuilder(metadata.regularColumns(), false);
        builder.newRow(Clustering.EMPTY);
        switch (update)
        {
            case PUT_ATTR:
                builder.addCell(BufferCell.live(attributes, ts, values[hash(i, 1) % VALUES], CellPath.create(attributeKeys[hash(i, 2) % ATTRIBUTE_KEYS])));
                builder.addCell(BufferCell.live(lastSeen, ts, LongType.instance.decompose(i)));
                break;
            case ADD_TAG:
                builder.addCell(BufferCell.live(tags, ts, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(tagNames[hash(i, 3) % TAG_NAMES])));
                break;
            case REMOVE_TAG:
                builder.addCell(BufferCell.tombstone(tags, ts, NOW_IN_SECONDS, CellPath.create(tagNames[hash(i, 3) % TAG_NAMES])));
                break;
            case REPLACE_ATTRS:
                addAttributes(builder, i, ts);
                builder.addCell(BufferCell.live(lastSeen, ts, LongType.instance.decompose(i)));
                break;
            default:
                throw new AssertionError(update);
        }
        return partitionUpdate(pk, builder.build());
    }

    private void put(PartitionUpdate update)
    {
        try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
        {
            memtable.put(update, UpdateTransaction.NO_OP, opGroup);
        }
    }

    /// Builds the next update without applying it, to separate the building cost from `put`.
    @Benchmark
    public Object build()
    {
        return next();
    }

    @Benchmark
    public Memtable put()
    {
        put(next());
        return memtable;
    }

    /// Reads a random partition. The memtable holds the loaded profiles only, as reads don't change it. The update
    /// and timestamps parameters don't apply; run with one value of each.
    @Benchmark
    public void read(Blackhole bh)
    {
        long pk = hash(++op, 7) % partitions;
        try (UnfilteredRowIterator partition = memtable.rowIterator(key(pk)))
        {
            while (partition.hasNext())
                bh.consume(partition.next());
        }
    }
}
