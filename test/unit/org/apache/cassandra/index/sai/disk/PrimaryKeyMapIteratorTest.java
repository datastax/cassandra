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

package org.apache.cassandra.index.sai.disk;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class PrimaryKeyMapIteratorTest extends SAITester.Versioned
{
    @Test
    public void testSkipToRangeStartBeforeFirstKey() throws Throwable
    {
        for (boolean wide : new boolean[]{ false, true })
        {
            createTable(wide ? "CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                             : "CREATE TABLE %s (pk int PRIMARY KEY, v int)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            int rows = 0;
            for (int pk = 0; pk < 10; pk++)
            {
                for (int ck = 0; ck < (wide ? 2 : 1); ck++, rows++)
                {
                    if (wide)
                        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
                    else
                        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
                }
            }
            flush();

            SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
            IndexContext indexContext = createIndexContext(index, Int32Type.instance);
            IndexDescriptor indexDescriptor = IndexDescriptor.load(sstable, Set.of(indexContext));
            Token.TokenFactory tokenFactory = sstable.getPartitioner().getTokenFactory();
            Token start = tokenFactory.fromLongValue(sstable.getFirst().getToken().getLongValue() - 1);
            Token end = sstable.getPartitioner().getMinimumToken();
            try (SSTableContext context = SSTableContext.create(sstable, indexDescriptor.perSSTableComponents());
                 KeyRangeIterator keys = PrimaryKeyMapIterator.create(context, Range.makeRowRange(start, end)))
            {
                keys.skipTo(context.primaryKeyFactory().createTokenOnly(start));
                assertThat(Iterators.size(keys)).isEqualTo(rows);
            }
        }
    }

    /**
     * A skip to a key that isn't after the current row, such as the static key of the partition of that row, as an
     * intersection with an index on a static column does, must not return rows again.
     */
    @Test
    public void testSkipToKeyBeforeCurrentRow() throws Throwable
    {
        Assume.assumeTrue(version.onDiskFormat().indexFeatureSet().isRowAware());
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, s) VALUES (0, 0)");
        for (int c = 0; c < 3; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 0)", c);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> all = new Range<>(min, min);
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(0));

        try (SSTableContext context = SSTableContext.create(sstable, loadDescriptor(sstable, cfs).perSSTableComponents());
             KeyRangeIterator iterator = PrimaryKeyMapIterator.create(context, all))
        {
            PrimaryKey.Factory factory = context.primaryKeyFactory();
            PrimaryKey staticKey = factory.create(key, Clustering.STATIC_CLUSTERING);
            iterator.skipTo(staticKey);
            assertEquals(0, clustering(iterator.next()));
            iterator.skipTo(staticKey);
            assertEquals(1, clustering(iterator.next()));
            iterator.skipTo(factory.createTokenOnly(key.getToken()));
            assertEquals(2, clustering(iterator.next()));
            iterator.skipTo(staticKey);
            assertFalse(iterator.hasNext());
        }
    }

    /**
     * Once a skip went past the last row, a skip to a smaller key must not restart the iterator.
     */
    @Test
    public void testSkipToSmallerKeyAfterTheEnd() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, 0, 0)", k);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> all = new Range<>(min, min);

        try (SSTableContext context = SSTableContext.create(sstable, loadDescriptor(sstable, cfs).perSSTableComponents());
             KeyRangeIterator iterator = PrimaryKeyMapIterator.create(context, all))
        {
            PrimaryKey.Factory factory = context.primaryKeyFactory();
            iterator.skipTo(factory.createTokenOnly(cfs.getPartitioner().getMaximumToken()));
            iterator.skipTo(factory.createTokenOnly(cfs.getPartitioner().getMinimumToken()));
            assertFalse(iterator.hasNext());
        }
    }

    /**
     * A skip to the static key of a partition after a skip to one of its rows, with no key read in between, goes neither
     * back to the start of the partition nor past that row.
     */
    @Test
    public void testSkipToStaticKeyAfterSkipToRow() throws Throwable
    {
        Assume.assumeTrue(version.onDiskFormat().indexFeatureSet().isRowAware());
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, s) VALUES (0, 0)");
        for (int c = 1; c <= 3; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 7)", c);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(0));
        try (SSTableContext context = sstableContext(cfs);
             KeyRangeIterator iterator = PrimaryKeyMapIterator.create(context, allData(cfs)))
        {
            PrimaryKey.Factory factory = context.primaryKeyFactory();
            iterator.skipTo(factory.create(key, Clustering.make(Int32Type.instance.decompose(2))));
            iterator.skipTo(factory.create(key, Clustering.STATIC_CLUSTERING));
            assertEquals(2, clustering(iterator.next()));
        }
    }

    /**
     * A skip of the postings of an index to the static key of a partition after a skip to one of its rows, with no key
     * read in between, doesn't go back to the start of the partition.
     */
    @Test
    public void testPostingsSkipToStaticKeyAfterSkipToRow() throws Throwable
    {
        Assume.assumeTrue(version.onDiskFormat().indexFeatureSet().isRowAware());
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, s) VALUES (0, 0)");
        for (int c = 1; c <= 3; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 7)", c);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(0));
        IndexContext indexContext = getIndexContext(index);
        SSTableIndex sstableIndex = indexContext.getView().getIndexes().iterator().next();
        Expression expression = new Expression(indexContext).add(Operator.EQ, Int32Type.instance.decompose(7));
        try (KeyRangeIterator iterator = sstableIndex.search(expression, allData(cfs), new QueryContext(), false))
        {
            PrimaryKey.Factory factory = sstableIndex.getSSTableContext().primaryKeyFactory();
            iterator.skipTo(factory.create(key, Clustering.make(Int32Type.instance.decompose(2))));
            iterator.skipTo(factory.create(key, Clustering.STATIC_CLUSTERING));
            assertEquals(2, clustering(iterator.next()));
        }
    }

    /**
     * Two skips with no key read in between, to rows before the first row of a partition, return all its rows.
     */
    @Test
    public void testIncreasingSkipsWithoutRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 3, 0)");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 4, 0)");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(0));
        try (SSTableContext context = sstableContext(cfs);
             KeyRangeIterator iterator = PrimaryKeyMapIterator.create(context, allData(cfs)))
        {
            PrimaryKey.Factory factory = context.primaryKeyFactory();
            iterator.skipTo(factory.create(key, Clustering.make(Int32Type.instance.decompose(1))));
            iterator.skipTo(factory.create(key, Clustering.make(Int32Type.instance.decompose(2))));
            assertThat(Iterators.size(iterator)).isEqualTo(2);
        }
    }

    /**
     * A skip below the start of the range of the iterator returns the first key of the range.
     */
    @Test
    public void testSkipBelowTheStartOfTheRange() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, 0, 0)", k);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<DecoratedKey> keys = sortedKeys(cfs);
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> fromFifth = new Range<>(keys.get(5).getToken().minKeyBound(), min);
        try (SSTableContext context = sstableContext(cfs);
             KeyRangeIterator iterator = PrimaryKeyMapIterator.create(context, fromFifth))
        {
            iterator.skipTo(context.primaryKeyFactory().createTokenOnly(keys.get(2).getToken()));
            assertThat(iterator.next().partitionKey()).isEqualTo(keys.get(5));
        }
    }

    /**
     * A skip to the partition after the current one, with the same token, returns that partition.
     */
    @Test
    public void testSkipToNextPartitionWithSameToken() throws Throwable
    {
        createTable("CREATE TABLE %s (k blob PRIMARY KEY, v int)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<DecoratedKey> keys = Util.generateMurmurCollisions(cfs.getPartitioner(), "k", 2);
        for (DecoratedKey key : keys)
            execute("INSERT INTO %s (k, v) VALUES (?, 0)", key.getKey());
        flush();

        try (SSTableContext context = sstableContext(cfs);
             KeyRangeIterator iterator = PrimaryKeyMapIterator.create(context, allData(cfs)))
        {
            DecoratedKey first = iterator.next().partitionKey();
            DecoratedKey second = keys.get(0).equals(first) ? keys.get(1) : keys.get(0);
            iterator.skipTo(context.primaryKeyFactory().createPartitionKeyOnly(second));
            assertThat(iterator.next().partitionKey()).isEqualTo(second);
        }
    }

    /**
     * @return the partition keys of the table, in token order
     */
    private List<DecoratedKey> sortedKeys(ColumnFamilyStore cfs)
    {
        return execute("SELECT DISTINCT k FROM %s").stream()
                                                    .map(row -> cfs.decorateKey(Int32Type.instance.decompose(row.getInt("k"))))
                                                    .collect(Collectors.toList());
    }

    private SSTableContext sstableContext(ColumnFamilyStore cfs)
    {
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        return SSTableContext.create(sstable, loadDescriptor(sstable, cfs).perSSTableComponents());
    }

    private static AbstractBounds<PartitionPosition> allData(ColumnFamilyStore cfs)
    {
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        return new Range<>(min, min);
    }

    private static int clustering(PrimaryKey key)
    {
        return Int32Type.instance.compose(key.clustering().bufferAt(0));
    }
}
