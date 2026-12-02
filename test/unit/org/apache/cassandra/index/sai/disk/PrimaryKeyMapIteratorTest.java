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

import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class PrimaryKeyMapIteratorTest extends SAITester
{
    /**
     * A skip to a key that isn't after the current row, such as the static key of the partition of that row, as an
     * intersection with an index on a static column does, must not return rows again.
     */
    @Test
    public void testSkipToKeyBeforeCurrentRow() throws Throwable
    {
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

    private static int clustering(PrimaryKey key)
    {
        return Int32Type.instance.compose(key.clustering().bufferAt(0));
    }
}
