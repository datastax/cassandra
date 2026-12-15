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

package org.apache.cassandra.index.sai.disk;

import java.io.IOException;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.schema.TableMetadata;

/**
 * Iterates keys in the {@link PrimaryKeyMap} of a SSTable.
 * Iterating keys in the primary key map is faster than reading them from the SSTable data component
 * because we don't deserialize all the other columns except the primary key columns.
 * The primary key map components are also likely much smaller than the whole SSTable data component.
 * <p>
 * The keys are returned in token-clustering order.
 */
public final class PrimaryKeyMapIterator extends KeyRangeIterator
{
    // KeyFilter controls which keys we want to return from the iterator.
    // This is a hack to make this iterator work correctly on schemas with static columns.
    // If the table has static columns, the primary key map component may contain both keys with clustering
    // and with no clustering. The keys of regular rows will likely have clustering and the keys associated with
    // updates of the static columns will have no clustering. Hence, depending on the type of the queried column,
    // we must return only all keys with clustering or only all keys with no clustering, but not mixed, or we may run
    // into duplicate row issues. We also shouldn't return keys without clustering for regular rows that expect
    // clustering information - as that would negate the row-awareness advantage.
    private enum KeyFilter
    {
        ALL,   // return all keys, fast, but safe only if we know there are no mixed keys with and without clustering
        KEYS_WITH_CLUSTERING,     // return keys with clustering
        STATIC_KEYS               // the static row key of each partition (index on a static column)
    }

    private final PrimaryKeyMap keys;
    private final KeyFilter filter;
    private long currentRowId;
    private PrimaryKey lastKey;
    private PrimaryKey skipTarget;
    // The key map answers ceiling lookups with forward-only cursors, so a skip is looked up once, when a key is read.
    private boolean needsSkipping;


    /**
     * @param start the start of the range, if after the first key: it is the first skip
     */
    private PrimaryKeyMapIterator(PrimaryKeyMap keys,
                                  PrimaryKey min,
                                  PrimaryKey max,
                                  @Nullable PrimaryKey start,
                                  KeyFilter filter)
    {
        super(min, max, keys.count());
        this.keys = keys;
        this.filter = filter;
        this.skipTarget = start;
        this.needsSkipping = start != null;
    }

    public static KeyRangeIterator create(SSTableContext ctx, AbstractBounds<PartitionPosition> keyRange) throws IOException
    {
        return create(ctx, keyRange, false);
    }

    /**
     * @param staticKeys whether to return the key of the static row of each partition instead of the keys of its rows,
     *                   for an index on a static column (see {@link KeyFilter#STATIC_KEYS})
     */
    public static KeyRangeIterator create(SSTableContext ctx, AbstractBounds<PartitionPosition> keyRange, boolean staticKeys) throws IOException
    {
        KeyFilter filter;
        TableMetadata metadata = ctx.sstable().metadata();
        // if not row-aware, we don't have clustering
        var perSSTableComponents = ctx.usedPerSSTableComponents();
        if (perSSTableComponents.onDiskFormat().indexFeatureSet().isRowAware() && metadata.hasStaticColumns())
            filter = staticKeys ? KeyFilter.STATIC_KEYS : KeyFilter.KEYS_WITH_CLUSTERING;
        else // the table doesn't consist anything we want to filter out, so let's use the cheap option
            filter = KeyFilter.ALL;

        if (perSSTableComponents.isEmpty())
            return KeyRangeIterator.empty();

        PrimaryKeyMap keys = ctx.primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
        long count = keys.count();
        if (keys.count() == 0)
        {
            keys.close();
            return KeyRangeIterator.empty();
        }

        PrimaryKey.Factory pkFactory = ctx.primaryKeyFactory();
        Token minToken = keyRange.left.getToken();
        PrimaryKey minKeyBound = pkFactory.createTokenOnly(minToken);
        PrimaryKey sstableMinKey = keys.primaryKeyFromRowId(0);
        PrimaryKey sstableMaxKey = keys.primaryKeyFromRowId(count - 1);
        PrimaryKey start = minKeyBound.compareTo(sstableMinKey) > 0 ? minKeyBound : null;
        return new PrimaryKeyMapIterator(keys, sstableMinKey, sstableMaxKey, start, filter);
    }

    @Override
    protected void performSkipTo(PrimaryKey nextKey)
    {
        // past the end
        if (currentRowId < 0)
            return;
        // Never go back: a key without clustering (e.g. a static key) compares equal to every key of its partition.
        if (lastKey != null && lastKey.compareTo(nextKey) >= 0)
            return;
        // Nor back from the target of a previous skip, which can be more specific than an equal key.
        if (skipTarget != null && !isPastSkipTarget(nextKey, skipTarget))
            return;
        skipTarget = nextKey;
        needsSkipping = true;
    }

    @Override
    protected PrimaryKey computeNext()
    {
        if (needsSkipping)
        {
            // On AA the ceiling is the first key of the token, which can be one already read when keys share a token
            // Static keys are before the rows of their partition in the map: a seek to a row would pass them
            long rowId = keys.ceiling(filter == KeyFilter.STATIC_KEYS ? skipTarget.forStaticRow() : skipTarget);
            currentRowId = rowId < 0 ? rowId : Math.max(currentRowId, rowId);
            needsSkipping = false;
        }
        while (currentRowId >= 0 && currentRowId < keys.count())
        {
            PrimaryKey key = keys.primaryKeyFromRowId(currentRowId++, getMinimum(), getMaximum());
            if (filter == KeyFilter.KEYS_WITH_CLUSTERING && !key.hasClustering())
                continue;
            if (filter == KeyFilter.STATIC_KEYS)
            {
                // the static key we returned compares equal to every key of its partition
                if (lastKey != null && lastKey.compareTo(key) == 0)
                    continue;
                key = key.forStaticRow();
            }
            lastKey = key;
            return key;
        }
        return endOfData();
    }

    @Override
    public void close() throws IOException
    {
        keys.close();
    }

}
