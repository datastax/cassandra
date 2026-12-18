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

package org.apache.cassandra.db.tries;

import java.nio.ByteBuffer;

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

public class OnDiskTrie<T> extends OnDiskBaseTrie<T, Cursor<T>, Trie<T>> implements Trie<T>
{
    final boolean isOrdered;

    OnDiskTrie(RebuffererFactory rebuffererFactory, OnDiskCursor.DataDeserializer<T> deserializer, ByteComparable.Version byteComparableVersion, boolean isOrdered, long root)
    {
        this(rebuffererFactory, deserializer, byteComparableVersion, isOrdered, OnDiskCursor.ChildOrder.FIRST_CLOSEST, root);
    }

    OnDiskTrie(RebuffererFactory rebuffererFactory, OnDiskCursor.DataDeserializer<T> deserializer, ByteComparable.Version byteComparableVersion, boolean isOrdered, OnDiskCursor.ChildOrder childOrder, long root)
    {
        super(rebuffererFactory, deserializer, byteComparableVersion, childOrder, root);
        this.isOrdered = isOrdered;
    }

    @Override
    public Cursor<T> makeCursor(Direction direction)
    {
        if (root != 0)
            return new OnDiskCursor<>(deserializer,
                                      rebuffererFactory,
                                      byteComparableVersion,
                                      direction,
                                      isOrdered ? OnDiskCursor.ContentStyle.ORDERED
                                                : OnDiskCursor.ContentStyle.UNORDERED,
                                      childOrder,
                                      root);
        else
            return new Cursor.Empty<>(direction, byteComparableVersion);
    }

    /// Open a trie that is already fully in memory rather than a file, written with the first child of every node
    /// closest to it. The buffer must outlive every cursor taken from the result.
    public static <T> OnDiskTrie<T> open(ByteBuffer buffer, OnDiskCursor.DataDeserializer<T> deserializer, ByteComparable.Version version, boolean isOrdered, long root)
    {
        return open(buffer, deserializer, version, isOrdered, OnDiskCursor.ChildOrder.FIRST_CLOSEST, root);
    }

    /// Open a trie that is already fully in memory rather than a file, written with the given order of children. The
    /// buffer must outlive every cursor taken from the result.
    public static <T> OnDiskTrie<T> open(ByteBuffer buffer, OnDiskCursor.DataDeserializer<T> deserializer, ByteComparable.Version version, boolean isOrdered, OnDiskCursor.ChildOrder childOrder, long root)
    {
        return new OnDiskTrie<>(new ByteBufferRebufferer(buffer), deserializer, version, isOrdered, childOrder, root);
    }
}
