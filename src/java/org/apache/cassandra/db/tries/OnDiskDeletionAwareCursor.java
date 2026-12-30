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

package org.apache.cassandra.db.tries;

import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Presents the live trie of an [OnDiskDeletionAwareTrie] as a deletion-aware cursor.
///
/// A node's descent- and ascent-content bits are exactly [Cursor#MAY_HAVE_CONTENT_BIT] and
/// [Cursor#MAY_HAVE_DELETION_BRANCH_BIT], so the plain cursor already reports both flags and its positions are
/// the deletion-aware ones. The branch itself is only read when the caller asks for it.
class OnDiskDeletionAwareCursor<T, D extends RangeState<D>> extends OnDiskCursor<T> implements DeletionAwareCursor<T, D>
{
    final OnDiskCursor.DataDeserializer<D> deletionDeserializer;

    OnDiskDeletionAwareCursor(OnDiskCursor.DataDeserializer<T> contentDeserializer,
                              OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                              RebuffererFactory rebuffererFactory,
                              ByteComparable.Version byteComparableVersion,
                              Direction direction,
                              ChildOrder childOrder,
                              long root)
    {
        super(contentDeserializer, rebuffererFactory, byteComparableVersion, direction, ContentStyle.ALTERNATE_BRANCH, childOrder, root);
        this.deletionDeserializer = deletionDeserializer;
    }

    OnDiskDeletionAwareCursor(OnDiskDeletionAwareCursor<T, D> source,
                              Direction direction)
    {
        super(source, direction);
        this.deletionDeserializer = source.deletionDeserializer;
    }

    @Override
    public RangeCursor<D> deletionBranchCursor(Direction direction)
    {
        long root = alternateBranch();
        if (root == NO_CHILD)
            return null;
        // A deletion branch is written by the same walk as the trie it is in, and thus has the same child order.
        return new OnDiskRangeCursor<>(deletionDeserializer, rebuffererFactory, byteComparableVersion, direction, childOrder, root);
    }

    @Override
    public DeletionAwareCursor<T, D> tailCursor(Direction direction)
    {
        return new OnDiskDeletionAwareCursor<>(this, direction);
    }
}
