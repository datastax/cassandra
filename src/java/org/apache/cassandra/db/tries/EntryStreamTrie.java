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

import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Basic deletion-aware built from a sequence of entries, used for converting data to a trie e.g. for merging into an
/// in-memory trie.
public class EntryStreamTrie
{
    /// Interface the stream uses to pass its keys.
    public interface BytesReceiver extends BasicCursor.ResettingTransitionsReceiver
    {
        /// Adds the bytes of the given source and returns the current combined length.
        int addPathBytes(ByteSource src);
    }

    /// Value to be returned by [EntryStream#advance] when there are no further entries.
    public static final int EXHAUSTED = -1;
    /// Flag specifying that the reached entry includes content.
    public static final int HAS_CONTENT = (int) Cursor.MAY_HAVE_CONTENT_BIT;
    /// Flag specifying that the reached entry includes deletion. This is only allowed inside a deletion branch.
    public static final int HAS_DELETION = (int) Cursor.MAY_HAVE_DELETION_BIT;
    /// Flag specifying that the current path is the root of a deletion branch. See [DeletionAwareTrie].
    public static final int IS_DELETION_ROOT = (int) Cursor.MAY_HAVE_DELETION_BRANCH_BIT;
    /// Flag specifying that the current stream position is on the return path. Only deletions are allowed on the
    /// return path, and only under a deletion branch root.
    public static final int IS_ON_RETURN_PATH = (int) Cursor.ON_RETURN_PATH_BIT;

    /// A source of entry streams, called to build a cursor when the [EntryStreamTrie] needs to be walked.
    public interface EntryStreamSource<T, D extends RangeState<D>>
    {
        EntryStream<T, D> start(Direction direction);
    }

    /// The entry stream to be converted into a cursor.
    public interface EntryStream<T, D extends RangeState<D>> extends Closeable
    {
        /// Advance to next entry and prepare the values for the methods below. If there is no next entry,
        /// return [#EXHAUSTED], otherwise set the fields of the returned value according to the features of the
        /// reported position.
        ///
        /// The method should call the methods of the given receiver to set the key through which the entry was reached.
        /// It is up to the user to decide whether to restart the key every time (by calling `resetPathLength(0)`)
        /// or to take advantage of known repeating bytes (e.g. it could save the byte position of a partition root
        /// and reset the path only to that before inserting clustering key components.) The path can be reset more than
        /// once (e.g. to advance over non-productive entries), but all changes to the path must strictly bring it
        /// forward in iteration order.
        int advance(BytesReceiver receiver);

        /// Only queried when the return of `advance` has [#HAS_CONTENT]; the value can be stale otherwise.
        T content();
        /// Only queried when the return of `advance` has [#HAS_DELETION]; the value can be stale otherwise.
        D deletion();
    }

    /// Create a basic trie from a stream source.
    public static <T, D extends RangeState<D>> BasicDeletionAwareTrie<T, D> from(EntryStreamSource<T, D> stream, ByteComparable.Version byteComparableVersion)
    {
        return dir -> new EntryStreamCursor<>(stream.start(dir), dir, byteComparableVersion);
    }
}
