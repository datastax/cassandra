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

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;

public class RootDeletionBranchViewTest
{
    /// Views of tries are live: the root's deletion branch, taken before a deletion is written, must show it.
    @Test
    public void testDeletionBranchAtRootIsLive() throws TrieSpaceExhaustedException
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        RangeTrie<DeletionMarker> before = trie.deletionBranchAtRoot();
        // the implementation for generic deletion-aware tries
        DeletionAwareTrie<LivePoint, DeletionMarker> generic = trie::makeCursor;
        RangeTrie<DeletionMarker> genericBefore = generic.deletionBranchAtRoot();
        assertEquals(List.of(), markers(before));
        assertEquals(List.of(), markers(genericBefore));

        trie.mutator(DataPoint::combineLive,
                     DataPoint::combineDeletion,
                     DataPoint::deleteLive,
                     DataPoint::deleteLive,
                     true,
                     v -> false)
            .apply(DeletionAwareTrie.deletedRange(ByteComparable.EMPTY, null, true, null, true, VERSION,
                                                  new DeletionMarker(ByteComparable.EMPTY, 5, 5)));

        assertEquals(2, markers(trie.deletionBranchAtRoot()).size());
        assertEquals(markers(trie.deletionBranchAtRoot()), markers(genericBefore));
        assertEquals(markers(trie.deletionBranchAtRoot()), markers(before));
    }

    private static List<String> markers(RangeTrie<DeletionMarker> trie)
    {
        List<String> markers = new ArrayList<>();
        trie.forEachValue(marker -> markers.add(marker.leftSide + "/" + marker.rightSide));
        return markers;
    }
}
