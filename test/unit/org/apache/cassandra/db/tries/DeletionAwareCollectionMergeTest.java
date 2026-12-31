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

import com.google.common.collect.Collections2;
import org.junit.Test;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

/// Cases of the merge of more than two deletion-aware tries ([CollectionMergeCursor.DeletionAware]) that the tests
/// of merges made from lists of entries do not reach, as they need content at the root of a deletion branch.
public class DeletionAwareCollectionMergeTest
{
    private static ByteComparable key(int... bytes)
    {
        byte[] key = new byte[bytes.length];
        for (int i = 0; i < bytes.length; ++i)
            key[i] = (byte) bytes[i];
        return ByteComparable.preencoded(VERSION, key);
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> live(ByteComparable key, int timestamp)
    {
        return DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, timestamp));
    }

    /// A deletion of the branch of `root + below`, in a deletion branch rooted at `root`.
    private static DeletionAwareTrie<LivePoint, DeletionMarker> deletedBranch(ByteComparable root, ByteComparable below, int timestamp)
    {
        return DeletionAwareTrie.deletionBranch(root, VERSION, RangeTrie.branch(below, VERSION, new DeletionMarker(root, timestamp, timestamp)));
    }

    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker>.Mutator<LivePoint, DeletionMarker> mutator(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie)
    {
        return trie.mutator(DataPoint::combineLive,
                            DataPoint::combineDeletion,
                            DataPoint::deleteLive,
                            DataPoint::deleteLive,
                            false,
                            v -> false);
    }

    @SafeVarargs
    private static DeletionAwareTrie<LivePoint, DeletionMarker> trie(DeletionAwareTrie<LivePoint, DeletionMarker>... content) throws TrieSpaceExhaustedException
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = mutator(trie);
        for (DeletionAwareTrie<LivePoint, DeletionMarker> part : content)
            mutator.apply(part);
        return trie;
    }

    /// The position that follows the last one of a deletion branch that the merge has been tracking can be the root
    /// of the deletion branch of one source and have live content in another. The merge must not take it for one
    /// more position of the branch it has left, under which no deletion branch can start, and stop looking at its
    /// sources when it has found that the position has content.
    @Test
    public void testDeletionBranchAtContentThatFollowsADeletionBranch() throws TrieSpaceExhaustedException
    {
        // has the deletion branch that must be found, rooted at 01
        DeletionAwareTrie<LivePoint, DeletionMarker> rootedAtContent = trie(deletedBranch(key(1), key(1), 41));
        // has content at 01, in the branch that the deletion covers, and below the root of the deletion branch of
        // the next one
        DeletionAwareTrie<LivePoint, DeletionMarker> content = trie(live(key(0, 0, 3), 20),
                                                                    live(key(1), 14),
                                                                    live(key(1, 1, 7), 64),
                                                                    live(key(1, 1, 8), 5));
        // has a deletion branch that the merge tracks, as the one before has the position of its root too
        DeletionAwareTrie<LivePoint, DeletionMarker> tracked = trie(deletedBranch(key(0, 0), key(9), 85));

        // the deletion is there to be found, with the newer content that it covers
        assertThat(dumpEntries(applied(List.of(rootedAtContent, content, tracked)))).contains("{01}L14\n" +
                                                                                               "-1/41\n" +
                                                                                               "{010107}L64\n" +
                                                                                               "41/-1\n");

        for (boolean deletionsAtFixedPoints : new boolean[]{ false, true })
            for (List<DeletionAwareTrie<LivePoint, DeletionMarker>> sources : Collections2.permutations(List.of(rootedAtContent, content, tracked)))
            {
                DeletionAwareTrie<LivePoint, DeletionMarker> merged = DeletionAwareTrie.merge(new ArrayList<>(sources),
                                                                                              LivePoint::combineCollection,
                                                                                              DeletionMarker::combineCollection,
                                                                                              DeletionMarker::applyTo,
                                                                                              deletionsAtFixedPoints);
                // Compare only the content, as the merge has paths that lead nowhere (to the content that the deletion
                // removes, and to the deletion branches that it looks for).
                assertEquals(dumpEntries(applied(sources)), dumpEntries(merged));
            }
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> applied(List<DeletionAwareTrie<LivePoint, DeletionMarker>> sources) throws TrieSpaceExhaustedException
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = mutator(trie);
        for (DeletionAwareTrie<LivePoint, DeletionMarker> source : sources)
            mutator.apply(source);
        return trie;
    }

    /// The live content and the deletions of the trie in order, without their paths: the content shows its key.
    private static String dumpEntries(DeletionAwareTrie<LivePoint, DeletionMarker> trie)
    {
        StringBuilder entries = new StringBuilder();
        trie.<DataPoint>mergedTrie((live, deletion) -> {
                if (live != null)
                    entries.append(live).append('\n');
                if (deletion != null && deletion.leftSide != deletion.rightSide) // no change, reported with live content
                    entries.append(deletion.leftSide).append('/').append(deletion.rightSide).append('\n');
                return null;
            })
            .forEachValue(v -> {});
        return entries.toString();
    }
}
