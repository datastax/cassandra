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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;

public class SkipBranchFromReturnPathTest
{
    /// A walk that skips branches must not miss the content before the branch that follows content on a return path.
    @Test
    public void testSkippingBranchesAfterReturnPathContent() throws TrieSpaceExhaustedException
    {
        InMemoryRangeTrie<TestRangeState> trie = InMemoryRangeTrie.shortLived(VERSION);
        put(trie, "a", true, -1, 1);
        put(trie, "b", false, 1, 2);
        put(trie, "bc", false, 2, -1);

        assertEquals(List.of("a -1/1", "b 1/2"), entriesSkippingBranches(trie, Direction.FORWARD));
        assertEquals(List.of("bc 2/-1", "b 1/2", "a -1/1"), entriesSkippingBranches(trie, Direction.REVERSE));
    }

    private static void put(InMemoryRangeTrie<TestRangeState> trie, String key, boolean after, int left, int right) throws TrieSpaceExhaustedException
    {
        ByteComparable position = ByteComparable.preencoded(VERSION, key.getBytes(StandardCharsets.UTF_8));
        trie.putRecursive(position, new TestRangeState(position, after, left, right), after, (existing, update) -> update);
    }

    private static List<String> entriesSkippingBranches(InMemoryRangeTrie<TestRangeState> trie, Direction direction)
    {
        List<String> entries = new ArrayList<>();
        trie.forEachEntrySkippingBranches(direction, (key, state) ->
            entries.add(new String(key.asByteComparableArray(VERSION), StandardCharsets.UTF_8) + ' ' + state.leftSide + '/' + state.rightSide));
        return entries;
    }
}
