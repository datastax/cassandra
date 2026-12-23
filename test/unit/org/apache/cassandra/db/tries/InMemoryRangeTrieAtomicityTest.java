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
import java.util.Random;
import java.util.TreeSet;

import org.junit.Test;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// Applying ranges to in-memory range tries, and deletions to the deletion branches of in-memory deletion-aware tries,
/// must never let a concurrent reader see an invalid set of ranges (e.g. one that is opened and never closed), also when
/// the caller does not ask for copying: the nodes that a range is applied to must be copied up to the closest node
/// that has both of its boundaries, and attached in one write.
///
/// The tries used here walk themselves after every volatile write, i.e. whenever a concurrent reader may first see a
/// new state, and check what they see.
public class InMemoryRangeTrieAtomicityTest
{
    /// The case from the review: with ranges [10, 3020) and [3050, 60), applying [3030, 40) opens a range at 3030 in
    /// a new node under 30 and closes it at 40, under the root.
    @Test
    public void testRangeOverSeveralNodes() throws TrieSpaceExhaustedException
    {
        WalkingOnWriteRangeTrie trie = new WalkingOnWriteRangeTrie();
        put(trie, from("10", 1), to("3020", 1), from("3050", 2), to("60", 2));
        apply(trie, "3030", "40", 3);
    }

    /// Ranges that start or end on the return path of a node, and ranges that cover the boundaries of existing ones.
    @Test
    public void testRangesAroundBranches() throws TrieSpaceExhaustedException
    {
        WalkingOnWriteRangeTrie trie = new WalkingOnWriteRangeTrie();
        put(trie, from("10", 1), to("3020", 1), from("3050", 2), to("60", 2));
        trie.check = true;
        trie.apply(RangeTrie.range(hex("30"), false, hex("6010"), true, VERSION, TestRangeState.covering(3)),
                   TestRangeState::upsert,
                   v -> false);
        trie.check = false;
        assertNull(trie.failure, trie.failure);
        TestRangeState.verify(TestRangeState.toList(trie, Direction.FORWARD));

        trie.check = true;
        trie.apply(RangeTrie.range(hex("1010"), true, hex("30"), true, VERSION, TestRangeState.covering(4)),
                   TestRangeState::upsert,
                   v -> false);
        trie.check = false;
        assertNull(trie.failure, trie.failure);
        TestRangeState.verify(TestRangeState.toList(trie, Direction.FORWARD));
    }

    @Test
    public void testRandomRanges() throws TrieSpaceExhaustedException
    {
        Random rand = new Random(1);
        int[] alphabet = { 0x10, 0x30, 0x50, 0x70 };
        for (int i = 0; i < 2000; ++i)
        {
            TreeSet<String> keys = new TreeSet<>();
            int keyCount = 2 * rand.nextInt(4);
            while (keys.size() < keyCount)
                keys.add(randomKey(rand, alphabet));
            WalkingOnWriteRangeTrie trie = new WalkingOnWriteRangeTrie();
            List<TestRangeState> markers = new ArrayList<>();
            int value = 0;
            for (String key : keys)
            {
                if (markers.size() % 2 == 0)
                    markers.add(from(key, ++value));
                else
                    markers.add(to(key, value));
            }
            put(trie, markers.toArray(new TestRangeState[0]));

            String first = randomKey(rand, alphabet);
            String second = randomKey(rand, alphabet);
            if (first.equals(second))
                continue;
            String left = first.compareTo(second) < 0 ? first : second;
            String right = first.compareTo(second) < 0 ? second : first;
            // An exclusive start is after the branch of its key, thus after the end if the end is in that branch.
            boolean leftInclusive = rand.nextBoolean() || right.startsWith(left);
            boolean rightInclusive = rand.nextBoolean();
            trie.check = true;
            trie.apply(RangeTrie.range(hex(left), leftInclusive, hex(right), rightInclusive, VERSION, TestRangeState.covering(10)),
                       TestRangeState::upsert,
                       v -> false);
            trie.check = false;
            String description = "Existing " + markers + " applying " + left + (leftInclusive ? " inclusive" : "") +
                                 " to " + right + (rightInclusive ? " inclusive" : "");
            assertNull(description + ": " + trie.failure, trie.failure);
            try
            {
                TestRangeState.verify(TestRangeState.toList(trie, Direction.FORWARD));
            }
            catch (AssertionError e)
            {
                throw new AssertionError(description + " results in " + TestRangeState.toList(trie, Direction.FORWARD), e);
            }
        }
    }

    /// The case from the review applied to the deletion branch of a deletion-aware trie.
    @Test
    public void testDeletionOverSeveralNodes() throws TrieSpaceExhaustedException
    {
        WalkingOnWriteDeletionAwareTrie trie = new WalkingOnWriteDeletionAwareTrie();
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker>.Mutator<LivePoint, DeletionMarker> mutator =
            trie.mutator(DataPoint::combineLive,
                         DataPoint::combineDeletion,
                         DataPoint::deleteLive,
                         DataPoint::deleteLive,
                         true,
                         v -> false);
        mutator.apply(DeletionAwareTrie.deletedRange(ByteComparable.EMPTY, hex("10"), hex("3020"), VERSION,
                                                     new DeletionMarker(ByteComparable.EMPTY, 1, 1)));
        mutator.apply(DeletionAwareTrie.deletedRange(ByteComparable.EMPTY, hex("3050"), hex("60"), VERSION,
                                                     new DeletionMarker(ByteComparable.EMPTY, 2, 2)));
        trie.check = true;
        mutator.apply(DeletionAwareTrie.deletedRange(ByteComparable.EMPTY, hex("3030"), hex("40"), VERSION,
                                                     new DeletionMarker(ByteComparable.EMPTY, 3, 3)));
        trie.check = false;
        assertNull(trie.failure, trie.failure);
        assertTrue(trie.checks > 0);
    }

    private static void apply(WalkingOnWriteRangeTrie trie, String left, String right, int value) throws TrieSpaceExhaustedException
    {
        trie.check = true;
        trie.apply(RangeTrie.range(hex(left), true, hex(right), false, VERSION, TestRangeState.covering(value)),
                   TestRangeState::upsert,
                   v -> false);
        trie.check = false;
        assertNull(trie.failure, trie.failure);
        TestRangeState.verify(TestRangeState.toList(trie, Direction.FORWARD));
    }

    private static String randomKey(Random rand, int[] alphabet)
    {
        StringBuilder key = new StringBuilder();
        int length = 1 + rand.nextInt(3);
        for (int i = 0; i < length; ++i)
            key.append(String.format("%02x", alphabet[rand.nextInt(alphabet.length)]));
        return key.toString();
    }

    private static void put(InMemoryRangeTrie<TestRangeState> trie, TestRangeState... markers) throws TrieSpaceExhaustedException
    {
        for (TestRangeState marker : markers)
            trie.putRecursive(marker.position, marker, marker.appliesAfter, (existing, update) -> update);
    }

    private static TestRangeState from(String key, int value)
    {
        return new TestRangeState(hex(key), false, -1, value);
    }

    private static TestRangeState to(String key, int value)
    {
        return new TestRangeState(hex(key), false, value, -1);
    }

    private static ByteComparable hex(String s)
    {
        return ByteComparable.preencoded(VERSION, ByteBufferUtil.hexToBytes(s));
    }

    /// A range trie that walks itself after every volatile write while `check` is set, and records the first state
    /// that is not a valid set of ranges.
    static class WalkingOnWriteRangeTrie extends InMemoryRangeTrie<TestRangeState>
    {
        boolean check = false;
        int checks = 0;
        String failure = null;

        WalkingOnWriteRangeTrie()
        {
            super(VERSION, BufferType.ON_HEAP, ExpectedLifetime.SHORT, null);
        }

        @Override
        protected void putIntVolatile(int pos, int value)
        {
            super.putIntVolatile(pos, value);
            if (!check || failure != null)
                return;
            ++checks;
            List<TestRangeState> visible = null;
            try
            {
                visible = TestRangeState.toList(this, Direction.FORWARD);
                TestRangeState.verify(visible);
            }
            catch (Throwable t)
            {
                failure = "After a write to " + pos + " a reader sees " + visible + ": " + t;
            }
        }
    }

    /// A deletion-aware trie that walks itself after every volatile write while `check` is set, and records the first
    /// state whose deletions are not a valid set of ranges.
    static class WalkingOnWriteDeletionAwareTrie extends InMemoryDeletionAwareTrie<LivePoint, DeletionMarker>
    {
        boolean check = false;
        int checks = 0;
        String failure = null;

        WalkingOnWriteDeletionAwareTrie()
        {
            super(VERSION, null, BufferType.ON_HEAP, ExpectedLifetime.SHORT, null);
        }

        @Override
        protected void putIntVolatile(int pos, int value)
        {
            super.putIntVolatile(pos, value);
            if (!check || failure != null)
                return;
            ++checks;
            List<DataPoint> visible = null;
            try
            {
                visible = DataPoint.toList(this);
                DataPoint.verify(visible);
            }
            catch (Throwable t)
            {
                failure = "After a write to " + pos + " a reader sees " + visible + ": " + t;
            }
        }
    }
}
