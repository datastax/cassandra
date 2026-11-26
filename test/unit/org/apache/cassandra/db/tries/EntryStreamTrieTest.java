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
import java.util.stream.Collectors;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.DataPoint.fromList;
import static org.apache.cassandra.db.tries.DataPoint.toList;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.booleans;
import static org.quicktheories.generators.SourceDSL.integers;

/// Tests of [EntryStreamTrie], i.e. of [EntryStreamCursor] presenting a stream of entries as a basic deletion-aware
/// cursor. The streams used here list data points given in order and mark the root as the deletion branch root.
@RunWith(Parameterized.class)
public class EntryStreamTrieTest extends DeletionAwareTestBase
{
    /// The cursor must present the entries of the stream, with the intermediate positions leading to them, as a cursor
    /// over the same list does, whichever way the stream gives the keys of the entries.
    @Test
    public void testWalk()
    {
        qt().forAll(dataPointListGen(), integers().all())
            .checkAssert((points, seed) -> {
                List<BasicCursorWalks.Step> expected = BasicCursorWalks.walk(new BasicCursorTest.ListCursor(points, ByteComparable.EMPTY));
                assertEquals(expected, BasicCursorWalks.walk(trie(points, seed).basicCursor(Direction.FORWARD)));
                assertEquals(expected, BasicCursorWalks.walkMultiple(trie(points, seed).basicCursor(Direction.FORWARD)));
            });
    }

    /// `advanceToContent` without a receiver walks with `advanceMultiple(null)`, which must also advance when there is
    /// no receiver to give the bytes of the path to.
    @Test(timeout = 20000)
    public void testAdvanceToContentWithoutReceiver()
    {
        qt().forAll(dataPointListGen(), integers().all())
            .checkAssert((points, seed) -> {
                List<LivePoint> expected = points.stream()
                                                 .map(DataPoint::live)
                                                 .filter(p -> p != null)
                                                 .collect(Collectors.toList());
                List<LivePoint> actual = new ArrayList<>();
                try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = trie(points, seed).basicCursor(Direction.FORWARD))
                {
                    LivePoint content = cursor.advanceToContent(null);
                    while (content != null)
                    {
                        actual.add(content);
                        content = cursor.advanceToContent(null);
                    }
                }
                assertEquals(expected, actual);
            });
    }

    /// Applying an entry stream to an in-memory trie must have the same effect as merging its content.
    @Test
    public void testApply()
    {
        qt().forAll(dataPointPairGen(), integers().all(), booleans().all())
            .checkAssert((pair, seed, forceCopy) -> {
                List<DataPoint> existing = pair.get(0);
                List<DataPoint> update = pair.get(1);
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = fromList(existing, forceCopy, true);
                List<DataPoint> expected = toList(fromList(existing).mergeWith(fromList(update),
                                                                               LivePoint::combine,
                                                                               DeletionMarker::combine,
                                                                               DeletionMarker::applyTo,
                                                                               false));
                try
                {
                    trie.apply(trie(update, seed),
                               DataPoint::combineLive,
                               DataPoint::combineDeletion,
                               DataPoint::deleteLive,
                               DataPoint::deleteLive,
                               true,
                               v -> forceCopy);
                }
                catch (TrieSpaceExhaustedException e)
                {
                    throw new AssertionError(e);
                }
                assertEquals(expected, toList(trie));
            });
    }

    /// Processing a basic trie must close the cursor it walks, which closes the stream.
    @Test
    public void testProcessClosesCursor()
    {
        List<ListStream> streams = new ArrayList<>();
        List<DataPoint> points = List.of(livePoint(1, 1), livePoint(20, 2));
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie = EntryStreamTrie.from(dir -> {
                                                                                      ListStream stream = new ListStream(points, new Random(1));
                                                                                      streams.add(stream);
                                                                                      return stream;
                                                                                  },
                                                                                  VERSION);
        trie.dumpAsBasic();
        assertEquals(1, streams.size());
        assertTrue("The stream was not closed", streams.get(0).closed);
    }

    private static BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie(List<DataPoint> points, int seed)
    {
        return EntryStreamTrie.from(dir -> new ListStream(points, new Random(seed)), VERSION);
    }

    /// An entry stream over a sorted list of data points, preceded by an entry that marks the root as the root of the
    /// deletion branch. The keys are given by resetting the path to a random length up to the length of the prefix
    /// they share with the previous key, so that the stream repeats some of the bytes the cursor already has.
    static class ListStream implements EntryStreamTrie.EntryStream<LivePoint, DeletionMarker>
    {
        final List<DataPoint> points;
        final Random rand;
        int next = -1;
        byte[] previousKey = new byte[0];
        DataPoint current;
        boolean closed;

        ListStream(List<DataPoint> points, Random rand)
        {
            this.points = points;
            this.rand = rand;
        }

        @Override
        public int advance(EntryStreamTrie.BytesReceiver receiver)
        {
            assert !closed;
            if (next < 0)
            {
                next = 0;
                current = null;
                receiver.resetPathLength(0);
                return EntryStreamTrie.IS_DELETION_ROOT;
            }
            if (next >= points.size())
                return EntryStreamTrie.EXHAUSTED;

            current = points.get(next++);
            byte[] key = current.position().asByteComparableArray(VERSION);
            int common = 0;
            while (common < key.length && common < previousKey.length && key[common] == previousKey[common])
                ++common;
            int keep = rand.nextInt(common + 1);
            receiver.resetPathLength(keep);
            for (int i = keep; i < key.length; ++i)
                receiver.addPathByte(key[i] & 0xFF);
            previousKey = key;

            int features = 0;
            if (current.live() != null)
                features |= EntryStreamTrie.HAS_CONTENT;
            if (current.marker() != null)
                features |= EntryStreamTrie.HAS_DELETION;
            return features;
        }

        @Override
        public LivePoint content()
        {
            return current.live();
        }

        @Override
        public DeletionMarker deletion()
        {
            return current.marker();
        }

        @Override
        public void close()
        {
            closed = true;
        }
    }
}
