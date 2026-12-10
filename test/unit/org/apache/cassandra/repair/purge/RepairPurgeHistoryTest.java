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

package org.apache.cassandra.repair.purge;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.repair.purge.RepairPurgeHistory.Segment;

import static org.apache.cassandra.config.CassandraRelevantProperties.PARTITIONER;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.range;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.t;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.EMPTY;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.NEVER;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.add;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.ofCoveredSegments;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class RepairPurgeHistoryTest
{
    static
    {
        PARTITIONER.setString(Murmur3Partitioner.class.getName());
        DatabaseDescriptor.daemonInitialization();
    }

    private static final UUID A = new UUID(0, 1);
    private static final UUID B = new UUID(0, 2);
    private static final UUID C = new UUID(0, 3);
    private static final UUID E = new UUID(0, 5);
    private static final Set<UUID> ABC = ImmutableSet.of(A, B, C);
    private static final Set<UUID> ABE = ImmutableSet.of(A, B, E);
    private static final Set<UUID> BCE = ImmutableSet.of(B, C, E);

    private static Token minToken()
    {
        return Murmur3Partitioner.instance.getMinimumToken();
    }

    @SafeVarargs
    private static List<Range<Token>> ranges(Range<Token>... ranges)
    {
        return Arrays.asList(ranges);
    }

    private static List<Token> tokens(long... tokens)
    {
        List<Token> list = new ArrayList<>(tokens.length);
        for (long token : tokens)
            list.add(t(token));
        return list;
    }

    @Test
    public void emptyIsNever()
    {
        assertEquals(NEVER, EMPTY.repairedBefore(t(5)));
        assertBoundIs("empty", NEVER, EMPTY.effectiveFor(tokens(), tk -> ABC, A));
    }

    @Test
    public void historyIsNotABound()
    {
        // the raw history ignores participants, so only an effectiveFor result may limit purging
        assertFalse(RepairPurgeBound.class.isAssignableFrom(RepairPurgeHistory.class));
    }

    @Test
    public void unrestrictedCoversEverythingAndNothingCoveredNothing()
    {
        assertBoundIs("UNRESTRICTED", Long.MAX_VALUE, RepairPurgeBound.UNRESTRICTED);
        assertBoundIs("NOTHING_COVERED", NEVER, RepairPurgeBound.NOTHING_COVERED);
    }

    private static void assertBoundIs(String name, long coveredBefore, RepairPurgeBound bound)
    {
        assertEquals(name, coveredBefore, bound.coveredBefore(t(5)));
        assertEquals(name, coveredBefore, bound.minCoveredBefore(t(5), t(50)));
        assertEquals(name, coveredBefore, bound.minCoveredBefore());
    }

    @Test
    public void addCoversRangeOnly()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 20)), 100, ABC);
        assertEquals(100, h.repairedBefore(t(15)));
        assertEquals(100, h.repairedBefore(t(20)));   // right-inclusive
        assertEquals(NEVER, h.repairedBefore(t(10))); // left-exclusive
        assertEquals(NEVER, h.repairedBefore(t(21)));
    }

    @Test
    public void fullRingAddCoversEveryToken()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(new Range<>(minToken(), minToken())), 100, ABC);
        assertEquals(100, h.repairedBefore(minToken()));
        assertEquals(100, h.repairedBefore(t(Long.MIN_VALUE + 1)));
        assertEquals(100, h.repairedBefore(t(0)));
        assertEquals(100, h.repairedBefore(t(Long.MAX_VALUE)));
        assertEquals(ImmutableList.of(new Segment(minToken(), minToken(), 100, ABC)), h.coveredSegments());
        assertEquals(h, ofCoveredSegments(h.coveredSegments()));

        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), tk -> ABC, A);
        assertEquals(100, bound.coveredBefore(minToken()));
        assertEquals(100, bound.minCoveredBefore(t(5), t(25)));
        assertEquals(100, bound.minCoveredBefore());
    }

    @Test
    public void severalDisjointRangesInOneAdd()
    {
        // given out of order, the last one wrapping past the minimum token
        RepairPurgeHistory h = add(EMPTY, ranges(range(30, 40), range(10, 20), range(90, 5)), 100, ABC);
        assertEquals(100, h.repairedBefore(t(15)));
        assertEquals(100, h.repairedBefore(t(35)));
        assertEquals(100, h.repairedBefore(t(95)));
        assertEquals(100, h.repairedBefore(minToken()));
        assertEquals(100, h.repairedBefore(t(5)));
        assertEquals(NEVER, h.repairedBefore(t(7)));
        assertEquals(NEVER, h.repairedBefore(t(10)));
        assertEquals(NEVER, h.repairedBefore(t(25)));
        assertEquals(NEVER, h.repairedBefore(t(50)));
        assertEquals(add(add(add(EMPTY, ranges(range(10, 20)), 100, ABC), ranges(range(30, 40)), 100, ABC), ranges(range(90, 5)), 100, ABC), h);
    }

    @Test
    public void olderRecordDoesNotRegress()
    {
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(10, 20)), 200, ABC), ranges(range(10, 20)), 100, ABC);
        assertEquals(200, h.repairedBefore(t(15)));
    }

    @Test
    public void partialOverlapKeepsMaxPerSubRange()
    {
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(10, 30)), 100, ABC), ranges(range(20, 40)), 200, ABC);
        assertEquals(100, h.repairedBefore(t(15)));
        assertEquals(200, h.repairedBefore(t(25)));
        assertEquals(200, h.repairedBefore(t(35)));
        assertEquals(NEVER, h.repairedBefore(t(45)));
    }

    @Test
    public void participantsFollowTheKeptEntry()
    {
        // the older ABE record loses on (20, 30], so the ABC entry stays valid for an ABC ring
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(10, 30)), 200, ABC), ranges(range(20, 30)), 100, ABE);
        RepairPurgeBound eff = h.effectiveFor(tokens(30), tk -> ABC, A);
        assertEquals(200, eff.coveredBefore(t(15)));
        assertEquals(200, eff.coveredBefore(t(25)));

        // the newer ABE record wins on (20, 30] and brings its participants with it
        h = add(add(EMPTY, ranges(range(10, 30)), 100, ABC), ranges(range(20, 30)), 200, ABE);
        eff = h.effectiveFor(tokens(30), tk -> ABC, A);
        assertEquals(100, eff.coveredBefore(t(15)));
        assertEquals(NEVER, eff.coveredBefore(t(25)));
    }

    @Test
    public void tieTakesTheAddedEntry()
    {
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(10, 30)), 100, ABC), ranges(range(10, 30)), 100, ABE);
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABE), h);
        assertNotEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC), h);
    }

    @Test
    public void spanMinimum()
    {
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(10, 20)), 100, ABC), ranges(range(20, 30)), 200, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(), tk -> ABC, A);
        assertEquals(100, bound.minCoveredBefore(t(15), t(25)));
        assertEquals(200, bound.minCoveredBefore(t(25), t(30)));
        assertEquals(NEVER, bound.minCoveredBefore(t(15), t(35)));
    }

    @Test
    public void wrapAround()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(90, 10)), 100, ABC); // wraps past the minimum token
        assertEquals(100, h.repairedBefore(t(95)));
        assertEquals(100, h.repairedBefore(t(5)));
        assertEquals(100, h.repairedBefore(minToken()));
        assertEquals(NEVER, h.repairedBefore(t(50)));
        RepairPurgeBound bound = h.effectiveFor(tokens(), tk -> ABC, A);
        assertEquals(100, bound.minCoveredBefore(t(95), t(5)));
        assertEquals(NEVER, bound.minCoveredBefore(t(5), t(95)));
    }

    @Test
    public void wrappingSpanWithinOneSegment()
    {
        // one segment for the whole ring: a span wrapping past its end stays within it
        RepairPurgeHistory fullRing = add(EMPTY, ranges(new Range<>(minToken(), minToken())), 100, ABC);
        assertEquals(100, fullRing.effectiveFor(tokens(), tk -> ABC, A).minCoveredBefore(t(50), t(40)));

        // both ends in the covered (10, 30], but the span wraps through the rest of the ring
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 30)), 100, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(), tk -> ABC, A);
        assertEquals(100, bound.minCoveredBefore(t(15), t(25)));
        assertEquals(NEVER, bound.minCoveredBefore(t(25), t(15)));
    }

    @Test
    public void spanAcrossPieceWithInvalidEntryIsNever()
    {
        // (10, 20] has an entry, recorded by ABC, but its replicas are now ABE: A still replicates it
        RepairPurgeHistory h = add(EMPTY, ranges(range(0, 30)), 100, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), tk -> tk.equals(t(20)) ? ABE : ABC, A);
        assertEquals(100, h.repairedBefore(t(15)));
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(NEVER, bound.minCoveredBefore(t(5), t(25)));
        assertEquals(NEVER, bound.minCoveredBefore(t(12), t(18)));
        assertEquals(100, bound.minCoveredBefore(t(21), t(29)));
    }

    @Test
    public void effectiveDropsChangedReplicaSet()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 30)), 100, ABC);
        assertEquals(100, h.repairedBefore(t(15)));
        RepairPurgeBound eff = h.effectiveFor(tokens(10, 20, 30), tk -> tk.equals(t(20)) ? ABE : ABC, A);
        assertEquals(NEVER, eff.coveredBefore(t(15)));
        assertEquals(100, eff.coveredBefore(t(25)));
    }

    @Test
    public void effectiveDropsPending()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 30)), 100, ABC);
        RepairPurgeBound eff = h.effectiveFor(tokens(10, 30), tk -> null, A);
        assertEquals(NEVER, eff.coveredBefore(t(15)));
    }

    @Test
    public void effectiveWrapAround()
    {
        // ring ranges (10, 50] and the wrapping (50, 10]; the history covers (90, 10], inside the wrapping one
        RepairPurgeHistory h = add(EMPTY, ranges(range(90, 10)), 100, ABC);
        Function<Token, Set<UUID>> wrappingRangeChanged = tk -> tk.compareTo(t(10)) > 0 && tk.compareTo(t(50)) <= 0
                                                                ? ABC
                                                                : ABE;

        RepairPurgeBound unchanged = h.effectiveFor(tokens(10, 50), tk -> ABC, A);
        assertEquals(100, unchanged.coveredBefore(t(95)));
        assertEquals(100, unchanged.coveredBefore(t(5)));
        assertEquals(100, unchanged.minCoveredBefore(t(95), t(5)));

        RepairPurgeBound changed = h.effectiveFor(tokens(10, 50), wrappingRangeChanged, A);
        assertEquals(NEVER, changed.coveredBefore(t(95)));
        assertEquals(NEVER, changed.coveredBefore(t(5)));
    }

    /**
     * Ring ranges (MIN, 10], (10, 20], (20, 30] and (30, MIN]; the local node A replicates all of them but (10, 20].
     */
    private static Set<UUID> replicasWithAGap(Token token)
    {
        return token.equals(t(20)) ? BCE : ABC;
    }

    @Test
    public void spanSkipsPiecesNotReplicatedHere()
    {
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(0, 10)), 100, ABC), ranges(range(20, 30)), 200, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), RepairPurgeHistoryTest::replicasWithAGap, A);
        assertEquals(100, bound.minCoveredBefore(t(5), t(25)));
        assertEquals(200, bound.minCoveredBefore(t(15), t(25)));
    }

    @Test
    public void spanWithUncoveredReplicatedPieceIsNever()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(0, 10)), 100, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), RepairPurgeHistoryTest::replicasWithAGap, A);
        assertEquals(NEVER, bound.minCoveredBefore(t(5), t(25)));
    }

    @Test
    public void spanNotReplicatedHereIsUnrestricted()
    {
        RepairPurgeBound bound = EMPTY.effectiveFor(tokens(10, 20, 30), RepairPurgeHistoryTest::replicasWithAGap, A);
        assertEquals(Long.MAX_VALUE, bound.minCoveredBefore(t(12), t(18)));
        assertEquals(NEVER, bound.minCoveredBefore(t(12), t(25)));
    }

    @Test
    public void ringMinimumTakesEveryPieceReplicatedHere()
    {
        // the minimum is in the piece running to the end of the ring; (10, 20] is left out
        RepairPurgeHistory h = add(add(add(EMPTY, ranges(new Range<>(minToken(), t(10))), 300, ABC),
                                       ranges(range(20, 30)), 200, ABC),
                                   ranges(new Range<>(t(30), minToken())), 100, ABC);
        assertEquals(100, h.effectiveFor(tokens(10, 20, 30), RepairPurgeHistoryTest::replicasWithAGap, A).minCoveredBefore());

        // the piece running from the minimum token is not covered
        h = add(EMPTY, ranges(range(20, 30), new Range<>(t(30), minToken())), 100, ABC);
        assertEquals(NEVER, h.effectiveFor(tokens(10, 20, 30), RepairPurgeHistoryTest::replicasWithAGap, A).minCoveredBefore());

        // nothing replicated here
        assertEquals(Long.MAX_VALUE, EMPTY.effectiveFor(tokens(10, 20, 30), tk -> BCE, A).minCoveredBefore());
    }

    @Test
    public void pieceWithoutReplicasIsNotSkipped()
    {
        // replicasOf gives null for (10, 20], as for a piece in a topology change involving A, or with a replica whose
        // host id is not known: A is not among its natural replicas, but the piece is not skipped
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(0, 10)), 100, ABC), ranges(range(20, 30)), 200, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), tk -> tk.equals(t(20)) ? null : ABC, A);
        assertEquals(NEVER, bound.minCoveredBefore(t(5), t(25)));
        assertEquals(NEVER, bound.minCoveredBefore(t(12), t(18)));
    }

    @Test
    public void pieceOnlyThisNodeReplicatesIsNever()
    {
        // A alone replicates (10, 20], where the entry recorded by ABC no longer applies
        Function<Token, Set<UUID>> aloneInTheMiddle = tk -> tk.equals(t(20)) ? ImmutableSet.of(A) : ABC;
        RepairPurgeHistory h = add(EMPTY, ranges(range(0, 30)), 100, ABC);
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), aloneInTheMiddle, A);
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(100, bound.coveredBefore(t(5)));
        assertEquals(NEVER, bound.minCoveredBefore(t(12), t(18)));
        assertEquals(NEVER, bound.minCoveredBefore(t(5), t(25)));

        // the only replica of every piece
        assertEquals(NEVER, EMPTY.effectiveFor(tokens(10, 20, 30), tk -> ImmutableSet.of(A), A).minCoveredBefore());
    }

    /**
     * No repair records an entry of one participant, as a repair has at least two; one that was recorded would cover
     * nothing, even where its participant is the only replica.
     */
    @Test
    public void entryOfOneParticipantIsNever()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 30)), 100, ImmutableSet.of(A));
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), tk -> ImmutableSet.of(A), A);
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(NEVER, bound.minCoveredBefore(t(12), t(28)));
        assertEquals(NEVER, bound.minCoveredBefore());
    }

    @Test
    public void emptyReplicaSetIsNever()
    {
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 30)), 100, ImmutableSet.of());
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 30), tk -> ImmutableSet.of(), A);
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(NEVER, bound.minCoveredBefore(t(12), t(18)));
    }

    @Test
    public void tokenNotReplicatedHereIsNever()
    {
        // recorded by the replicas of (10, 20], which do not include A
        RepairPurgeHistory h = add(EMPTY, ranges(range(10, 20)), 100, BCE);
        RepairPurgeBound bound = h.effectiveFor(tokens(10, 20, 30), RepairPurgeHistoryTest::replicasWithAGap, A);
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(Long.MAX_VALUE, bound.minCoveredBefore(t(12), t(18)));
    }

    @Test
    public void coveredSegmentsRoundTrip()
    {
        // from the start of the ring, a gap, to the end of the ring
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(90, 10)), 100, ABC), ranges(range(20, 30)), 200, ABE);
        List<Segment> segments = ImmutableList.of(new Segment(minToken(), t(10), 100, ABC),
                                                  new Segment(t(20), t(30), 200, ABE),
                                                  new Segment(t(90), minToken(), 100, ABC));
        assertEquals(segments, h.coveredSegments());
        assertEquals(h, ofCoveredSegments(segments));
        assertEquals(h, ofCoveredSegments(Lists.reverse(segments)));

        // adjacent segments, with no gap at either end of the ring
        h = add(add(EMPTY, ranges(range(10, 20)), 100, ABC), ranges(range(20, 10)), 200, ABE);
        assertEquals(h, ofCoveredSegments(h.coveredSegments()));

        // an entry with no participants is an entry
        h = add(EMPTY, ranges(range(10, 20)), 100, ImmutableSet.of());
        assertEquals(1, h.coveredSegments().size());
        assertEquals(h, ofCoveredSegments(h.coveredSegments()));

        assertEquals(ImmutableList.of(), EMPTY.coveredSegments());
        assertEquals(EMPTY, ofCoveredSegments(ImmutableList.of()));
    }

    /**
     * Segments that no history gives together, as the rows of the history table can be when a save is shadowed in
     * part, load as a history that is behind: a segment overlapping the one before it in token order is left out.
     */
    @Test
    public void segmentsOverlappingOthersAreLeftOut()
    {
        Segment first = new Segment(t(10), t(30), 100, ABC);
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC),
                     ofCoveredSegments(ImmutableList.of(new Segment(t(20), t(40), 200, ABE), first)));
        // from the start of the ring, and to its end, after other segments
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC),
                     ofCoveredSegments(ImmutableList.of(first, new Segment(minToken(), t(40), 200, ABE))));
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC),
                     ofCoveredSegments(ImmutableList.of(first, new Segment(t(20), minToken(), 200, ABE))));
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC),
                     ofCoveredSegments(ImmutableList.of(first, new Segment(minToken(), minToken(), 200, ABE))));
        // not ending after it starts
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC),
                     ofCoveredSegments(ImmutableList.of(first, new Segment(t(50), t(40), 200, ABE))));
        assertEquals(EMPTY, ofCoveredSegments(ImmutableList.of(new Segment(t(40), t(40), 200, ABE))));
    }

    /**
     * Whatever rows of the saves of a history are left in the table, at most one for each end, they load as no more
     * than one of the saves recorded at each token.
     */
    @Test
    public void anyRowsOfSavesLoadAsRecorded()
    {
        Random random = new Random(20261211);
        List<Set<UUID>> participants = ImmutableList.of(ABC, ABE, BCE, ImmutableSet.of());
        for (int i = 0; i < 1000; ++i)
        {
            // the history after each of a few records
            List<RepairPurgeHistory> saves = new ArrayList<>();
            RepairPurgeHistory history = EMPTY;
            for (int record = random.nextInt(6); record >= 0; --record)
            {
                history = add(history, ranges(new Range<>(randomBound(random), randomBound(random))), random.nextInt(10),
                              participants.get(random.nextInt(participants.size())));
                saves.add(history);
            }

            // for each end, the row of one of the saves, or none
            Map<Token, List<Segment>> rowsByEnd = new LinkedHashMap<>();
            for (RepairPurgeHistory save : saves)
            {
                for (Segment segment : save.coveredSegments())
                    rowsByEnd.computeIfAbsent(segment.end, end -> new ArrayList<>()).add(segment);
            }
            List<Segment> rows = new ArrayList<>();
            for (List<Segment> rowsOfEnd : rowsByEnd.values())
            {
                int left = random.nextInt(rowsOfEnd.size() + 1);
                if (left < rowsOfEnd.size())
                    rows.add(rowsOfEnd.get(left));
            }

            assertCoversOnlyAsRecorded(ofCoveredSegments(rows), saves);
        }
    }

    /**
     * One of ten tokens, negative and positive, or the minimum token.
     */
    private static Token randomBound(Random random)
    {
        int bound = random.nextInt(11);
        return bound == 10 ? minToken() : t(bound * 10 - 50);
    }

    @Test
    public void adjacentEqualSegmentsMerge()
    {
        RepairPurgeHistory h = add(add(EMPTY, ranges(range(10, 20)), 100, ABC), ranges(range(20, 30)), 100, ABC);
        assertEquals(add(EMPTY, ranges(range(10, 30)), 100, ABC), h);
    }

    /**
     * Asserts that at every token {@code loaded} has no entry, or the entry one of {@code recorded} has there.
     */
    static void assertCoversOnlyAsRecorded(RepairPurgeHistory loaded, List<RepairPurgeHistory> recorded)
    {
        // the histories are all constant between their bounds, so a token at and one just after each bound is enough
        SortedSet<Token> tokens = new TreeSet<>();
        tokens.add(minToken());
        for (RepairPurgeHistory history : Iterables.concat(ImmutableList.of(loaded), recorded))
        {
            for (Segment segment : history.coveredSegments())
            {
                for (Token bound : ImmutableList.of(segment.start, segment.end))
                {
                    if (bound.isMinimum())
                        continue;
                    tokens.add(bound);
                    tokens.add(t((Long) bound.getTokenValue() + 1));
                }
            }
        }

        // each history is read through its segments and through repairedBefore, so that the two views check each other
        for (Token token : tokens)
        {
            Segment covering = segmentAt(loaded, token);
            assertEquals("at " + token + ", " + loaded + " is not covered as its segments tell",
                         covering == null ? NEVER : covering.repairedBefore, loaded.repairedBefore(token));
            if (covering == null)
                continue;
            assertTrue("at " + token + ", " + loaded + " covers what none of " + recorded + " recorded",
                       recorded.stream()
                               .anyMatch(history -> {
                                   Segment segment = segmentAt(history, token);
                                   return segment != null && segment.repairedBefore == covering.repairedBefore
                                          && segment.participants.equals(covering.participants)
                                          && history.repairedBefore(token) == covering.repairedBefore;
                               }));
        }
    }

    /**
     * The covered segment of the history that the token is in, or null. The minimum token is in the first segment.
     */
    private static Segment segmentAt(RepairPurgeHistory history, Token token)
    {
        for (Segment segment : history.coveredSegments())
        {
            if ((segment.start.isMinimum() || token.compareTo(segment.start) > 0)
                && (segment.end.isMinimum() || token.compareTo(segment.end) <= 0))
                return segment;
        }
        return null;
    }
}
