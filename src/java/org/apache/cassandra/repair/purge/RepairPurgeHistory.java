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
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/**
 * An immutable record of the token ranges successful full repairs have covered: for each range, the time before which
 * its deletions were covered and the host ids of the replicas that took part in that repair.
 * <p>
 * Modelled on {@link org.apache.cassandra.service.paxos.PaxosRepairHistory}, the ring is split into segments by sorted
 * upper bounds, for example:
 * <pre>
 *   tokenInclusiveUpperBound = [ t1, t2, t3 ]
 *   entries                  = [ none, e2, none, e4 ]
 * </pre>
 * corresponds to
 * <pre>
 *   (MIN, t1] =&gt; none
 *   (t1, t2]  =&gt; e2
 *   (t2, t3]  =&gt; none
 *   (t3, MIN] =&gt; e4
 * </pre>
 * As there, the minimum token itself is looked up in the first segment. Adjacent segments never have equal entries.
 * <p>
 * The history is deliberately not a {@link RepairPurgeBound}: an entry only proves coverage while its participants
 * are still the replicas of its range. After a replacement, for instance, a range keeps the coverage recorded by a
 * replica set that no longer owns it, and the new replica may lack the deletions. Only the result of
 * {@link #effectiveFor}, which drops such entries, may limit purging.
 */
public final class RepairPurgeHistory
{
    public static final long NEVER = Long.MIN_VALUE;
    public static final RepairPurgeHistory EMPTY = new RepairPurgeHistory(new Token[0], new Entry[]{ Entry.NONE });

    private final Token[] tokenInclusiveUpperBound;
    private final Entry[] entries; // one longer than tokenInclusiveUpperBound, the last running to the end of the ring

    private RepairPurgeHistory(Token[] tokenInclusiveUpperBound, Entry[] entries)
    {
        assert entries.length == tokenInclusiveUpperBound.length + 1;
        this.tokenInclusiveUpperBound = tokenInclusiveUpperBound;
        this.entries = entries;
    }

    /**
     * What was recorded for the token, ignoring participants. For inspection and tests, never for purging: use
     * {@link #effectiveFor} for that.
     */
    public long repairedBefore(Token token)
    {
        return entryFor(token).repairedBefore;
    }

    /**
     * Records a repair of {@code ranges} that covered the deletions before {@code repairedBefore}, run by
     * {@code participants}. Each sub-range keeps the entry with the larger {@code repairedBefore}, so an older record
     * arriving later does not regress a range. On a tie the added entry wins, as the one recorded last.
     */
    public static RepairPurgeHistory add(RepairPurgeHistory history, Collection<Range<Token>> ranges,
                                         long repairedBefore, Set<UUID> participants)
    {
        Entry entry = new Entry(repairedBefore, participants);
        Builder added = new Builder();
        Entry last = Entry.NONE;
        // normalized ranges are sorted and apart; only the first can start, and the last end, at the minimum token
        for (Range<Token> range : Range.normalize(ranges))
        {
            if (!range.left.isMinimum())
                added.append(range.left, Entry.NONE);

            if (range.right.isMinimum())
                last = entry;
            else
                added.append(range.right, entry);
        }

        return merge(history, added.build(last));
    }

    /**
     * The bound this history places on the node with host id {@code localHostId}. An entry stays valid only where its
     * participants, more than one, are the replicas {@code replicasOf} returns and include this node; it becomes NEVER
     * elsewhere, and wherever {@code replicasOf} returns null or no replicas. Span minimums leave out the pieces of the
     * ring whose replicas do not include this node.
     * <p>
     * The node must be in the ring with its tokens: one that is not replicates nothing, and span minimums would leave
     * out every piece. {@link TableRepairPurgeHistory#effective} uses {@link RepairPurgeBound#NOTHING_COVERED} instead.
     * <p>
     * The segments are first split at {@code sortedRingTokens}, so that every piece lies inside a single ring range and
     * is tested with {@code replicasOf} of its inclusive upper bound; that is the minimum token for the piece running
     * to the end of the ring.
     */
    RepairPurgeBound effectiveFor(List<Token> sortedRingTokens, Function<Token, Set<UUID>> replicasOf, UUID localHostId)
    {
        Builder valid = new Builder();
        Builder validInSpans = new Builder();
        for (Token bound : unionOfBounds(tokenInclusiveUpperBound, sortedRingTokens))
        {
            Entry entry = entryFor(bound);
            Set<UUID> replicas = replicasOf.apply(bound);
            valid.append(bound, effective(entry, replicas, localHostId));
            validInSpans.append(bound, effectiveInSpans(entry, replicas, localHostId));
        }

        Token minimum = DatabaseDescriptor.getPartitioner().getMinimumToken();
        Set<UUID> replicas = replicasOf.apply(minimum);
        return new EffectiveBound(valid.build(effective(lastEntry(), replicas, localHostId)),
                                  validInSpans.build(effectiveInSpans(lastEntry(), replicas, localHostId)));
    }

    /**
     * The segments that have an entry, in token order. The segments without one are left out: they cover nothing.
     */
    public List<Segment> coveredSegments()
    {
        Token minimum = DatabaseDescriptor.getPartitioner().getMinimumToken();
        List<Segment> segments = new ArrayList<>();
        for (int i = 0; i < entries.length; ++i)
        {
            if (entries[i].equals(Entry.NONE))
                continue;

            Token start = i == 0 ? minimum : tokenInclusiveUpperBound[i - 1];
            Token end = i < size() ? tokenInclusiveUpperBound[i] : minimum;
            segments.add(new Segment(start, end, entries[i].repairedBefore, entries[i].participants));
        }
        return segments;
    }

    /**
     * The history whose covered segments are {@code segments}, given in any order. A segment that overlaps the one
     * before it in token order, or that does not end after it starts, is not one {@link #coveredSegments} gives, and is
     * left out: each segment is coverage a repair recorded, so leaving one out only leaves the history behind.
     */
    public static RepairPurgeHistory ofCoveredSegments(Collection<Segment> segments)
    {
        List<Segment> sorted = new ArrayList<>(segments);
        // the segment running to the end of the ring last
        sorted.sort(Comparator.comparing((Segment segment) -> segment.end.isMinimum())
                              .thenComparing(segment -> segment.end));

        Builder builder = new Builder();
        Token end = DatabaseDescriptor.getPartitioner().getMinimumToken();
        for (Segment segment : sorted)
        {
            boolean toEndOfRing = segment.end.isMinimum();
            if (segment.start.compareTo(end) < 0 || (!toEndOfRing && segment.end.compareTo(segment.start) <= 0))
                continue;

            if (segment.start.compareTo(end) > 0)
                builder.append(segment.start, Entry.NONE);

            Entry entry = new Entry(segment.repairedBefore, segment.participants);
            if (toEndOfRing)
                return builder.build(entry);

            builder.append(segment.end, entry);
            end = segment.end;
        }
        return builder.build(Entry.NONE);
    }

    private static RepairPurgeHistory merge(RepairPurgeHistory existing, RepairPurgeHistory added)
    {
        Builder builder = new Builder();
        List<Token> addedBounds = Arrays.asList(added.tokenInclusiveUpperBound);
        for (Token bound : unionOfBounds(existing.tokenInclusiveUpperBound, addedBounds))
            builder.append(bound, later(existing.entryFor(bound), added.entryFor(bound)));

        return builder.build(later(existing.lastEntry(), added.lastEntry()));
    }

    private static Entry later(Entry existing, Entry added)
    {
        return existing.repairedBefore > added.repairedBefore ? existing : added;
    }

    /**
     * An entry of a single participant is never valid: a repair has at least two participants, so none records one, and
     * no repair can cover a range that only one node holds.
     */
    private static Entry effective(Entry entry, Set<UUID> replicas, UUID localHostId)
    {
        if (replicas != null && replicas.contains(localHostId) && entry.participants.size() > 1
            && entry.participants.equals(replicas))
            return entry;
        return Entry.NONE;
    }

    /**
     * As {@link #effective}, except that a piece whose replicas are known, at least one, and do not include this node is
     * left out of span minimums.
     */
    private static Entry effectiveInSpans(Entry entry, Set<UUID> replicas, UUID localHostId)
    {
        if (replicas != null && !replicas.isEmpty() && !replicas.contains(localHostId))
            return Entry.NOT_REPLICATED_HERE;
        return effective(entry, replicas, localHostId);
    }

    /**
     * The distinct bounds of both, in token order. The minimum token is left out: it is where every history already
     * starts and ends.
     */
    private static SortedSet<Token> unionOfBounds(Token[] bounds, Collection<Token> moreBounds)
    {
        SortedSet<Token> union = new TreeSet<>(Arrays.asList(bounds));
        union.addAll(moreBounds);
        union.removeIf(Token::isMinimum);
        return union;
    }

    private int size()
    {
        return tokenInclusiveUpperBound.length;
    }

    private int indexForToken(Token token)
    {
        int idx = Arrays.binarySearch(tokenInclusiveUpperBound, token);
        return idx < 0 ? -1 - idx : idx;
    }

    private Entry entryFor(Token token)
    {
        return entries[indexForToken(token)];
    }

    private Entry lastEntry()
    {
        return entries[size()];
    }

    private long minRepairedBefore(int fromIndex, int toIndex)
    {
        long min = Long.MAX_VALUE;
        for (int i = fromIndex; i <= toIndex; ++i)
            min = Math.min(min, entries[i].repairedBefore);
        return min;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RepairPurgeHistory that = (RepairPurgeHistory) o;
        return Arrays.equals(tokenInclusiveUpperBound, that.tokenInclusiveUpperBound)
               && Arrays.equals(entries, that.entries);
    }

    @Override
    public int hashCode()
    {
        return 31 * Arrays.hashCode(tokenInclusiveUpperBound) + Arrays.hashCode(entries);
    }

    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder("RepairPurgeHistory{");
        String separator = "";
        for (int i = 0; i < entries.length; ++i)
        {
            if (entries[i].repairedBefore == NEVER)
                continue;

            sb.append(separator)
              .append('(').append(i == 0 ? "min" : tokenInclusiveUpperBound[i - 1])
              .append(", ").append(i == size() ? "min" : tokenInclusiveUpperBound[i])
              .append("]=").append(entries[i]);
            separator = ", ";
        }
        return sb.append('}').toString();
    }

    /**
     * A history reduced by {@link #effectiveFor} to the entries still valid for the ring.
     */
    private static final class EffectiveBound implements RepairPurgeBound
    {
        private final RepairPurgeHistory valid;
        // as valid, but Long.MAX_VALUE where this node is not a replica, so that span minimums leave those pieces out
        private final RepairPurgeHistory validInSpans;

        private EffectiveBound(RepairPurgeHistory valid, RepairPurgeHistory validInSpans)
        {
            this.valid = valid;
            this.validInSpans = validInSpans;
        }

        @Override
        public long coveredBefore(Token token)
        {
            return valid.repairedBefore(token);
        }

        @Override
        public long minCoveredBefore(Token first, Token last)
        {
            int from = validInSpans.indexForToken(first);
            int to = validInSpans.indexForToken(last);
            if (first.compareTo(last) <= 0)
                return validInSpans.minRepairedBefore(from, to);

            return Math.min(validInSpans.minRepairedBefore(from, validInSpans.size()), validInSpans.minRepairedBefore(0, to));
        }

        @Override
        public long minCoveredBefore()
        {
            return validInSpans.minRepairedBefore(0, validInSpans.size());
        }

        @Override
        public String toString()
        {
            return "EffectiveBound{valid=" + valid + ", inSpans=" + validInSpans + '}';
        }
    }

    private static final class Entry
    {
        static final Entry NONE = new Entry(NEVER, ImmutableSet.of());
        // only in span views, for a piece this node does not replicate
        static final Entry NOT_REPLICATED_HERE = new Entry(Long.MAX_VALUE, ImmutableSet.of());

        final long repairedBefore;
        final ImmutableSet<UUID> participants;

        Entry(long repairedBefore, Set<UUID> participants)
        {
            this.repairedBefore = repairedBefore;
            this.participants = ImmutableSet.copyOf(participants);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (!(o instanceof Entry)) return false;
            Entry that = (Entry) o;
            return repairedBefore == that.repairedBefore && participants.equals(that.participants);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(repairedBefore, participants);
        }

        @Override
        public String toString()
        {
            return repairedBefore + "/" + participants;
        }
    }

    /**
     * A segment {@code (start, end]} and its entry. The minimum token stands for the start of the ring as {@code start}
     * and for its end as {@code end}, as in a {@link Range}.
     */
    public static final class Segment
    {
        public final Token start;
        public final Token end;
        public final long repairedBefore;
        public final ImmutableSet<UUID> participants;

        public Segment(Token start, Token end, long repairedBefore, Set<UUID> participants)
        {
            this.start = start;
            this.end = end;
            this.repairedBefore = repairedBefore;
            this.participants = ImmutableSet.copyOf(participants);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (!(o instanceof Segment)) return false;
            Segment that = (Segment) o;
            return start.equals(that.start) && end.equals(that.end) && repairedBefore == that.repairedBefore
                   && participants.equals(that.participants);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(start, end, repairedBefore, participants);
        }

        @Override
        public String toString()
        {
            return "(" + start + ", " + end + "]=" + repairedBefore + "/" + participants;
        }
    }

    private static final class Builder
    {
        private final List<Token> tokenInclusiveUpperBound = new ArrayList<>();
        private final List<Entry> entries = new ArrayList<>();

        /**
         * Appends the segment running from the previous bound to {@code inclusiveUpperBound}, extending the previous
         * segment instead if it has the same entry.
         */
        void append(Token inclusiveUpperBound, Entry entry)
        {
            int tailIdx = entries.size() - 1;
            assert tailIdx < 0 || inclusiveUpperBound.compareTo(tokenInclusiveUpperBound.get(tailIdx)) > 0;
            if (tailIdx >= 0 && entry.equals(entries.get(tailIdx)))
            {
                tokenInclusiveUpperBound.set(tailIdx, inclusiveUpperBound);
            }
            else
            {
                tokenInclusiveUpperBound.add(inclusiveUpperBound);
                entries.add(entry);
            }
        }

        /**
         * Completes the history with the segment running from the last bound to the end of the ring.
         */
        RepairPurgeHistory build(Entry last)
        {
            int tailIdx = entries.size() - 1;
            if (tailIdx >= 0 && last.equals(entries.get(tailIdx)))
                tokenInclusiveUpperBound.remove(tailIdx);
            else
                entries.add(last);
            return new RepairPurgeHistory(tokenInclusiveUpperBound.toArray(new Token[0]),
                                          entries.toArray(new Entry[0]));
        }
    }
}
