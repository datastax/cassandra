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

package org.apache.cassandra.index.sai.disk.v1.postings;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.DocIdSetBuilder;

import static com.google.common.base.Preconditions.checkState;

/**
 * A {@link PostingList} that merges more sorted posting lists than it keeps open into their union, which returns each
 * posting once. See {@link #merge}.
 * <p>
 * The walk reads each list from the source's first row on, and keeps open the {@code maxCapacity} lists with the
 * smallest postings, plus the one it is opening. It closes the others after it records their next posting and id,
 * 12 bytes each. All the postings below the bound, the smallest recorded posting or the posting after the last
 * returned one if that is larger, are in the open lists. When a read reaches the bound, or skips past it, the merge
 * refills the open lists at the read position: it reopens the recorded lists that may have a posting below the largest
 * head of the open lists, keeps open the {@code maxCapacity} lists with the smallest heads, and records the others
 * again. A recorded list of one row is not opened again, its record holds its row. Before each refill, the merge
 * estimates the cost of the refills and of the postings that the open lists read and skip after the first refill, in
 * postings read into a bit set: an open as {@link #OPEN_COST}, a posting of the open lists as {@link #QUEUE_COST}. When
 * the estimate passes half of what reading the lists into a bit set from the first row to the last row of the read
 * would cost, the merge reads them into a set of the rows from the read position to the last row of the read, which
 * serves the rest. So a read that stops soon after the open lists doesn't read the rest of its rows, and a read that
 * goes on pays for the refills before the switch. The walk records at most {@link #CLOSED_LISTS_PER_OPEN_LIST} times
 * {@code maxCapacity} lists: past them, it reads all the lists into the set at once. The set holds the sorted rows,
 * or a bit per row once the buffers of the postings read, duplicates included, take about a quarter of the bits of the
 * span.
 */
@NotThreadSafe
public final class LazyMergePostingList implements PostingList
{
    /** The cost of opening a posting list and advancing it, in postings read into the bit set. */
    private static final int OPEN_COST = 64;
    /** The cost of reading or skipping a posting of the open lists, in postings read into the bit set. */
    private static final int QUEUE_COST = 12;
    /** The refills and the open lists may spend the cost of the bit set divided by this, see the class doc. */
    private static final int REFILL_SHARE = 2;
    /** The walk records at most this times {@code maxCapacity} lists, about the memory of the open lists. */
    private static final int CLOSED_LISTS_PER_OPEN_LIST = 16;

    private final Source source;
    /** The total number of postings in all matching posting lists, including duplicate postings. */
    private final int size;
    /** The last posting that the open lists returned, or -1. */
    private int lastPosting = -1;
    /** The last row that the read selects, see {@link Rows#lastRow()}. */
    private final int lastRow;
    /**
     * The number of postings of the lists from the first row on, times the share of the rows from the first row on
     * that are up to the last row.
     */
    private final long postingsLeft;
    /** The open posting lists. */
    private final CandidateQueue queue;
    /** The posting lists that are closed before their end. */
    private final ClosedLists closedLists;
    /** The number of recorded lists that the refills took back. */
    private long refilled;
    /** The postings of all the lists at or after the read position, once the refills stop, or null. */
    private DocIdSetIterator rest;
    /** The posting of the first row of {@link #rest}. */
    private int restStart;
    /** The next posting of {@link #rest}. */
    private int restHead;
    private boolean closed;

    /**
     * Merges the posting lists of the source, of which it takes ownership: the returned posting list closes it, and
     * so does this method if it fails. It walks the source once. As long as it finds no more than
     * {@code maxCapacity} non-empty lists, it keeps them open, and if the walk ends there they are merged by a
     * {@link MergePostingList}. The ids of these lists are kept in case the walk goes on.
     *
     * @param maxCapacity the largest number of open posting lists. A value less than 1 counts as 1.
     */
    public static PostingList merge(Source source, int maxCapacity) throws IOException
    {
        maxCapacity = Math.max(1, maxCapacity);
        List<PostingList> lists = new ArrayList<>();
        long[] ids = new long[Math.min(16, maxCapacity)];
        LazyMergePostingList lazy = null;
        PostingList merged = null;
        try
        {
            for (long id = source.nextPostingListId(); id >= 0; id = source.nextPostingListId())
            {
                if (lists.size() == maxCapacity)
                {
                    List<PostingList> open = lists;
                    lists = null;
                    lazy = new LazyMergePostingList(source, open, ids, id, maxCapacity);
                    break;
                }

                PostingList postings = source.open(id);
                if (postings.isEmpty())
                {
                    postings.close();
                    continue;
                }
                if (lists.size() == ids.length)
                    ids = Arrays.copyOf(ids, Math.min(2 * ids.length, maxCapacity));
                ids[lists.size()] = id;
                lists.add(postings);
            }
            if (lazy == null)
                merged = MergePostingList.merge(lists);
        }
        catch (Throwable t)
        {
            try
            {
                if (lists != null)
                    FileUtils.closeQuietly(lists);
            }
            finally
            {
                FileUtils.closeQuietly(source);
            }
            throw t;
        }
        if (lazy == null)
            return merged.onClose(source);
        if ((lazy.rest == null ? lazy.queue.head() : lazy.restHead) != END_OF_STREAM)
            return lazy;
        // no list has a posting at or after the first row
        lazy.close();
        return PostingList.EMPTY;
    }

    /**
     * Takes over the open lists, with their ids, and walks the rest of the source from the given id. On failure, it
     * closes all the lists, but not the source.
     */
    private LazyMergePostingList(Source source, List<PostingList> lists, long[] ids, long nextId, int capacity) throws IOException
    {
        this.source = source;
        this.queue = new CandidateQueue(capacity);
        this.closedLists = new ClosedLists((int) Math.min(Integer.MAX_VALUE, (long) CLOSED_LISTS_PER_OPEN_LIST * capacity));
        long size = 0;
        long left = 0;
        int from = 0;
        int last = 0;
        long segmentRows = 0;
        int taken = 0;
        try
        {
            from = source.firstRow();
            last = Math.min(source.lastRow(), END_OF_STREAM - 1);
            segmentRows = source.lastSegmentRow() - (long) from + 1;
            if (from > last)
            {
                // the read selects no row
                taken = lists.size();
                FileUtils.close(lists);
            }
            while (taken < lists.size())
            {
                Candidate candidate = candidate(lists.get(taken), ids[taken++], from);
                left += candidate.remaining();
                size += offer(candidate);
            }
            this.lastRow = last;
            for (long id = from > last ? -1 : nextId; id >= 0; id = source.nextPostingListId())
            {
                if (closedLists.size == closedLists.maxSize)
                {
                    size += readRest(from, id);
                    break;
                }
                Candidate candidate = candidate(source.open(id), id, from);
                left += candidate.remaining();
                size += offer(candidate);
            }
        }
        catch (Throwable t)
        {
            try
            {
                FileUtils.closeQuietly(lists.subList(taken, lists.size()));
            }
            finally
            {
                FileUtils.closeQuietly(queue.candidates());
            }
            throw t;
        }
        // as in MergePostingList
        this.size = (int) Math.min(size, Integer.MAX_VALUE);
        long rangeRows = Math.max(0, last - (long) from + 1);
        this.postingsLeft = segmentRows <= rangeRows
                            ? left
                            : left / segmentRows * rangeRows + left % segmentRows * rangeRows / segmentRows;
        queue.startServing();
    }

    @Override
    public int nextPosting() throws IOException
    {
        if (rest == null && queue.head() > bound())
            refill((int) bound());
        if (rest == null)
            return lastPosting = queue.nextPosting();

        int posting = restHead;
        if (posting != END_OF_STREAM)
            restHead = restPosting(rest.nextDoc());
        return posting;
    }

    @Override
    public int advance(int targetPosting) throws IOException
    {
        if (rest == null)
        {
            queue.skipTo(targetPosting);
            if (targetPosting > bound())
                refill(targetPosting);
        }
        if (rest != null && restHead < targetPosting)
            restHead = restPosting(rest.advance(targetPosting - restStart));
        return nextPosting();
    }

    /**
     * @return the posting below which all the postings that the merge has not returned are in the open lists: the
     * smallest recorded posting, or the posting after the last returned one if that is larger, as the records of the
     * lists that the read went past are not moved
     */
    private long bound()
    {
        return Math.max(closedLists.bound(), lastPosting + 1L);
    }

    /**
     * @return the total number of postings in the lists of the range. A posting that is in several lists counts
     * several times, as in {@link MergePostingList}.
     */
    @Override
    public int size()
    {
        return size;
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        try
        {
            FileUtils.closeQuietly(queue.candidates());
        }
        finally
        {
            FileUtils.closeQuietly(source);
        }
    }

    /**
     * Refills the open lists at {@code from}, which is at or below the heads of the open lists: reopens the recorded
     * lists whose recorded posting is below the largest head of the open lists, or all of them if fewer than
     * {@code maxCapacity} lists are open, keeps open the lists with the smallest heads, and records the others. All
     * the recorded postings are then at or above the heads of the open lists. Reads the rest into the bit set instead
     * if the refills, and the postings read from the open lists since the first one, would cost more than
     * {@code 1 / REFILL_SHARE} of the bit set. Past the last row of the read, ends the merge without opening a list.
     */
    private void refill(int from) throws IOException
    {
        if (from > lastRow)
        {
            closedLists.clear();
            readRest(from);
            return;
        }
        queue.startSelecting();
        if (refilled == 0)
            queue.moves = 0;
        long share = (postingsLeft + (long) closedLists.size * OPEN_COST) / REFILL_SHARE;
        long budget = (share - queue.moves * QUEUE_COST) / OPEN_COST - refilled;
        if (closedLists.countBelow(queue.isFull() ? queue.head() : Integer.MAX_VALUE, budget) > budget)
        {
            readRest(from);
            return;
        }
        closedLists.heapify();
        while (closedLists.size > 0 && (!queue.isFull() || closedLists.bound() < queue.head()))
        {
            source.checkpoint();
            refilled++;
            int posting = closedLists.postings[0];
            long id = closedLists.ids[0];
            closedLists.pop();
            if (id < 0)
            {
                // a list of one row is not opened again, its record holds the row, which the read may be past
                if (posting >= from)
                    offer(new Candidate(posting, id));
                continue;
            }
            offer(candidate(source.open(id), id, Math.max(posting, from)));
        }
        queue.startServing();
    }

    /** Reads the rest of the lists into {@link #rest} after the walk, see {@link #readRest(int, long)}. */
    private void readRest(int from) throws IOException
    {
        readRest(from, -1);
    }

    /**
     * Reads the postings of all the lists from {@code from} to the last row into {@link #rest}, and closes them: the
     * open ones, whose heads are at or after {@code from}, the recorded ones, and the ones of the walk from the given
     * id on, if it is not negative.
     *
     * @return the number of postings of the lists of the walk
     */
    private long readRest(int from, long nextId) throws IOException
    {
        restStart = from;
        RestBuilder rows = new RestBuilder((int) Math.max(1, lastRow - (long) from + 1));
        for (Candidate candidate : queue.candidates())
        {
            source.checkpoint();
            for (int posting = candidate.head; posting <= lastRow; posting = candidate.next())
            {
                source.checkpoint();
                rows.add(posting - from);
            }
        }
        try
        {
            FileUtils.close(queue.candidates());
        }
        finally
        {
            queue.clear();
        }
        for (int i = 0; i < closedLists.size; i++)
        {
            source.checkpoint();
            int posting = closedLists.postings[i];
            long id = closedLists.ids[i];
            if (posting > lastRow)
                continue;
            // a list of one row is not opened again, its record holds the row
            if (id < 0)
            {
                if (posting >= from)
                    rows.add(posting - from);
                continue;
            }
            try (PostingList list = source.open(id))
            {
                read(list, Math.max(posting, from), rows);
            }
        }
        closedLists.clear();
        long size = 0;
        for (long id = nextId; id >= 0; id = source.nextPostingListId())
        {
            try (PostingList list = source.open(id))
            {
                size += list.size();
                read(list, from, rows);
            }
        }
        rest = rows.build();
        restHead = restPosting(rest.nextDoc());
        return size;
    }

    /** Adds the postings of the list from the target to the last row to the rows from {@link #restStart} on. */
    private void read(PostingList list, int target, RestBuilder rows) throws IOException
    {
        int posting = first(list, target);
        for (; posting <= lastRow; posting = list.nextPosting())
        {
            source.checkpoint();
            rows.add(posting - restStart);
        }
    }

    /**
     * Collects the rows of {@link #rest}. It reserves room in the {@link DocIdSetBuilder} only for the rows it adds,
     * so that sparse rows stay sorted ints.
     */
    private static final class RestBuilder
    {
        private final DocIdSetBuilder rows;
        private final int[] pending = new int[64];
        private int size;

        RestBuilder(int rowCount)
        {
            rows = new DocIdSetBuilder(rowCount);
        }

        void add(int row)
        {
            pending[size++] = row;
            if (size == pending.length)
                flush();
        }

        private void flush()
        {
            if (size == 0)
                return;
            DocIdSetBuilder.BulkAdder adder = rows.grow(size);
            for (int i = 0; i < size; i++)
                adder.add(pending[i]);
            size = 0;
        }

        DocIdSetIterator build() throws IOException
        {
            flush();
            return rows.build().iterator();
        }
    }

    private int restPosting(int row)
    {
        return row == DocIdSetIterator.NO_MORE_DOCS ? END_OF_STREAM : restStart + row;
    }

    /**
     * @return the first posting at or after {@code from} of the given list, which is positioned before its first
     * posting
     */
    private static int first(PostingList postings, int from) throws IOException
    {
        return from > 0 ? postings.advance(from) : postings.nextPosting();
    }

    /**
     * @return the given posting list, advanced to its first posting at or after {@code from}. It closes the list if
     * that fails.
     */
    private static Candidate candidate(PostingList postings, long id, int from) throws IOException
    {
        try
        {
            return new Candidate(postings, id, from);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(postings);
            throw t;
        }
    }

    /**
     * Offers a candidate to the queue in selection mode. The method closes the candidate that is not kept, and
     * records it if it is not exhausted.
     *
     * @return the number of postings of the candidate
     */
    private int offer(Candidate candidate) throws IOException
    {
        int size = candidate.size();
        Candidate displaced = candidate.head == END_OF_STREAM ? candidate : queue.select(candidate);
        if (displaced != null)
        {
            if (displaced.head != END_OF_STREAM)
                closedLists.add(displaced.head, displaced.recordId);
            displaced.close();
        }
        return size;
    }

    /**
     * A posting list with its next posting already read. This is the look-ahead that {@link PostingList} does not
     * offer.
     */
    private static final class Candidate implements Closeable
    {
        /** The underlying open posting list, or null for a list of one row that is not open, whose row is the head. */
        final PostingList postings;
        /** The id of the list, as {@link ClosedLists} records it. */
        final long recordId;
        /** The next posting of the list, or {@link PostingList#END_OF_STREAM} if the list has no more postings. */
        int head;

        Candidate(PostingList postings, long postingListId, int from) throws IOException
        {
            this.postings = postings;
            this.recordId = postings.size() == 1 ? ~postingListId : postingListId;
            this.head = first(postings, from);
        }

        Candidate(int row, long recordId)
        {
            this.postings = null;
            this.recordId = recordId;
            this.head = row;
        }

        int size()
        {
            return postings == null ? 1 : postings.size();
        }

        /** @return the number of postings from the head on. */
        int remaining()
        {
            if (head == END_OF_STREAM)
                return 0;
            if (postings instanceof OrdinalPostingList)
                return size() - ((OrdinalPostingList) postings).getOrdinal() + 1;
            return size();
        }

        int next() throws IOException
        {
            return postings == null ? END_OF_STREAM : postings.nextPosting();
        }

        void skipTo(int from) throws IOException
        {
            if (head < from)
                head = postings == null ? END_OF_STREAM : postings.advance(from);
        }

        @Override
        public void close() throws IOException
        {
            if (postings != null)
                postings.close();
        }
    }

    /**
     * A binary heap of the open candidates by head. It owns its candidates. In selection mode, during the walk and the
     * refills, the largest head is on top, and a candidate with a smaller head replaces it in a full queue. In serving
     * mode, the smallest head is on top, and a candidate is closed and removed when it is exhausted.
     */
    private static final class CandidateQueue
    {
        private final Candidate[] heap;
        private int size;
        private boolean serving;
        /** The number of postings read or skipped. */
        long moves;

        CandidateQueue(int length)
        {
            heap = new Candidate[length];
        }

        boolean isFull()
        {
            return size == heap.length;
        }

        List<Candidate> candidates()
        {
            return Arrays.asList(heap).subList(0, size);
        }

        void clear()
        {
            Arrays.fill(heap, 0, size, null);
            size = 0;
        }

        void startServing()
        {
            setServing(true);
        }

        void startSelecting()
        {
            setServing(false);
        }

        private void setServing(boolean serving)
        {
            this.serving = serving;
            for (int i = size / 2 - 1; i >= 0; i--)
                siftDown(heap[i], i);
        }

        /**
         * Adds a candidate to a queue in selection mode, or, if the queue is full, keeps the one of the candidate and
         * the top that has the smaller head.
         *
         * @return the candidate that is not in the queue, or null if there was room
         */
        Candidate select(Candidate candidate)
        {
            checkState(!serving);
            if (size < heap.length)
            {
                siftUp(candidate, size++);
                return null;
            }
            if (candidate.head >= heap[0].head)
                return candidate;
            Candidate top = heap[0];
            siftDown(candidate, 0);
            return top;
        }

        /**
         * @return the head of the top candidate: the smallest head in serving mode, the largest in selection mode, or
         * {@link PostingList#END_OF_STREAM} if the queue is empty.
         */
        int head()
        {
            return size == 0 ? END_OF_STREAM : heap[0].head;
        }

        /** @return the smallest head. The method also consumes the equal heads of the other candidates. */
        int nextPosting() throws IOException
        {
            int posting = head();
            if (posting == END_OF_STREAM)
                return posting;
            do
            {
                Candidate top = heap[0];
                top.head = top.next();
                topChanged(top);
            }
            while (head() == posting);
            return posting;
        }

        /** Advances each candidate whose head is less than the target. */
        void skipTo(int target) throws IOException
        {
            while (head() < target)
            {
                Candidate top = heap[0];
                top.skipTo(target);
                topChanged(top);
            }
        }

        /** Restores the order after the head of the top candidate changed, and removes it if it is exhausted. */
        private void topChanged(Candidate top) throws IOException
        {
            moves++;
            if (top.head != END_OF_STREAM)
            {
                siftDown(top, 0);
                return;
            }
            Candidate last = heap[--size];
            heap[size] = null;
            if (size > 0)
                siftDown(last, 0);
            top.close();
        }

        /** Whether the first candidate belongs above the second one in the heap. */
        private boolean above(Candidate a, Candidate b)
        {
            return serving ? a.head < b.head : a.head > b.head;
        }

        private void siftUp(Candidate candidate, int index)
        {
            while (index > 0)
            {
                int parent = (index - 1) >>> 1;
                if (!above(candidate, heap[parent]))
                    break;
                heap[index] = heap[parent];
                index = parent;
            }
            heap[index] = candidate;
        }

        private void siftDown(Candidate candidate, int index)
        {
            while (true)
            {
                int child = 2 * index + 1;
                if (child >= size)
                    break;
                if (child + 1 < size && above(heap[child + 1], heap[child]))
                    child++;
                if (!above(heap[child], candidate))
                    break;
                heap[index] = heap[child];
                index = child;
            }
            heap[index] = candidate;
        }
    }

    /**
     * The posting lists that are closed before their end, with their recorded posting, which is at or below their
     * next posting, or at or below the last returned posting. They are in the order of their recording until the
     * first refill, and then in a binary heap by recorded posting. The id of a list of one row is stored as
     * {@code ~id}, and its posting is its row.
     */
    private static final class ClosedLists
    {
        /** The largest number of lists that the walk records. The refills record no more lists than they take back. */
        private final int maxSize;
        private int[] postings = new int[0];
        private long[] ids = new long[0];
        private int size;
        private boolean heap;
        /** The smallest recorded posting before the first refill. */
        private int minPosting = Integer.MAX_VALUE;

        ClosedLists(int maxSize)
        {
            this.maxSize = maxSize;
        }

        /** @return the smallest recorded posting, or {@link Long#MAX_VALUE} if there is none. */
        long bound()
        {
            return size == 0 ? Long.MAX_VALUE : heap ? postings[0] : minPosting;
        }

        void add(int posting, long id)
        {
            if (size == postings.length)
            {
                int length = (int) Math.min(Math.max(16L, size * 2L), maxSize);
                postings = Arrays.copyOf(postings, length);
                ids = Arrays.copyOf(ids, length);
            }
            int index = size++;
            if (!heap)
            {
                postings[index] = posting;
                ids[index] = id;
                minPosting = Math.min(minPosting, posting);
                return;
            }
            while (index > 0)
            {
                int parent = (index - 1) >>> 1;
                if (postings[parent] <= posting)
                    break;
                postings[index] = postings[parent];
                ids[index] = ids[parent];
                index = parent;
            }
            postings[index] = posting;
            ids[index] = id;
        }

        void heapify()
        {
            if (heap)
                return;
            heap = true;
            for (int i = size / 2 - 1; i >= 0; i--)
                siftDown(i, postings[i], ids[i]);
        }

        /**
         * @return the number of lists of the heap whose recorded posting is less than the given one, or a number
         * greater than {@code limit} if there are more than {@code limit}.
         */
        long countBelow(int posting, long limit)
        {
            if (heap)
                return countBelow(0, posting, limit, 0);
            long count = 0;
            for (int i = 0; i < size && count <= limit; i++)
            {
                if (postings[i] < posting)
                    count++;
            }
            return count;
        }

        private long countBelow(int index, int posting, long limit, long count)
        {
            if (index >= size || postings[index] >= posting || count > limit)
                return count;
            count = countBelow(2 * index + 1, posting, limit, count + 1);
            return countBelow(2 * index + 2, posting, limit, count);
        }

        /** Removes the list with the smallest recorded posting from the heap. */
        void pop()
        {
            size--;
            if (size > 0)
                siftDown(0, postings[size], ids[size]);
        }

        private void siftDown(int index, int posting, long id)
        {
            while (true)
            {
                int child = 2 * index + 1;
                if (child >= size)
                    break;
                if (child + 1 < size && postings[child + 1] < postings[child])
                    child++;
                if (postings[child] >= posting)
                    break;
                postings[index] = postings[child];
                ids[index] = ids[child];
                index = child;
            }
            postings[index] = posting;
            ids[index] = id;
        }

        void clear()
        {
            postings = new int[0];
            ids = new long[0];
            size = 0;
        }
    }

    /**
     * The rows of a segment that a read can select. The merge asks for them once, if the walk finds more than
     * {@code maxCapacity} lists.
     */
    public interface Rows
    {
        /**
         * @return a lower bound of the rows that the read selects: a merge of more than {@code maxCapacity}
         * non-empty lists returns no row before it
         */
        int firstRow();

        /**
         * @return an upper bound of the rows that the read selects, at most {@link #lastSegmentRow()}: the merge
         * returns every row up to it, and may return rows after it.
         */
        int lastRow();

        /** @return the last row of the segment */
        int lastSegmentRow();
    }

    /**
     * The posting lists of a range of terms, each identified by an id, as {@link LazyMergePostingList} reads them.
     * <p>
     * The ids are opaque to the reader of the source. The posting lists that a source opens can share resources.
     * Close them before you close the source.
     */
    public interface Source extends Rows, Closeable
    {
        /**
         * @return the id, not negative, of the next posting list of the range, or a negative value after the last one.
         * The merge walks the range once. To check for query cancellation or timeout, throw an exception.
         */
        long nextPostingListId() throws IOException;

        /**
         * @return a new posting list that is independent of the other posting lists that this source opened. It is
         * positioned before its first posting. The caller closes it.
         */
        PostingList open(long postingListId) throws IOException;

        /**
         * Called for each posting list that the merge reopens or reads to its end after the walk, and for each posting
         * that it reads to the end. To check for query cancellation or timeout, as the walk does, throw an exception.
         */
        void checkpoint();

        /**
         * Releases the resources that the posting lists share. The caller calls this method after it closes all the
         * posting lists.
         */
        @Override
        void close() throws IOException;
    }
}
