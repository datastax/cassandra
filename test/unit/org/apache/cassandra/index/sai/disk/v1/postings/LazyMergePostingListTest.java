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

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.stream.Collectors;

import com.sun.management.ThreadMXBean;
import org.junit.Test;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class LazyMergePostingListTest
{
    @Test
    public void testDuplicateHeadsBeyondCapacity() throws IOException
    {
        // More lists start at row 5 than the capacity: the closed ones must still contribute their later row ids.
        assertMerges(new int[][]{ { 5, 10 }, { 5, 11 }, { 5, 12 }, { 5, 13 } }, 1);
        assertMerges(new int[][]{ { 5, 10 }, { 5, 11 }, { 5, 12 }, { 5, 13 } }, 2);
    }

    @Test
    public void testRandomizedNextPosting() throws IOException
    {
        Random random = new Random(1);
        for (int iteration = 0; iteration < 2000; iteration++)
        {
            int[][] lists = randomLists(random);
            int maxCapacity = 1 + random.nextInt(7);
            TreeSet<Integer> expected = union(lists);
            InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
            // in a large segment, the read past the open lists keeps the rows sorted instead of in a bit set
            if (random.nextBoolean())
                source.lastSegmentRow = 1 << 20;
            source.lastRow = random.nextInt(source.lastSegmentRow + 1);
            // a large list size gives the merge a budget for refills
            source.listSize = random.nextBoolean() ? 100_000 : -1;
            List<Integer> actual = new ArrayList<>();
            try (PostingList merged = LazyMergePostingList.merge(source, maxCapacity))
            {
                for (int row = merged.nextPosting(); row != PostingList.END_OF_STREAM; row = merged.nextPosting())
                    actual.add(row);
            }
            // every row up to the last row, and possibly rows after it
            List<Integer> upToLastRow = actual.stream().filter(row -> row <= source.lastRow).collect(Collectors.toList());
            assertEquals(new ArrayList<>(expected.headSet(source.lastRow, true)), upToLastRow);
            assertEquals(new ArrayList<>(new TreeSet<>(actual)), actual);
            assertTrue(expected.containsAll(actual));
            source.assertAllClosed();
        }
    }

    @Test
    public void testRandomizedAdvance() throws IOException
    {
        Random random = new Random(2);
        for (int iteration = 0; iteration < 2000; iteration++)
        {
            int[][] lists = randomLists(random);
            int maxCapacity = 1 + random.nextInt(7);

            TreeSet<Integer> expected = union(lists);
            InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
            // the reads start at or after the first row, and select the rows up to the last row
            source.firstRow = random.nextInt(25);
            // in a large segment, the read past the open lists keeps the rows sorted instead of in a bit set
            if (random.nextBoolean())
                source.lastSegmentRow = 1 << 20;
            source.lastRow = random.nextInt(source.lastSegmentRow + 1);
            // a large list size gives the merge a budget for refills
            source.listSize = random.nextBoolean() ? 100_000 : -1;
            try (PostingList merged = LazyMergePostingList.merge(source, maxCapacity))
            {
                int target = source.firstRow;
                while (true)
                {
                    target += random.nextInt(8);
                    Integer expectedNext = expected.ceiling(target);
                    int actual = merged.advance(target);
                    if (expectedNext == null || expectedNext > source.lastRow)
                    {
                        // past the last row, the merge may return rows of the lists
                        assertTrue(actual == PostingList.END_OF_STREAM || actual >= target && expected.contains(actual));
                        break;
                    }
                    assertEquals((int) expectedNext, actual);
                    expected = new TreeSet<>(expected.tailSet(actual, false));
                    target = actual + 1;
                }
            }
            source.assertAllClosed();
        }
    }

    @Test
    public void testEmptyPostingLists() throws IOException
    {
        assertMerges(new int[][]{ {}, { 10, 20 } }, 4);
        assertMerges(new int[][]{}, 4);
    }

    @Test
    public void testDuplicates() throws IOException
    {
        // the same row ids in several lists, within and above the maximum capacity
        int[][] lists = { { 5, 10, 15 }, { 5, 10, 20 }, { 10, 15 } };
        assertMerges(lists, 4);
        assertMerges(lists, 2);
    }

    /** A read of all the rows opens each list of one row once, also when it is closed before its row is read. */
    @Test
    public void testFullReadOfSingletonLists() throws IOException
    {
        Random random = new Random(3);
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ random.nextInt(100_000) };

        InstrumentedSource source = assertMerges(lists, 64);
        assertEquals(lists.length, source.opened.size());
    }

    /** Not more lists than the maximum capacity are merged with every list open. */
    @Test
    public void testListsWithinMaxCapacity() throws IOException
    {
        int[][] lists = { { 30, 40 }, { 10, 50 }, { 20, 60 } };
        InstrumentedSource source = new InstrumentedSource(lists, 3);
        try (PostingList merged = LazyMergePostingList.merge(source, 3))
        {
            assertEquals(10, merged.nextPosting());
            assertEquals(60, merged.advance(55));
            assertEquals(lists.length, source.opened.size());
        }
        source.assertAllClosed();
    }

    /**
     * Above the maximum capacity, a read of all the rows opens each list in the walk and, if it has rows left, once
     * more for the bit set, plus the lists that the refills take back before the read switches to it: at most three
     * opens per list here.
     */
    @Test
    public void testFullReadOfMultiRowLists() throws IOException
    {
        Random random = new Random(4);
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
        {
            TreeSet<Integer> rows = new TreeSet<>();
            while (rows.size() < 5)
                rows.add(random.nextInt(100_000));
            lists[i] = rows.stream().mapToInt(Integer::intValue).toArray();
        }

        InstrumentedSource source = assertMerges(lists, 64);
        assertTrue("opened " + source.opened.size(), source.opened.size() <= 3 * lists.length);
    }

    /** A read whose last row is before the end of the segment returns every row up to its last row. */
    @Test
    public void testReadToLastRow() throws IOException
    {
        int[][] lists = interleavedLists(new Random(5), 17, 2000);
        InstrumentedSource source = new InstrumentedSource(lists, 16);
        source.lastRow = 3999;
        try (PostingList merged = LazyMergePostingList.merge(source, 16))
        {
            for (int row = 0; row <= 3999; row++)
                assertEquals(row, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** A merge above the maximum capacity whose lists have no row at or after the first row is empty and closed. */
    @Test
    public void testOverCapacityMergeBeforeFirstRow() throws IOException
    {
        int[][] lists = { { 1, 2 }, { 3 }, { 4, 5 } };
        InstrumentedSource source = new InstrumentedSource(lists, 1);
        source.firstRow = 10;
        try (PostingList merged = LazyMergePostingList.merge(source, 1))
        {
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** Above the maximum capacity, a read from the first row of the source opens each list once. */
    @Test
    public void testReadFromFirstRow() throws IOException
    {
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 1000 + i, 2000 + i, 3000 + i, 4000 + i };
        InstrumentedSource source = new InstrumentedSource(lists, 64);
        source.firstRow = 2500;
        try (PostingList merged = LazyMergePostingList.merge(source, 64))
        {
            assertEquals(2500, merged.advance(2500));
            for (int row = 2501; row < 2550; row++)
                assertEquals(row, merged.nextPosting());
        }
        assertEquals(lists.length, source.opened.size());
        source.assertAllClosed();
    }

    /**
     * The closed lists that a read takes back, by a refill or into the bit set, count as steps of the walk for the
     * abort checks, also the lists of one row.
     */
    @Test
    public void testReadOfClosedListsChecksForAbort() throws IOException
    {
        int[][] lists = new int[50][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i };
        // lists that seem long make the read refill, short ones make it read into the bit set
        for (int listSize : new int[]{ 1_000_000, -1 })
        {
            InstrumentedSource source = new InstrumentedSource(lists, 4);
            source.listSize = listSize;
            try (PostingList merged = LazyMergePostingList.merge(source, 4))
            {
                assertEquals(0, merged.nextPosting());
                source.failOnCheckpoint = true;
                assertFails(() -> merged.advance(10), "Simulated abort");
            }
            source.assertAllClosed();
        }
    }

    /** A read of long lists into the bit set fails partway through the lists when the query is aborted. */
    @Test
    public void testReadOfLongListsChecksForAbort() throws IOException
    {
        // every third row of the first 210,000 rows of a large segment, so the read reads the lists into the bit set
        int[][] lists = new int[3][70_000];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < lists[i].length; j++)
                lists[i][j] = 3 * j + i;
        // abort while reading the open lists, then while reading the recorded one
        for (int abortAfter : new int[]{ 10_000, 150_000 })
        {
            InstrumentedSource source = new InstrumentedSource(lists, 2);
            source.lastSegmentRow = 1_000_000_000;
            source.abortAfterPostings = abortAfter;
            try (PostingList merged = LazyMergePostingList.merge(source, 2))
            {
                assertEquals(0, merged.nextPosting());
                assertEquals(1, merged.nextPosting());
                assertFails(merged::nextPosting, "Simulated abort");
            }
            assertTrue("The read stops soon after the abort", source.postingsRead <= abortAfter + lists[0].length / 4);
            source.assertAllClosed();
        }
    }

    /**
     * Many lists tied at a row, past which one list goes on alone for many rows: the read takes time linear in the
     * rows, not in the rows times the tied lists.
     */
    @Test(timeout = 30_000)
    public void testReadPastManyTiedLists() throws IOException
    {
        int rows = 1_000_000;
        int[][] lists = new int[4000][];
        lists[0] = new int[rows];
        for (int row = 0; row < rows; row++)
            lists[0][row] = row;
        for (int i = 1; i < lists.length; i++)
            lists[i] = new int[]{ 0, rows + i };
        InstrumentedSource source = new InstrumentedSource(lists, 256);
        try (PostingList merged = LazyMergePostingList.merge(source, 256))
        {
            for (int row = 0; row < rows; row++)
                assertEquals(row, merged.nextPosting());
            for (int i = 1; i < lists.length; i++)
                assertEquals(rows + i, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** A merge above the maximum capacity whose read selects no row is empty, and doesn't walk the rest of the lists. */
    @Test
    public void testOverCapacityMergeWithoutRows() throws IOException
    {
        int[][] lists = new int[100][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i };
        InstrumentedSource source = new InstrumentedSource(lists, 4);
        source.firstRow = 50;
        source.lastRow = 49;
        try (PostingList merged = LazyMergePostingList.merge(source, 4))
        {
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
        assertTrue("opened " + source.opened.size(), source.opened.size() < lists.length);
    }

    /** An advance past the last row of the read ends the merge without opening the closed lists again. */
    @Test
    public void testAdvancePastLastRow() throws IOException
    {
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 5000 + i };
        // lists that seem long give the merge a budget for refills, with short ones it reads into the bit set
        for (int listSize : new int[]{ 1_000_000, -1 })
        {
            InstrumentedSource source = new InstrumentedSource(lists, 64);
            source.listSize = listSize;
            source.lastRow = 3000;
            try (PostingList merged = LazyMergePostingList.merge(source, 64))
            {
                assertEquals(0, merged.nextPosting());
                assertEquals(PostingList.END_OF_STREAM, merged.advance(3001));
                assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
            }
            assertEquals(lists.length, source.opened.size());
            source.assertAllClosed();
        }
    }

    /** A merge of many times more lists than the maximum capacity reads them in the walk and keeps none open. */
    @Test
    public void testManyTimesMaxCapacity() throws IOException
    {
        int[][] lists = new int[100][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 1000 + i };
        InstrumentedSource source = new InstrumentedSource(lists, 2);
        try (PostingList merged = LazyMergePostingList.merge(source, 2))
        {
            assertEquals(0, source.openLists());
            for (int row : union(lists))
                assertEquals(row, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        assertTrue("opened " + source.opened.size(), source.opened.size() <= 2 * lists.length);
        source.assertAllClosed();
    }

    /** A read of a few rows far apart takes memory for the rows, not for the span between them. */
    @Test
    public void testSparseReadOfLargeSegment() throws IOException
    {
        int[][] lists = new int[10][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 2_000_000_000 + i };
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long threadId = Thread.currentThread().getId();
        long allocated = threads.getThreadAllocatedBytes(threadId);
        assertMerges(lists, 2);
        allocated = threads.getThreadAllocatedBytes(threadId) - allocated;
        // a bit per row of the span takes 250 MB
        assertTrue("allocated " + allocated, allocated > 0 && allocated < 50_000_000);
    }

    @Test
    public void testSizeIsClamped() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10 }, { 20 }, { 30 } }, 1);
        source.listSize = Integer.MAX_VALUE / 2;
        try (PostingList merged = LazyMergePostingList.merge(source, 1))
        {
            assertEquals(Integer.MAX_VALUE, merged.size());
        }
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnOpen()
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10 }, { 20 }, { 30 } }, 4);
        source.failOnOpen = 1;
        assertFails(() -> LazyMergePostingList.merge(source, 4), "Simulated open failure");
        assertEquals(1, source.opened.size());
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnWalk()
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10 }, { 20 }, { 30 } }, 1);
        source.failOnWalk = 2;
        assertFails(() -> LazyMergePostingList.merge(source, 1), "Simulated walk failure");
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnCloseOfEmptyMerge()
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ {} }, 4);
        source.failOnClose = true;
        assertFails(() -> LazyMergePostingList.merge(source, 4), "Simulated close failure");
        source.assertAllClosed();
    }

    /** A merge of one list closes the source also when the list fails to close. */
    @Test
    public void testFailureOnCloseOfSingleList() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10, 20 } }, 4);
        source.failOnListClose = true;
        PostingList merged = LazyMergePostingList.merge(source, 4);
        assertEquals(10, merged.nextPosting());
        assertFails(() -> { merged.close(); return null; }, "Simulated list close failure");
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnReadOfClosedLists() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10, 40 }, { 20, 50 }, { 30, 60 } }, 2);
        try (PostingList merged = LazyMergePostingList.merge(source, 2))
        {
            assertEquals(10, merged.nextPosting());
            assertEquals(20, merged.nextPosting());
            source.failOnOpen = 3;
            assertFails(merged::nextPosting, "Simulated open failure");
        }
        source.assertAllClosed();
    }

    private interface Action
    {
        Object run() throws IOException;
    }

    private static void assertFails(Action action, String message)
    {
        try
        {
            action.run();
            fail("Expected " + message);
        }
        catch (Exception e)
        {
            assertEquals(message, e.getMessage());
        }
    }

    private static class InstrumentedPostingList implements PostingList
    {
        private final PostingList delegate;
        private final InstrumentedSource source;
        final int id;
        final int size;
        private final boolean failOnClose;
        int closes;
        boolean exhausted;

        InstrumentedPostingList(PostingList delegate, InstrumentedSource source, int id, int size, boolean failOnClose)
        {
            this.delegate = delegate;
            this.source = source;
            this.id = id;
            this.size = size;
            this.failOnClose = failOnClose;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return track(delegate.nextPosting());
        }

        @Override
        public int size()
        {
            return size >= 0 ? size : delegate.size();
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            return track(delegate.advance(targetRowID));
        }

        private int track(int posting)
        {
            exhausted |= posting == END_OF_STREAM;
            source.postingsRead++;
            return posting;
        }

        @Override
        public void close() throws IOException
        {
            closes++;
            delegate.close();
            if (failOnClose)
                throw new IOException("Simulated list close failure");
        }
    }

    /**
     * Checks that the merge walks it once, never opens an exhausted list again, keeps at most the max capacity of
     * lists open plus the one it is opening, and closes every list and itself once.
     */
    private static class InstrumentedSource implements LazyMergePostingList.Source
    {
        private final int[][] lists;
        private final int maxCapacity;
        final List<InstrumentedPostingList> opened = new ArrayList<>();
        private final boolean[] exhausted;
        private int walked;
        private boolean walkEnded;
        int closes;
        int failOnOpen = -1;
        int failOnWalk = -1;
        boolean failOnCheckpoint;
        /** The checkpoints fail once the lists have returned more postings than this. */
        long abortAfterPostings = Long.MAX_VALUE;
        long postingsRead;
        boolean failOnClose;
        boolean failOnListClose;
        int listSize = -1;
        int firstRow;
        int lastRow;
        int lastSegmentRow;

        InstrumentedSource(int[][] lists, int maxCapacity)
        {
            this.lists = lists;
            this.maxCapacity = maxCapacity;
            this.exhausted = new boolean[lists.length];
            for (int[] list : lists)
                for (int row : list)
                    lastSegmentRow = Math.max(lastSegmentRow, row);
            lastRow = lastSegmentRow;
        }

        @Override
        public long nextPostingListId()
        {
            assertFalse("The merge walks the lists once", walkEnded);
            if (walked == failOnWalk)
                throw new RuntimeException("Simulated walk failure");
            if (walked < lists.length)
                return walked++;
            walkEnded = true;
            return -1;
        }

        @Override
        public int firstRow()
        {
            return firstRow;
        }

        @Override
        public int lastRow()
        {
            return lastRow;
        }

        @Override
        public int lastSegmentRow()
        {
            return lastSegmentRow;
        }

        @Override
        public void checkpoint()
        {
            if (failOnCheckpoint || postingsRead > abortAfterPostings)
                throw new RuntimeException("Simulated abort");
        }

        @Override
        public PostingList open(long postingListId) throws IOException
        {
            if (opened.size() == failOnOpen)
                throw new IOException("Simulated open failure");
            int id = (int) postingListId;
            for (InstrumentedPostingList list : opened)
                exhausted[list.id] |= list.exhausted;
            assertFalse("An exhausted list is never opened again", exhausted[id]);
            assertTrue("At most the capacity of lists are open, plus the one being opened", openLists() <= maxCapacity);
            InstrumentedPostingList list = new InstrumentedPostingList(new IntArrayPostingList(lists[id]), this, id, listSize, failOnListClose);
            opened.add(list);
            return list;
        }

        @Override
        public void close() throws IOException
        {
            closes++;
            if (failOnClose)
                throw new IOException("Simulated close failure");
        }

        long openLists()
        {
            return opened.stream().filter(l -> l.closes == 0).count();
        }

        void assertAllClosed()
        {
            assertEquals("The source is closed once", 1, closes);
            for (InstrumentedPostingList list : opened)
                assertEquals("Each posting list is closed once", 1, list.closes);
        }
    }

    /** @return the given number of lists of the given size, which share the rows from 0 on at random */
    private static int[][] interleavedLists(Random random, int count, int size)
    {
        int[][] lists = new int[count][size];
        int[] sizes = new int[count];
        for (int row = 0; row < count * size; row++)
        {
            int list;
            do
            {
                list = random.nextInt(count);
            }
            while (sizes[list] == size);
            lists[list][sizes[list]++] = row;
        }
        return lists;
    }

    private static int[][] randomLists(Random random)
    {
        // up to more lists than the walk records for the smallest capacities
        int[][] lists = new int[random.nextInt(40)][];
        for (int i = 0; i < lists.length; i++)
        {
            TreeSet<Integer> ids = new TreeSet<>();
            int count = 1 + random.nextInt(6);
            for (int j = 0; j < count; j++)
                ids.add(random.nextInt(25));
            lists[i] = ids.stream().mapToInt(Integer::intValue).toArray();
        }
        return lists;
    }

    private static TreeSet<Integer> union(int[][] lists)
    {
        TreeSet<Integer> expected = new TreeSet<>();
        for (int[] list : lists)
            for (int rowId : list)
                expected.add(rowId);
        return expected;
    }

    private static InstrumentedSource assertMerges(int[][] lists, int maxCapacity) throws IOException
    {
        return assertMerges(lists, maxCapacity, -1);
    }

    private static InstrumentedSource assertMerges(int[][] lists, int maxCapacity, int listSize) throws IOException
    {
        List<Integer> actual = new ArrayList<>();
        InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
        source.listSize = listSize;
        try (PostingList merged = LazyMergePostingList.merge(source, maxCapacity))
        {
            int rowId;
            while ((rowId = merged.nextPosting()) != PostingList.END_OF_STREAM)
                actual.add(rowId);
        }
        assertEquals(new ArrayList<>(union(lists)), actual);
        source.assertAllClosed();
        return source;
    }
}
