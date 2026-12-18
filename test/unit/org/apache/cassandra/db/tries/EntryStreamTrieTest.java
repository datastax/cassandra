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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.tries.BasicCursorWalks.Step;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.DataPoint.fromList;
import static org.apache.cassandra.db.tries.DataPoint.toList;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.LIVE;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.MARKER;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.booleans;
import static org.quicktheories.generators.SourceDSL.integers;

/// Tests of [EntryStreamTrie], i.e. of [EntryStreamCursor] presenting a stream of entries as a basic deletion-aware
/// cursor. The streams used here give the keys of the entries in different ways, including resetting the path and
/// giving some of the bytes of a key again, and keep the values of earlier entries when an entry has none.
@RunWith(Parameterized.class)
public class EntryStreamTrieTest extends DeletionAwareTestBase
{
    /// Where the streams made from data points root deletion branches.
    enum Roots
    {
        /// One branch rooted at the root of the trie.
        AT_ROOT,
        /// A branch for each run of deletions, rooted at the longest prefix that the run's boundaries share.
        PER_RUN,
        /// As `PER_RUN`, and also marking every position with a deletion as a branch root, i.e. nested in its run's.
        NESTED
    }

    @BeforeClass
    public static void setUpOnDisk()
    {
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
    }

    /// The cursor must present the entries of the stream, with the intermediate positions leading to them, as a cursor
    /// over the same list does, whichever way the stream gives the keys of the entries.
    @Test
    public void testWalk()
    {
        qt().forAll(dataPointListGen(), integers().all())
            .checkAssert((points, seed) -> {
                List<Step> expected = BasicCursorWalks.walk(new BasicCursorTest.ListCursor(points, ByteComparable.EMPTY));
                assertEquals(expected, BasicCursorWalks.walk(trie(points, seed, Roots.AT_ROOT).basicCursor(Direction.FORWARD)));
                assertEquals(expected, BasicCursorWalks.walkMultiple(trie(points, seed, Roots.AT_ROOT).basicCursor(Direction.FORWARD)));
                assertEquals(expected, checkedWalk(trie(points, seed, Roots.AT_ROOT).basicCursor(Direction.FORWARD), false));
            });
    }

    /// Entries on the return path, deletion branch roots anywhere (including nested ones) and walks in both directions:
    /// the cursor must present every entry at its path, in the order of the stream.
    @Test
    public void testReturnPathAndReverseWalks()
    {
        qt().forAll(integers().all())
            .checkAssert(seed -> {
                Random rand = new Random(seed);
                for (Direction direction : Direction.values())
                {
                    List<Entry> entries = randomEntries(rand, direction);
                    List<Step> expected = steps(entries);
                    BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie = trie(entries, new Random(seed));
                    assertEquals(direction.toString(), expected, checkedWalk(trie.basicCursor(direction), false));
                    assertEquals(direction.toString(), expected, checkedWalk(trie.basicCursor(direction), true));
                    assertEquals(direction.toString(), expected, BasicCursorWalks.walk(trie.basicCursor(direction)));
                }
            });
    }

    /// The walks of deletion-aware tries with deletion branches below the root, replayed as entry streams, must be the
    /// same as the original walks in both directions.
    @Test
    public void testReplayOfDeletionAwareTries()
    {
        qt().forAll(dataPointListGen(), integers().all())
            .checkAssert((points, seed) -> {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(points);
                for (Direction direction : Direction.values())
                {
                    List<Step> expected = BasicCursorWalks.walk(source.basicCursor(direction));
                    List<Entry> entries = expected.stream().map(Entry::of).collect(Collectors.toList());
                    assertEquals(direction.toString(), expected, checkedWalk(trie(entries, new Random(seed)).basicCursor(direction), false));
                    assertEquals(direction.toString(), expected, checkedWalk(trie(entries, new Random(seed)).basicCursor(direction), true));
                }
            });
    }

    /// A stream can give part of a key, reset the path to an earlier point and give the rest again. The bytes it gave
    /// over the walked path from the point where the key diverges from it must not be taken for walked ones: after
    /// "pazz", giving "pb", resetting to 0 and giving "pbq" must present the entry at "pbq".
    @Test
    public void testResetAfterDivergence()
    {
        LivePoint first = new LivePoint(ByteComparable.EMPTY, 1);
        LivePoint second = new LivePoint(ByteComparable.EMPTY, 2);
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie = EntryStreamTrie.from(dir -> new EntryStreamTrie.EntryStream<LivePoint, DeletionMarker>()
        {
            int next = 0;

            @Override
            public int advance(EntryStreamTrie.BytesReceiver receiver)
            {
                switch (next++)
                {
                    case 0:
                        receiver.resetPathLength(0);
                        addBytes(receiver, "pazz");
                        return EntryStreamTrie.HAS_CONTENT;
                    case 1:
                        receiver.resetPathLength(0);
                        addBytes(receiver, "pb");
                        receiver.resetPathLength(0);
                        addBytes(receiver, "pbq");
                        return EntryStreamTrie.HAS_CONTENT;
                    default:
                        return EntryStreamTrie.EXHAUSTED;
                }
            }

            @Override
            public LivePoint content()
            {
                return next == 1 ? first : second;
            }

            @Override
            public DeletionMarker deletion()
            {
                return null;
            }

            @Override
            public void close()
            {
            }
        }, VERSION);

        List<Step> expected = Arrays.asList(new Step(bytes("pazz"), false, false, first, null),
                                            new Step(bytes("pbq"), false, false, second, null));
        assertEquals(expected, checkedWalk(trie.basicCursor(Direction.FORWARD), false));
        assertEquals(expected, checkedWalk(trie.basicCursor(Direction.FORWARD), true));
    }

    /// Checks that entries that are out of order are rejected when assertions are enabled: siblings in the wrong order
    /// (also when a reset makes the key diverge from the walked path again), duplicates, ancestors after descendants,
    /// and anything in the branch of a return-path entry after it.
    @Test
    @Ignore("Not currently checked")
    public void testOutOfOrderEntriesAreRejected()
    {
        assertRejected(Direction.FORWARD, descent("b"), descent("a"));
        assertRejected(Direction.REVERSE, descent("a"), descent("b"));
        assertRejected(Direction.FORWARD, descent("pb"), descent("pa"));
        assertRejected(Direction.REVERSE, descent("pa"), descent("pb"));
        assertRejected(Direction.FORWARD, descent("a"), descent("a"));
        assertRejected(Direction.FORWARD, descent("ab"), descent("a"));
        assertRejected(Direction.FORWARD, returnPath("a"), descent("ab"));
        assertRejected(Direction.FORWARD, returnPath("a"), returnPath("a"));
        assertRejected(Direction.FORWARD, returnPath("a"), returnPath("ab"));
        assertRejected(Direction.FORWARD, returnPath(""), descent("a"));

        // After "pm", "pz" diverges from the walked path where "pa" does: giving "pz", resetting to 1 and giving "a"
        // must still be rejected, although the walked byte was written over.
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie = EntryStreamTrie.from(dir -> new ScriptedStream(receiver -> {
            receiver.resetPathLength(0);
            addBytes(receiver, "pz");
            receiver.resetPathLength(1);
            addBytes(receiver, "a");
        }, "pm"), VERSION);
        assertRejected(trie, Direction.FORWARD);

        // The valid orders of the same keys are accepted.
        checkedWalk(trie(Arrays.asList(descent("a"), descent("ab"), returnPath("ab"), returnPath("a"), descent("b"), returnPath("")),
                         null).basicCursor(Direction.FORWARD), false);
        checkedWalk(trie(Arrays.asList(descent("b"), descent("a"), descent("ab"), returnPath("a"), returnPath("")),
                         null).basicCursor(Direction.REVERSE), false);
    }

    /// The stream's values are only valid for the features it reports for an entry (see
    /// [EntryStreamTrie.EntryStream]), and the cursor must not return them for an entry that does not report them,
    /// even when it is asked for them directly.
    @Test
    public void testValuesAreOnlyTakenForReportedFeatures()
    {
        LivePoint live = new LivePoint(ByteComparable.EMPTY, 1);
        DeletionMarker deletion = new DeletionMarker(ByteComparable.EMPTY, -1, 1);
        List<Entry> entries = Arrays.asList(new Entry(bytes(""), false, true, null, null),
                                            new Entry(bytes("a"), false, false, live, deletion),
                                            new Entry(bytes("b"), false, false, null, null),
                                            new Entry(bytes("c"), false, false, live, null),
                                            new Entry(bytes("d"), false, false, null, deletion),
                                            new Entry(bytes("d"), true, false, null, null),
                                            new Entry(bytes("e"), false, false, null, null));
        try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = trie(entries, null).basicCursor(Direction.FORWARD))
        {
            for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
            {
                if ((position & Cursor.MAY_HAVE_CONTENT_BIT) == 0)
                    assertNull(Cursor.toString(position), cursor.content());
                if ((position & Cursor.MAY_HAVE_DELETION_BIT) == 0)
                    assertNull(Cursor.toString(position), cursor.deletion());
            }
        }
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
                try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = trie(points, seed, Roots.AT_ROOT).basicCursor(Direction.FORWARD))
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
        testApply(Roots.AT_ROOT);
    }

    /// As [#testApply], with the deletion branches of the stream rooted below the root of the trie.
    @Test
    public void testApplyWithBranchRootsBelowTheRoot()
    {
        testApply(Roots.PER_RUN);
    }

    /// Basic deletion-aware cursors can mark positions inside a deletion branch as deletion branch roots, and the mark
    /// must be ignored there: applying the stream must have the same effect as applying it without the nested marks.
    @Test
    public void testApplyWithNestedBranchRoots()
    {
        testApply(Roots.NESTED);
    }

    private void testApply(Roots roots)
    {
        boolean deletionsAtFixedPoints = roots == Roots.AT_ROOT;
        qt().forAll(dataPointPairGen(), integers().all(), booleans().all())
            .checkAssert((pair, seed, forceCopy) -> {
                List<DataPoint> existing = pair.get(0);
                List<DataPoint> update = pair.get(1);
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = fromList(existing, forceCopy, deletionsAtFixedPoints);
                List<DataPoint> expected = toList(fromList(existing).mergeWith(fromList(update),
                                                                               LivePoint::combine,
                                                                               DeletionMarker::combine,
                                                                               DeletionMarker::applyTo,
                                                                               false));
                try
                {
                    trie.apply(trie(update, seed, roots),
                               DataPoint::combineLive,
                               DataPoint::combineDeletion,
                               DataPoint::deleteLive,
                               DataPoint::deleteLive,
                               deletionsAtFixedPoints,
                               v -> forceCopy);
                }
                catch (TrieSpaceExhaustedException e)
                {
                    throw new AssertionError(e);
                }
                assertEquals(expected, toList(trie));
            });
    }

    /// A stream trie can only be walked in order, which is all that writing it in the on-disk format takes. The walks
    /// of deletion-aware tries replayed as entry streams, in the direction that the writer walks, must read back as
    /// the tries they came from.
    @Test
    public void testWrite()
    {
        qt().forAll(dataPointListGen(), integers().all())
            .checkAssert((points, seed) -> {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(points);
                for (TrieUtil.OnDiskWriterKind kind : TrieUtil.MAIN_ON_DISK_WRITER_KINDS)
                {
                    List<Entry> entries = BasicCursorWalks.walk(source.basicCursor(kind.walkDirection)).stream().map(Entry::of).collect(Collectors.toList());
                    try (DataOutputBuffer out = kind.newOutput())
                    {
                        long root = OnDiskDeletionAwareTrieWriter.write(trie(entries, new Random(seed)), LIVE, MARKER, out, kind.nodeWriterType, kind.walkDirection);
                        TrieUtil.assertTriesEqual(source, OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE, MARKER, VERSION, kind.childOrder(), root));
                    }
                    catch (IOException e)
                    {
                        throw new AssertionError(kind.toString(), e);
                    }
                }
            });
    }

    /// Processing a basic trie must close the cursor it walks, which closes the stream.
    @Test
    public void testProcessClosesCursor()
    {
        List<ListStream> streams = new ArrayList<>();
        List<Entry> entries = entries(List.of(livePoint(1, 1), livePoint(20, 2)), Roots.AT_ROOT);
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie = EntryStreamTrie.from(dir -> {
                                                                                      ListStream stream = new ListStream(entries, new Random(1));
                                                                                      streams.add(stream);
                                                                                      return stream;
                                                                                  },
                                                                                  VERSION);
        trie.dumpAsBasic();
        assertEquals(1, streams.size());
        assertTrue("The stream was not closed", streams.get(0).closed);
    }

    private static BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie(List<DataPoint> points, int seed, Roots roots)
    {
        return trie(entries(points, roots), new Random(seed));
    }

    /// A trie of a stream of the given entries, which must be in the order of the walk the trie is used for. If `rand`
    /// is null, every key is given from the start.
    private static BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie(List<Entry> entries, Random rand)
    {
        long seed = rand != null ? rand.nextLong() : 0;
        return EntryStreamTrie.from(dir -> new ListStream(entries, rand != null ? new Random(seed) : null), VERSION);
    }

    private static void assertRejected(Direction direction, Entry... entries)
    {
        assertRejected(trie(Arrays.asList(entries), null), direction);
    }

    /// Walks the trie and checks that the cursor rejects it with an assertion. (The walk is not checked here, as the
    /// checks would also fail for out-of-order entries.)
    private static void assertRejected(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie, Direction direction)
    {
        boolean rejected = false;
        try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = trie.basicCursor(direction))
        {
            for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
            {
                cursor.content();
                cursor.deletion();
            }
        }
        catch (AssertionError e)
        {
            rejected = Arrays.stream(e.getStackTrace())
                             .anyMatch(frame -> frame.getClassName().equals(EntryStreamCursor.class.getName()));
            if (!rejected)
                throw e;
        }
        assertTrue("Out-of-order entries were not rejected", rejected);
    }

    /// An entry of a stream: its key, whether it is on the return path, and what it presents.
    static class Entry
    {
        final byte[] key;
        final boolean onReturnPath;
        final boolean deletionBranchRoot;
        final LivePoint content;
        final DeletionMarker deletion;

        Entry(byte[] key, boolean onReturnPath, boolean deletionBranchRoot, LivePoint content, DeletionMarker deletion)
        {
            this.key = key;
            this.onReturnPath = onReturnPath;
            this.deletionBranchRoot = deletionBranchRoot;
            this.content = content;
            this.deletion = deletion;
        }

        static Entry of(Step step)
        {
            return new Entry(step.path, step.onReturnPath, step.isDeletionBranchRoot, (LivePoint) step.content, (DeletionMarker) step.deletion);
        }

        Entry withRoot()
        {
            return new Entry(key, onReturnPath, true, content, deletion);
        }

        int features()
        {
            int features = 0;
            if (content != null)
                features |= EntryStreamTrie.HAS_CONTENT;
            if (deletion != null)
                features |= EntryStreamTrie.HAS_DELETION;
            if (deletionBranchRoot)
                features |= EntryStreamTrie.IS_DELETION_ROOT;
            if (onReturnPath)
                features |= EntryStreamTrie.IS_ON_RETURN_PATH;
            return features;
        }

        @Override
        public String toString()
        {
            return new Step(key, onReturnPath, deletionBranchRoot, content, deletion).toString();
        }
    }

    private static Entry descent(String key)
    {
        return new Entry(bytes(key), false, false, null, null);
    }

    private static Entry returnPath(String key)
    {
        return new Entry(bytes(key), true, false, null, null);
    }

    /// The steps that a walk of a cursor over the given entries records.
    private static List<Step> steps(List<Entry> entries)
    {
        return entries.stream()
                      .filter(e -> (e.features() & ~EntryStreamTrie.IS_ON_RETURN_PATH) != 0)
                      .map(e -> new Step(e.key, e.onReturnPath, e.deletionBranchRoot, e.content, e.deletion))
                      .collect(Collectors.toList());
    }

    /// The entries for the given sorted data points, with deletion branch roots as specified.
    static List<Entry> entries(List<DataPoint> points, Roots roots)
    {
        List<Entry> entries = new ArrayList<>();
        for (DataPoint point : points)
        {
            Entry entry = new Entry(point.position().asByteComparableArray(VERSION), false, false, point.live(), point.marker());
            entries.add(roots == Roots.NESTED && entry.deletion != null ? entry.withRoot() : entry);
        }

        if (roots == Roots.AT_ROOT)
        {
            entries.add(0, new Entry(new byte[0], false, true, null, null));
            return entries;
        }

        // Root a branch at the longest prefix shared by the first and last boundary of each run of deletions. As the
        // keys of the data points are of the same length, the roots are not at any data point.
        List<Entry> rootsAdded = new ArrayList<>();
        byte[] runStart = null;
        for (Entry entry : entries)
        {
            DeletionMarker marker = entry.deletion;
            if (marker == null || marker.leftSide == marker.rightSide)
                continue;
            if (marker.leftSide < 0)
                runStart = entry.key;
            if (marker.rightSide < 0)
            {
                byte[] root = Arrays.copyOf(runStart, commonPrefixLength(runStart, entry.key));
                if (rootsAdded.stream().noneMatch(r -> Arrays.equals(r.key, root)))
                    rootsAdded.add(new Entry(root, false, true, null, null));
            }
        }
        entries.addAll(rootsAdded);
        entries.sort((a, b) -> compareInWalkOrder(a, b, Direction.FORWARD));
        return entries;
    }

    /// Random entries in the order of the walk in the given direction, with return-path entries, empty entries and
    /// deletion branch roots anywhere on the descent path, i.e. also nested ones. The entries are not meant to be
    /// applied, thus their content and deletions need not be consistent.
    static List<Entry> randomEntries(Random rand, Direction direction)
    {
        byte[] alphabet = { 0x00, 0x01, 0x41, 0x7F, (byte) 0x80, (byte) 0xFF };
        List<byte[]> keys = new ArrayList<>();
        int keyCount = rand.nextInt(12);
        for (int i = 0; i < keyCount; ++i)
        {
            byte[] key = new byte[rand.nextInt(5)];
            for (int j = 0; j < key.length; ++j)
                key[j] = alphabet[rand.nextInt(alphabet.length)];
            if (keys.stream().noneMatch(k -> Arrays.equals(k, key)))
                keys.add(key);
        }

        List<Entry> entries = new ArrayList<>();
        int timestamp = 0;
        for (byte[] key : keys)
        {
            ByteComparable position = ByteComparable.preencoded(VERSION, key);
            boolean descent = rand.nextInt(4) != 0;
            if (descent)
                entries.add(new Entry(key,
                                      false,
                                      rand.nextInt(4) == 0,
                                      rand.nextBoolean() ? new LivePoint(position, ++timestamp) : null,
                                      rand.nextInt(3) == 0 ? new DeletionMarker(position, -1, ++timestamp) : null));
            if (!descent || rand.nextInt(3) == 0)
                entries.add(new Entry(key,
                                      true,
                                      false,
                                      null,
                                      rand.nextInt(4) != 0 ? new DeletionMarker(position, ++timestamp, -1) : null));
        }
        entries.sort((a, b) -> compareInWalkOrder(a, b, direction));
        return entries;
    }

    /// Compares the positions of two entries in the order of a walk in the given direction: a node's descent path
    /// precedes its branch, its return path follows it, and children are visited in the order of the direction.
    static int compareInWalkOrder(Entry a, Entry b, Direction direction)
    {
        int common = commonPrefixLength(a.key, b.key);
        if (common < a.key.length && common < b.key.length)
        {
            int ab = a.key[common] & 0xFF;
            int bb = b.key[common] & 0xFF;
            return direction.lt(ab, bb) ? -1 : 1;
        }
        if (a.key.length == b.key.length)
            return Boolean.compare(a.onReturnPath, b.onReturnPath);
        if (a.key.length < b.key.length)
            return a.onReturnPath ? 1 : -1; // a is the prefix
        else
            return b.onReturnPath ? -1 : 1; // b is the prefix
    }

    static int commonPrefixLength(byte[] a, byte[] b)
    {
        int common = 0;
        while (common < a.length && common < b.length && a[common] == b[common])
            ++common;
        return common;
    }

    private static byte[] bytes(String s)
    {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static void addBytes(EntryStreamTrie.BytesReceiver receiver, String s)
    {
        for (byte b : bytes(s))
            receiver.addPathByte(b & 0xFF);
    }

    /// Walks the cursor to its end and returns the same steps as [BasicCursorWalks#walk], checking that every position
    /// follows the previous one in the walk, and that the cursor only returns values for the features its positions
    /// report.
    static List<Step> checkedWalk(BasicDeletionAwareCursor<?, ?> cursor, boolean multiple)
    {
        List<Step> steps = new ArrayList<>();
        TriePathReconstructor path = new TriePathReconstructor();
        Direction direction = cursor.direction();
        try (cursor)
        {
            long previous = Long.MIN_VALUE;
            long position = cursor.encodedPosition();
            assertTrue(Cursor.toString(position), Cursor.isRootPosition(position) || Cursor.isExhausted(position));
            while (!Cursor.isExhausted(position))
            {
                int depth = Cursor.depth(position);
                if (previous != Long.MIN_VALUE)
                {
                    String where = Cursor.toString(previous) + " -> " + Cursor.toString(position);
                    int previousDepth = Cursor.depth(previous);
                    if (depth > previousDepth)
                    {
                        assertFalse("Descent from a return-path position " + where, Cursor.isOnReturnPath(previous));
                        if (!multiple)
                            assertEquals("Descent by more than one step " + where, previousDepth + 1, depth);
                    }
                    else
                    {
                        assertTrue("Position does not advance " + where, Cursor.compare(position, previous) > 0);
                        if (depth > 0)
                        {
                            // As in VerificationCursor, a return-path position can be that of the walked node, or of
                            // a later sibling that the walk did not stop at on the descent.
                            int walkedByte = path.keyBytes[depth - 1] & 0xFF;
                            int transition = Cursor.incomingTransition(position);
                            assertTrue("Position out of order " + where,
                                       direction.lt(walkedByte, transition) || walkedByte == transition && Cursor.isOnReturnPath(position));
                        }
                    }
                }
                if (depth > 0)
                {
                    path.resetPathLength(depth - 1);
                    path.addPathByte(Cursor.incomingTransition(position));
                }
                else
                    path.resetPathLength(0);

                Object content = cursor.content();
                Object deletion = cursor.deletion();
                if ((position & Cursor.MAY_HAVE_CONTENT_BIT) == 0)
                    assertNull("Content without the flag at " + Cursor.toString(position), content);
                if ((position & Cursor.MAY_HAVE_DELETION_BIT) == 0)
                    assertNull("Deletion without the flag at " + Cursor.toString(position), deletion);
                boolean isDeletionBranchRoot = BasicDeletionAwareCursor.isDeletionBranchRoot(position);
                if (content != null || deletion != null || isDeletionBranchRoot)
                    steps.add(new Step(path.getTrimmedPathBytes(), Cursor.isOnReturnPath(position), isDeletionBranchRoot, content, deletion));

                previous = position;
                position = multiple ? cursor.advanceMultiple(path) : cursor.advance();
            }
        }
        return steps;
    }

    /// An entry stream over a list of entries given in order. Each key is given by resetting the path to a random
    /// length up to the length of the prefix it shares with the previous key, so that the stream repeats some of the
    /// bytes the cursor already has, and sometimes by giving part of the key, resetting to an earlier point and
    /// giving the rest of it again. If no random generator is given, each key is given from the start.
    ///
    /// Like [org.apache.cassandra.db.partitions.PartitionIteratorTrieStream], the stream keeps the values of an earlier
    /// entry when an entry has none, which the cursor must not return for that entry.
    static class ListStream implements EntryStreamTrie.EntryStream<LivePoint, DeletionMarker>
    {
        final List<Entry> entries;
        final Random rand;
        int next = 0;
        byte[] previousKey = new byte[0];
        LivePoint content;
        DeletionMarker deletion;
        boolean closed;

        ListStream(List<Entry> entries, Random rand)
        {
            this.entries = entries;
            this.rand = rand;
        }

        @Override
        public int advance(EntryStreamTrie.BytesReceiver receiver)
        {
            assert !closed;
            if (next >= entries.size())
                return EntryStreamTrie.EXHAUSTED;

            Entry entry = entries.get(next++);
            byte[] key = entry.key;
            if (rand == null)
            {
                receiver.resetPathLength(0);
                for (byte b : key)
                    receiver.addPathByte(b & 0xFF);
            }
            else
            {
                int keep = rand.nextInt(commonPrefixLength(key, previousKey) + 1);
                receiver.resetPathLength(keep);
                if (keep < key.length && rand.nextInt(3) == 0)
                {
                    // Give part of the key, and continue from an earlier point.
                    int partEnd = keep + 1 + rand.nextInt(key.length - keep);
                    for (int i = keep; i < partEnd; ++i)
                        receiver.addPathByte(key[i] & 0xFF);
                    keep = rand.nextInt(partEnd + 1);
                    receiver.resetPathLength(keep);
                }
                for (int i = keep; i < key.length; ++i)
                    receiver.addPathByte(key[i] & 0xFF);
            }
            previousKey = key;

            if (entry.content != null)
                content = entry.content;
            if (entry.deletion != null)
                deletion = entry.deletion;
            return entry.features();
        }

        @Override
        public LivePoint content()
        {
            return content;
        }

        @Override
        public DeletionMarker deletion()
        {
            return deletion;
        }

        @Override
        public void close()
        {
            closed = true;
        }
    }

    /// A stream with an entry at the given key, followed by one whose key is given by the given script.
    static class ScriptedStream implements EntryStreamTrie.EntryStream<LivePoint, DeletionMarker>
    {
        final Consumer<EntryStreamTrie.BytesReceiver> script;
        final String firstKey;
        int next = 0;

        ScriptedStream(Consumer<EntryStreamTrie.BytesReceiver> script, String firstKey)
        {
            this.script = script;
            this.firstKey = firstKey;
        }

        @Override
        public int advance(EntryStreamTrie.BytesReceiver receiver)
        {
            switch (next++)
            {
                case 0:
                    receiver.resetPathLength(0);
                    addBytes(receiver, firstKey);
                    return 0;
                case 1:
                    script.accept(receiver);
                    return 0;
                default:
                    return EntryStreamTrie.EXHAUSTED;
            }
        }

        @Override
        public LivePoint content()
        {
            return null;
        }

        @Override
        public DeletionMarker deletion()
        {
            return null;
        }

        @Override
        public void close()
        {
        }
    }
}
