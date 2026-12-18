/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.RANGE_SERDE;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Covers the state machine of [OnDiskBaseRangeCursor] over nodes with more children than a sparse node
/// can hold.
///
/// The round-trip comparisons in the other on-disk tests only walk both directions, which never asks
/// for the active range state. That state is computed by descending to the nearest content with
/// [OnDiskReadNodeType#getFirstChild], reached only when [RangeCursor#state] is asked for after a
/// skip, which is what [RangeTrie#applicableRange] does. Getting to the bitmap and dense
/// implementations of it needs a wider alphabet than the other tests use, transitions at or above
/// 0xE0 to tell a full bitmap cardinality from a truncated one, and keys long enough that the child
/// pointers take more than one byte.
@RunWith(Parameterized.class)
public class OnDiskRangeTrieTest
{
    /// The node writer the tries are serialized with, and the kind of output it writes to. Tests that write to a
    /// file directly get the pages of the file whatever the kind says.
    @Parameterized.Parameter
    public TrieUtil.OnDiskWriterKind kind = TrieUtil.IMMEDIATE;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object[]> kinds()
    {
        return TrieUtil.asParameters(TrieUtil.ON_DISK_WRITER_KINDS);
    }

    @BeforeClass
    public static void setUp()
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
    }

    /// 30 transitions, a third of them at or above 0xE0. [OnDiskWriteNodeType#selectChildrenType]
    /// picks a bitmap node for this many children.
    private static final int[] BITMAP_TRANSITIONS =
    { 0x00, 0x01, 0x07, 0x0d, 0x1f, 0x32, 0x40, 0x4d, 0x64, 0x78, 0x7f, 0x96, 0xaa, 0xbe, 0xc8, 0xd2,
      0xdc, 0xdf, 0xe0, 0xe1, 0xe6, 0xeb, 0xf0, 0xf5, 0xfa, 0xfb, 0xfc, 0xfd, 0xfe, 0xff };

    private static int[] denseTransitions()
    {
        int[] transitions = new int[256];
        for (int i = 0; i < transitions.length; ++i)
            transitions[i] = i;
        return transitions;
    }

    @Test
    public void testBitmapAtRoot() throws IOException
    {
        testWideNode(0, BITMAP_TRANSITIONS, 1);
    }

    @Test
    public void testBitmapBelowRoot() throws IOException
    {
        testWideNode(2, BITMAP_TRANSITIONS, 1);
    }

    /// A dense root is the only node that can have a child at transition 0xFF and be the last thing in
    /// the file, because the writer emits the root last.
    @Test
    public void testDenseAtRoot() throws IOException
    {
        testWideNode(0, denseTransitions(), 1);
    }

    @Test
    public void testDenseBelowRoot() throws IOException
    {
        testWideNode(2, denseTransitions(), 1);
    }

    /// Long keys push the children far enough apart that their pointers need more than one byte.
    @Test
    public void testWideNodesWithMultiBytePointers() throws IOException
    {
        testWideNode(2, BITMAP_TRANSITIONS, 128);
    }

    /// Builds a range trie whose keys are `prefixLength` fixed bytes, one of the given transitions,
    /// then `suffixLength` fixed bytes, with a range spanning every consecutive pair of transitions,
    /// and compares the on-disk read of it against the in-memory original.
    private void testWideNode(int prefixLength, int[] transitions, int suffixLength) throws IOException
    {
        InMemoryRangeTrie<TestRangeState> expected = TestRangeState.fromList(markers(prefixLength, transitions, suffixLength));
        File file = OnDiskTrieWriter.write(expected, RANGE_SERDE, new File(java.io.File.createTempFile("rangetrie", ".trie")), kind.nodeWriterType, kind.walkDirection);

        try (FileTries.Range<TestRangeState> actual = FileTries.openRange(file, RANGE_SERDE, kind.childOrder()))
        {
            TrieUtil.assertTriesEqual(expected, actual);
            assertApplicableRangesEqual(expected, actual, prefixLength, suffixLength);
        }
    }

    /// [RangeTrie#applicableRange] descends along the key and then asks for the state, which is the
    /// path a memtable merge takes. Probes stop above the wide node, on it, inside a key and past the
    /// end of one.
    private void assertApplicableRangesEqual(RangeTrie<TestRangeState> expected,
                                             RangeTrie<TestRangeState> actual,
                                             int prefixLength,
                                             int suffixLength)
    {
        if (prefixLength > 0)
            assertApplicableRangeEqual(expected, actual, key(prefixLength, -1, 0));
        for (int transition = 0; transition <= 0xFF; ++transition)
        {
            assertApplicableRangeEqual(expected, actual, key(prefixLength, transition, 0));
            assertApplicableRangeEqual(expected, actual, key(prefixLength, transition, suffixLength / 2));
            assertApplicableRangeEqual(expected, actual, key(prefixLength, transition, suffixLength));
            assertApplicableRangeEqual(expected, actual, key(prefixLength, transition, suffixLength + 1));
        }
    }

    private void assertApplicableRangeEqual(RangeTrie<TestRangeState> expected,
                                            RangeTrie<TestRangeState> actual,
                                            ByteComparable key)
    {
        assertEquals("Applicable range at " + key.byteComparableAsString(VERSION),
                     expected.applicableRange(key),
                     actual.applicableRange(key));
    }

    /// A tail has to present the ranges that are active when its branch is entered and when it is left,
    /// as content on its root. Neither the walks in [TrieUtil#assertTriesEqual] nor the applicable-range
    /// probes above ask for that, and the flag on the root position that tells a consumer to look for it
    /// is separate from the content itself.
    @Test
    public void testTailsAlongAForwardWalk() throws IOException
    {
        assertTailsEqual(Direction.FORWARD, BITMAP_TRANSITIONS);
    }

    /// The same from a reverse walk. The ascent side of a tail's root is the side the walk has not yet
    /// presented, which for a reverse walk is the one a node carries its content on, so the two
    /// directions reach it by different routes.
    @Test
    public void testTailsAlongAReverseWalk() throws IOException
    {
        assertTailsEqual(Direction.REVERSE, BITMAP_TRANSITIONS);
    }

    /// The same over a dense node. The tail of its node looks for the nearest content on both sides, i.e. for the
    /// first child of the node in the tail's direction and in the opposite one, whichever way the cursor it is taken
    /// from walks and whichever of the children the node has closest.
    @Test
    public void testTailsOverADenseNodeAlongAForwardWalk() throws IOException
    {
        assertTailsEqual(Direction.FORWARD, denseTransitions());
    }

    @Test
    public void testTailsOverADenseNodeAlongAReverseWalk() throws IOException
    {
        assertTailsEqual(Direction.REVERSE, denseTransitions());
    }

    /// Takes the tail in both directions at every position of a walk in the given one, and compares it
    /// against the tail the in-memory trie the file was written from gives at the same place.
    private void assertTailsEqual(Direction walkDirection, int[] transitions) throws IOException
    {
        InMemoryRangeTrie<TestRangeState> expected = TestRangeState.fromList(markers(0, transitions, 1));
        try (FileTries.Range<TestRangeState> actual = TrieUtil.onDiskFileRoundtrip(expected, RANGE_SERDE, RANGE_SERDE, kind))
        {
            RangeCursor<TestRangeState> expectedCursor = expected.cursor(walkDirection);
            RangeCursor<TestRangeState> actualCursor = actual.cursor(walkDirection);
            long position = expectedCursor.encodedPosition();
            assertEquals(Cursor.toString(position), Cursor.toString(actualCursor.encodedPosition()));
            while (!Cursor.isExhausted(position))
            {
                // Taking a tail on the return path is not permitted.
                if (!Cursor.isOnReturnPath(position))
                    for (Direction tailDirection : Direction.values())
                        assertTailsEqual(expectedCursor.tailCursor(tailDirection),
                                         actualCursor.tailCursor(tailDirection));
                position = expectedCursor.advance();
                assertEquals(Cursor.toString(position), Cursor.toString(actualCursor.advance()));
            }
        }
    }

    /// Compares the two tails, and before walking them (which consumes them) the tails they in turn give
    /// at their root: a tail presents content at its root that is not the node's own, and a tail taken
    /// there has to present the same.
    private void assertTailsEqual(RangeCursor<TestRangeState> expected, RangeCursor<TestRangeState> actual)
    {
        for (Direction nestedDirection : Direction.values())
            TrieUtil.assertCursorWalksEqual(expected.tailCursor(nestedDirection),
                                            actual.tailCursor(nestedDirection));
        TrieUtil.assertCursorWalksEqual(expected, actual);
    }

    /// [BaseTrie#tailTrie] hands back a trie that keeps a cursor as the position to make its cursors from, and has
    /// no close of its own for the caller to reach that cursor with. The cursor must therefore be released before the
    /// trie is returned, and must still be able to produce tails afterwards -- which, for a range cursor, means reading
    /// the deletions active at the tail's root out of the file again, with a buffer of the tail's own.
    ///
    /// The probes stop above the wide node, on it, inside a key and past the end of one, and land on transitions the
    /// trie does not have, so that both the tail branch of [RangeTrie#tailTrie] and its covering-state one are taken.
    @Test
    public void testTailTrieReleasesItsCursor() throws IOException
    {
        final int prefixLength = 2;
        final int suffixLength = 4;
        InMemoryRangeTrie<TestRangeState> expected = TestRangeState.fromList(markers(prefixLength, BITMAP_TRANSITIONS, suffixLength));
        File file = OnDiskTrieWriter.write(expected, RANGE_SERDE, new File(java.io.File.createTempFile("rangetrie", ".trie")), kind.nodeWriterType, kind.walkDirection);

        ChannelProxy channel = new ChannelProxy(file);
        TrieUtil.CountingRebuffererFactory factory = new TrieUtil.CountingRebuffererFactory(FileTries.openChunkReader(channel));
        try (FileTries.Range<TestRangeState> actual = new FileTries.Range<>(factory, channel, RANGE_SERDE, kind.childOrder()))
        {
            for (int transition = 0; transition <= 0xFF; ++transition)
            {
                for (int suffix = 0; suffix <= suffixLength + 1; ++suffix)
                {
                    ByteComparable.Preencoded key = key(prefixLength, transition, suffix);
                    int before = factory.outstanding;
                    RangeTrie<TestRangeState> tail = actual.tailTrie(key);
                    assertEquals("tailTrie must not keep a rebufferer, at " + key.byteComparableAsString(VERSION),
                                 before, factory.outstanding);
                    TrieUtil.assertTriesEqual(expected.tailTrie(key), tail);
                    assertEquals("The walks of the tail must close their cursors, at " + key.byteComparableAsString(VERSION),
                                 before, factory.outstanding);
                }
            }
        }
    }

    /// A range that covers a whole branch puts a marker on both sides of the same node: one presented
    /// on descent and one on the way back up. That is the only shape that fills both content slots of
    /// a generic-content node, and it is what a partition-level deletion looks like in a trie-backed
    /// partition update.
    @Test
    public void testContentOnBothSidesOfANode() throws IOException
    {
        assertBranchRoundTrips(ByteComparable.EMPTY);       // whole trie, i.e. content on the root
        assertBranchRoundTrips(key(3, -1, 0));              // content on a node below the root
    }

    private void assertBranchRoundTrips(ByteComparable branchKey) throws IOException
    {
        TestRangeState covering = new TestRangeState(branchKey, false, 1, 1);
        RangeTrie<TestRangeState> expected = RangeTrie.branch(branchKey, VERSION, covering);

        try (FileTries.Range<TestRangeState> actual = TrieUtil.onDiskFileRoundtrip(expected, RANGE_SERDE, RANGE_SERDE, kind))
        {
            TrieUtil.assertTriesEqual(expected, actual);
        }
    }

    /// Corrupt bytes, as a damaged commit-log record or message payload would present them, must be reported as
    /// corruption, as [OnDiskTrieTest#testCorruptTriesFailAsCorruption] checks for plain tries: a walk over them must
    /// neither hang nor fail with any other exception. A range cursor also reads the file to work out the state active
    /// after a skip and the content at a tail's root, so the walk here skips, asks for the state at every position,
    /// closes cursors early and takes tails of closed ones.
    @Test
    public void testCorruptTriesFailAsCorruption() throws IOException
    {
        final int maxSteps = 1_000_000;
        Random rand = new Random(7);
        int rejected = 0;
        for (int iteration = 0; iteration < 500; ++iteration)
        {
            // Keys of one length, so that none is a prefix of another and the markers can be placed in key order.
            int keyLength = 1 + rand.nextInt(6);
            int count = 2 + rand.nextInt(29);
            TreeSet<String> keys = new TreeSet<>();
            while (keys.size() < count)
            {
                StringBuilder key = new StringBuilder();
                for (int j = 0; j < keyLength; ++j)
                    key.append((char) (rand.nextInt(4) == 0 ? rand.nextInt(256) : 'a' + rand.nextInt(4)));
                keys.add(key.toString());
            }
            List<TestRangeState> markers = new ArrayList<>();
            int active = -1;
            for (String key : keys)
            {
                boolean last = key.equals(keys.last());
                if (last && active == -1)
                    break;
                int next = -1;
                if (active == -1 || !last && rand.nextBoolean())
                {
                    do
                    {
                        next = rand.nextInt(100);
                    }
                    while (next == active);
                }
                markers.add(new TestRangeState(TrieUtil.directComparable(key), active, next));
                active = next;
            }

            byte[] bytes;
            try (DataOutputBuffer out = kind.newOutput())
            {
                OnDiskTrieWriter.write(TestRangeState.fromList(TestRangeState.verify(markers)), RANGE_SERDE, out, kind.nodeWriterType, kind.walkDirection);
                bytes = out.toByteArray();
            }
            // Over the bytes as written the walk must go through, which also shows that the skips it makes are valid.
            walkRandomly(rand, bytes, maxSteps);

            int flips = 1 + rand.nextInt(3);
            for (int i = 0; i < flips; ++i)
                bytes[rand.nextInt(bytes.length)] = (byte) rand.nextInt(256);
            try
            {
                walkRandomly(rand, bytes, maxSteps);
            }
            catch (UncheckedIOException e)
            {
                assertTrue(e.getMessage(), e.getCause() instanceof IOException);
                ++rejected;
            }
        }
        // Make sure the test is not passing because no corruption is detected.
        assertTrue("Only " + rejected + " corrupt tries rejected", rejected > 100);
    }

    private void walkRandomly(Random rand, byte[] bytes, int maxSteps)
    {
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        OnDiskRangeTrie<TestRangeState> trie = OnDiskRangeTrie.open(buffer, RANGE_UNTRUSTED, VERSION, kind.childOrder(), buffer.limit());
        Direction direction = rand.nextBoolean() ? Direction.FORWARD : Direction.REVERSE;
        // Not verified: corrupt bytes can list transitions out of order, which the reader does not check.
        TrieUtil.walkRandomlyAndClose(rand, trie.makeCursor(direction), new int[1], maxSteps, (cursor, position) -> cursor.state());
    }

    /// [TrieUtil#RANGE_SERDE] for walks over corrupt data. It takes the content's bytes out of the reader's stream,
    /// which is the reader's to get right, and rejects bytes it cannot parse as corrupt, as a production deserializer
    /// does; `RANGE_SERDE` trusts its input and can fail on it in other ways.
    private static final OnDiskCursor.DataDeserializer<TestRangeState> RANGE_UNTRUSTED = (rdr, length) -> {
        byte[] bytes = new byte[length];
        rdr.readFully(bytes);
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            return RANGE_SERDE.deserialize(in, length);
        }
        catch (RuntimeException e)
        {
            throw new IOException(e);
        }
    };

    /// A range spanning every consecutive pair of the given transitions, over the keys [#key] builds.
    private static List<TestRangeState> markers(int prefixLength, int[] transitions, int suffixLength)
    {
        List<TestRangeState> markers = new ArrayList<>();
        for (int i = 0; i + 1 < transitions.length; i += 2)
        {
            int value = i / 2 + 1;
            markers.add(new TestRangeState(key(prefixLength, transitions[i], suffixLength), -1, value));
            markers.add(new TestRangeState(key(prefixLength, transitions[i + 1], suffixLength), value, -1));
        }
        TestRangeState.verify(markers);
        return markers;
    }

    /// A key of `prefixLength` bytes of 0x21, the given transition, and `suffixLength` bytes of 0x42.
    /// A negative transition gives the prefix alone, i.e. a key that stops above the wide node.
    private static ByteComparable.Preencoded key(int prefixLength, int transition, int suffixLength)
    {
        byte[] bytes = new byte[transition < 0 ? prefixLength : prefixLength + 1 + suffixLength];
        Arrays.fill(bytes, 0, prefixLength, (byte) 0x21);
        if (transition >= 0)
        {
            bytes[prefixLength] = (byte) transition;
            Arrays.fill(bytes, prefixLength + 1, bytes.length, (byte) 0x42);
        }
        return ByteComparable.preencoded(VERSION, bytes);
    }
}
