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
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;

import com.google.common.base.Predicates;
import com.google.common.collect.Iterables;
import org.junit.Test;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// Puts, updates and deletions in a trie whose chain nodes share content cells.
public class InMemoryTrieSharedCellsTest
{
    private static final int OPERATIONS = 3000;
    @SuppressWarnings("StringOperationCanBeSimplified")
    private static final String DELETE = new String("delete");
    private static final InMemoryBaseTrie.UpsertTransformer<String, String> PUT_OR_DELETE = (existing, update) -> update == DELETE ? null : update;

    /// Random puts, updates and deletions of keys that are prefixes of each other, with and without forced copying,
    /// with recycled cells reused at the next mutation. Every external value is released once.
    @Test
    public void testRandomMutations() throws TrieSpaceExhaustedException
    {
        for (int seed = 0; seed < 20; ++seed)
            testRandomMutations(new Random(seed));
    }

    private void testRandomMutations(Random random) throws TrieSpaceExhaustedException
    {
        SharedCellsTestSerializer<String> serializer = new SharedCellsTestSerializer<>();
        InMemoryTrie<String> trie = InMemoryTrie.longLived(VERSION, BufferType.OFF_HEAP, null, serializer);
        TreeMap<String, String> expected = new TreeMap<>();
        Predicate<InMemoryBaseTrie.NodeFeatures<String>> forcedCopy = Predicates.alwaysTrue();
        for (int i = 0; i < OPERATIONS; ++i)
        {
            String key = randomKey(random);
            boolean delete = random.nextInt(4) == 0;
            String value = delete ? DELETE : "v" + i;
            switch (random.nextInt(4))
            {
                case 0:
                    trie.putRecursive(comparable(key), value, PUT_OR_DELETE);
                    break;
                case 1:
                    trie.apply(Trie.singleton(comparable(key), VERSION, value), PUT_OR_DELETE, Predicates.alwaysFalse());
                    break;
                case 2:
                    trie.apply(Trie.singleton(comparable(key), VERSION, value), PUT_OR_DELETE, forcedCopy);
                    break;
                default:
                    // a branching mutation
                    List<Trie<String>> mutation = new ArrayList<>();
                    mutation.add(Trie.singleton(comparable(key), VERSION, value));
                    String other = randomKey(random);
                    if (!other.equals(key))
                    {
                        mutation.add(Trie.singleton(comparable(other), VERSION, "w" + i));
                        expected.put(other, "w" + i);
                    }
                    trie.apply(Trie.merge(mutation, Trie.throwingResolver()), PUT_OR_DELETE, forcedCopy);
            }
            if (delete)
                expected.remove(key);
            else
                expected.put(key, value);
            verify(trie, expected);
        }

        for (String key : new ArrayList<>(expected.keySet()))
            trie.putRecursive(comparable(key), DELETE, PUT_OR_DELETE);
        assertEquals(0, Iterables.size(trie.values()));
        assertEquals(0L, trie.bufferManager.usedBufferSpace());
        assertEquals(0, serializer.liveExternalValues());
        trie.discardBuffers();
    }

    /// Content that shrinks in place below the size that can share a cell can share it afterwards.
    @Test
    public void testContentShrunkInPlaceCanShareCell() throws TrieSpaceExhaustedException
    {
        SharedCellsTestSerializer<String> serializer = new SharedCellsTestSerializer<>(30, true);
        BufferManagerMultibuf buffers = new BufferManagerMultibuf(BufferType.OFF_HEAP, InMemoryBaseTrie.ExpectedLifetime.SHORT, null);
        ContentManagerBytes<String> contentManager = new ContentManagerBytes<>(serializer, buffers);
        int id = contentManager.addContent("large", false);
        assertFalse(contentManager.canShareCell(id));
        serializer.setSize(8);
        id = contentManager.setContent(id, "small");
        assertTrue(contentManager.canShareCell(id));
        assertEquals("small", contentManager.getContent(id));
        buffers.discardBuffers();
    }

    /// A leaf whose content shares its cell gets a child without forced copying, and the chain leading to it is then
    /// extended. A reader that read the leaf's content id before must still find the content intact.
    @Test
    public void testLeafGetsChildWithoutForcedCopy() throws TrieSpaceExhaustedException
    {
        OpOrder readOrder = new OpOrder();
        // 26-byte content leaves room for two chain bytes in its cell.
        InMemoryTrie<String> trie = InMemoryTrie.longLived(VERSION, BufferType.OFF_HEAP, readOrder, new SharedCellsTestSerializer<>(26, true));
        trie.putRecursive(comparable("YQ"), "yq", PUT_OR_DELETE);
        trie.putRecursive(comparable("ZAB"), "zab", PUT_OR_DELETE);
        try (OpOrder.Group reader = readOrder.start())
        {
            int leaf = trie.root;
            for (byte b : "ZAB".getBytes())
                leaf = trie.getChild(leaf, b);
            assertEquals("zab", trie.getContent(leaf));

            trie.putRecursive(comparable("ZABC"), "zabc", PUT_OR_DELETE);
            // The root collapses onto the chain node for "AB", which may then grow by one byte.
            trie.putRecursive(comparable("YQ"), DELETE, PUT_OR_DELETE);
            assertEquals("zab", trie.getContent(leaf));
        }
        assertEquals("zab", trie.get(comparable("ZAB")));
        assertEquals("zabc", trie.get(comparable("ZABC")));
        assertNull(trie.get(comparable("YQ")));
        trie.discardBuffers();
    }

    private static String randomKey(Random random)
    {
        StringBuilder key = new StringBuilder();
        for (int length = 1 + random.nextInt(5); length > 0; --length)
            key.append((char) ('A' + random.nextInt(3)));
        return key.toString();
    }

    private static ByteComparable comparable(String key)
    {
        return ByteComparable.preencoded(VERSION, key.getBytes());
    }

    private static void verify(InMemoryTrie<String> trie, TreeMap<String, String> expected)
    {
        for (Map.Entry<String, String> entry : expected.entrySet())
            assertEquals(entry.getKey(), entry.getValue(), trie.get(comparable(entry.getKey())));
        assertEquals(expected.size(), Iterables.size(trie.values()));
    }
}
