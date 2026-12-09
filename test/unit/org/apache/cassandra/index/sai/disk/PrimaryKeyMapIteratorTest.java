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

package org.apache.cassandra.index.sai.disk;

import java.util.Set;

import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;

public class PrimaryKeyMapIteratorTest extends SAITester.Versioned.RowAware
{
    @Test
    public void testSkipToRangeStartBeforeFirstKey() throws Throwable
    {
        for (boolean wide : new boolean[]{ false, true })
        {
            createTable(wide ? "CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))"
                             : "CREATE TABLE %s (pk int PRIMARY KEY, v int)");
            String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            int rows = 0;
            for (int pk = 0; pk < 10; pk++)
            {
                for (int ck = 0; ck < (wide ? 2 : 1); ck++, rows++)
                {
                    if (wide)
                        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
                    else
                        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
                }
            }
            flush();

            SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
            IndexContext indexContext = createIndexContext(index, Int32Type.instance);
            IndexDescriptor indexDescriptor = IndexDescriptor.load(sstable, Set.of(indexContext));
            Token.TokenFactory tokenFactory = sstable.getPartitioner().getTokenFactory();
            Token start = tokenFactory.fromLongValue(sstable.getFirst().getToken().getLongValue() - 1);
            Token end = sstable.getPartitioner().getMinimumToken();
            try (SSTableContext context = SSTableContext.create(sstable, indexDescriptor.perSSTableComponents());
                 KeyRangeIterator keys = PrimaryKeyMapIterator.create(context, Range.makeRowRange(start, end)))
            {
                keys.skipTo(context.primaryKeyFactory().createTokenOnly(start));
                assertThat(Iterators.size(keys)).isEqualTo(rows);
            }
        }
    }
}
