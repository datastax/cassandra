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
package org.apache.cassandra.db.compaction;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.util.concurrent.RateLimiter;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class CompactionCursorTest extends CQLTester
{
    @Test
    public void testCursorsAreClosedWhenBuildingOneFails()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int pk = 0; pk < 2; pk++)
        {
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
            flush();
        }
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());

        List<RandomAccessReader> opened = new ArrayList<>();
        SSTableReader first = Mockito.spy(sstables.get(0));
        Mockito.doAnswer(invocation -> {
            RandomAccessReader reader = Mockito.spy((RandomAccessReader) invocation.callRealMethod());
            opened.add(reader);
            return reader;
        }).when(first).openDataReaderForScan(Mockito.any());
        SSTableReader second = Mockito.spy(sstables.get(1));
        FSReadError error = new FSReadError(new IOException("injected read error"), second.getFilename());
        Mockito.doThrow(error).when(second).openDataReaderForScan(Mockito.any());

        try (CompactionController controller = new CompactionController(cfs, Collections.emptySet(), Integer.MIN_VALUE))
        {
            assertThatThrownBy(() -> new CompactionCursor(OperationType.COMPACTION, Arrays.asList(first, second), null, controller,
                                                          RateLimiter.create(Double.MAX_VALUE), FBUtilities.nowInSeconds()))
            .isSameAs(error);
        }
        assertEquals(1, opened.size());
        Mockito.verify(opened.get(0)).close();
    }

    @Test
    public void testMergedCursorIsClosedWhenBuildingPurgeCursorFails()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int pk = 0; pk < 2; pk++)
        {
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
            flush();
        }
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());

        // Fail after the merged cursor has been built, so that it is the merged cursor that has to be closed.
        FSReadError error = new FSReadError(new IOException("injected read error"), sstables.get(0).getFilename());
        List<RandomAccessReader> opened = new ArrayList<>();
        List<SSTableReader> spies = new ArrayList<>();
        for (SSTableReader sstable : sstables)
        {
            SSTableReader spy = Mockito.spy(sstable);
            Mockito.doAnswer(invocation -> {
                RandomAccessReader reader = Mockito.spy((RandomAccessReader) invocation.callRealMethod());
                opened.add(reader);
                return reader;
            }).when(spy).openDataReaderForScan(Mockito.any());
            Mockito.doThrow(error).when(spy).mayHaveTombstones();
            spies.add(spy);
        }

        try (CompactionController controller = new CompactionController(cfs, Collections.emptySet(), Integer.MIN_VALUE))
        {
            assertThatThrownBy(() -> new CompactionCursor(OperationType.COMPACTION, spies, null, controller,
                                                          RateLimiter.create(Double.MAX_VALUE), FBUtilities.nowInSeconds()))
            .isSameAs(error);
        }
        assertEquals(2, opened.size());
        for (RandomAccessReader reader : opened)
            Mockito.verify(reader).close();
    }
}
