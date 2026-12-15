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

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.vector.GraphSearcherAccessManager;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A segment closes each thread's graph searcher from the thread that closes it, which is safe only if no search is open
 * on the searcher then. These tests pause a query as it ends its first on-disk graph search, compact its sstables away,
 * and check that the query still holds the old indexes, so they cannot close until the query has ended its searches.
 */
public class VectorSearchSegmentLifetimeTest extends VectorTester
{
    private static final AtomicBoolean armed = new AtomicBoolean();
    private static volatile CountDownLatch searchEnding;
    private static volatile CountDownLatch resume;

    @Test
    public void testOrderByAnn() throws Throwable
    {
        testSearchEndsBeforeItsIndexesAreReleased("SELECT k FROM %s ORDER BY v ANN OF [1, 1] LIMIT 3", 3);
    }

    @Test
    public void testBoundedAnn() throws Throwable
    {
        testSearchEndsBeforeItsIndexesAreReleased("SELECT k FROM %s WHERE GEO_DISTANCE(v, [5, 5]) < 1000000", 10);
    }

    /** Called by the injection as a graph search ends: pauses the first one until the test resumes it. */
    public static void onSearchEnding()
    {
        if (!armed.compareAndSet(true, false))
            return;
        searchEnding.countDown();
        try
        {
            if (!resume.await(1, TimeUnit.MINUTES))
                throw new AssertionError("the test did not resume the search");
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private void testSearchEndsBeforeItsIndexesAreReleased(String query, int expectedRows) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int k = 0; k < 10; k++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, vector(new float[]{ k, k }));
            if (k == 4)
                flush();
        }
        flush();

        var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index)).getIndexContext();
        List<SSTableIndex> before = new ArrayList<>(context.getView().getIndexes());
        assertEquals(2, before.size());

        Injection pause = Injections.newCustom("pause_graph_search_end")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(GraphSearcherAccessManager.class)
                                                           .onMethod("release")
                                                           .atEntry())
                                    .add(ActionBuilder.newActionBuilder()
                                                      .actions()
                                                      .doAction(Expression.expr(VectorSearchSegmentLifetimeTest.class.getName())
                                                                          .method("onSearchEnding")
                                                                          .args()))
                                    .build();
        searchEnding = new CountDownLatch(1);
        resume = new CountDownLatch(1);
        ErrorCapture errors = new ErrorCapture();
        ExecutorService queryThread = Executors.newSingleThreadExecutor();
        try
        {
            Injections.inject(pause);
            armed.set(true);
            Future<UntypedResultSet> rows = queryThread.submit(() -> execute(query));
            assertTrue("the query did not end a graph search", searchEnding.await(1, TimeUnit.MINUTES));

            compact();
            waitForAssert(() -> {
                for (SSTableIndex old : before)
                    assertFalse(context.getView().getIndexes().contains(old));
            });
            for (SSTableIndex old : before)
                assertFalse("an index was released while a search on it was open", old.isReleased());

            resume.countDown();
            assertEquals(expectedRows, rows.get(1, TimeUnit.MINUTES).size());
            for (SSTableIndex old : before)
                assertTrue(old.isReleased());
            assertEquals(List.of(), errors.messages());
        }
        finally
        {
            armed.set(false);
            resume.countDown();
            pause.disable();
            errors.stop();
            queryThread.shutdownNow();
        }
    }

    /** Collects the errors {@link GraphSearcherAccessManager} logs. */
    private static class ErrorCapture extends AppenderBase<ILoggingEvent>
    {
        private final Logger logger = (Logger) LoggerFactory.getLogger(GraphSearcherAccessManager.class);
        private final List<String> messages = new ArrayList<>();

        private ErrorCapture()
        {
            setContext((LoggerContext) LoggerFactory.getILoggerFactory());
            start();
            logger.addAppender(this);
        }

        @Override
        protected synchronized void append(ILoggingEvent event)
        {
            if (event.getLevel().isGreaterOrEqual(Level.ERROR))
                messages.add(event.getFormattedMessage());
        }

        private synchronized List<String> messages()
        {
            return new ArrayList<>(messages);
        }

        @Override
        public void stop()
        {
            logger.detachAppender(this);
            super.stop();
        }
    }
}
