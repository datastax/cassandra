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
package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class ClientWarnTest
{
    private static final int THREADS = 8;
    private static final int KEYS = 1000;

    @After
    public void resetWarnings()
    {
        ClientWarn.instance.resetWarnings();
    }

    @Test
    public void testNoWarnings()
    {
        ClientWarn.instance.captureWarnings();
        assertNull(ClientWarn.instance.getWarnings());
    }

    @Test
    public void testKeyedWarningsFromConcurrentThreads() throws Exception
    {
        // the threads working on one request share its State, and each warns once for every key
        ExecutorService executor = Executors.newFixedThreadPool(THREADS);
        try
        {
            for (int round = 0; round < 50; round++)
            {
                ClientWarn.instance.captureWarnings();
                ClientWarn.State state = ClientWarn.instance.get();
                CyclicBarrier start = new CyclicBarrier(THREADS);
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < THREADS; t++)
                {
                    futures.add(executor.submit(() -> {
                        ClientWarn.instance.set(state);
                        start.await();
                        for (int key = 0; key < KEYS; key++)
                            ClientWarn.instance.warn("warning " + key, key);
                        return null;
                    }));
                }
                for (Future<?> future : futures)
                    future.get(1, TimeUnit.MINUTES);

                List<String> warnings = ClientWarn.instance.getWarnings();
                assertEquals(KEYS, warnings.size());
                assertEquals(KEYS, new HashSet<>(warnings).size());
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
