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

package org.apache.cassandra.concurrent;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_TASK_EXECUTION_CALLBACK_CLASS;
import static org.assertj.core.api.Assertions.assertThat;

public class StageTest
{
    private static final Stage STAGE = Stage.READ;

    private ExecutorPlus originalExecutor;
    private SharedExecutorPool sharedPool;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
        assertThat(CUSTOM_TASK_EXECUTION_CALLBACK_CLASS.isPresent()).isFalse();
    }

    @Before
    public void setUp()
    {
        originalExecutor = STAGE.executor();
        sharedPool = new SharedExecutorPool("StageTestPool");
    }

    @After
    public void tearDown() throws Exception
    {
        STAGE.unsafeSetExecutor(originalExecutor);
        sharedPool.shutdownAndWait(1, TimeUnit.MINUTES);
    }

    @Test
    public void maybeExecuteImmediatelyDelegatesToExecutor()
    {
        AtomicReference<Runnable> immediate = new AtomicReference<>();
        AtomicBoolean executeCalled = new AtomicBoolean();
        STAGE.unsafeSetExecutor(new WrappedExecutorPlus(originalExecutor)
        {
            @Override
            public void maybeExecuteImmediately(Runnable task)
            {
                immediate.set(task);
            }

            @Override
            public void execute(Runnable task)
            {
                executeCalled.set(true);
            }
        });

        Runnable task = () -> {};
        STAGE.maybeExecuteImmediately(task);

        assertThat(immediate.get()).isSameAs(task);
        assertThat(executeCalled.get()).isFalse();
    }

    @Test
    public void maybeExecuteImmediatelyRunsOnCallingThreadWhenIdle()
    {
        STAGE.unsafeSetExecutor(sharedPool.newExecutor(1, "TEST", "TEST"));

        Thread caller = Thread.currentThread();
        AtomicReference<Thread> ranOn = new AtomicReference<>();
        STAGE.maybeExecuteImmediately(() -> ranOn.set(Thread.currentThread()));

        assertThat(ranOn.get()).isSameAs(caller);
    }
}
