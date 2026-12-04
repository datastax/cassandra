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
package org.apache.cassandra.utils;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.SocketException;
import java.nio.file.FileSystemException;
import java.util.Arrays;
import java.util.function.Consumer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.UnrecoverableIllegalStateException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.assertj.core.api.Assertions;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.CassandraDaemon;
import org.apache.cassandra.service.DefaultFSErrorHandler;
import org.apache.cassandra.service.StorageService;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import static java.util.Arrays.asList;
import java.util.function.BiConsumer;

import static org.apache.cassandra.utils.JVMStabilityInspector.getGlobalErrorHandler;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class JVMStabilityInspectorTest
{
    @BeforeClass
    public static void initDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testKill() throws Exception
    {
        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

        Config.DiskFailurePolicy oldPolicy = DatabaseDescriptor.getDiskFailurePolicy();
        Config.CommitFailurePolicy oldCommitPolicy = DatabaseDescriptor.getCommitFailurePolicy();
        FileUtils.setFSErrorHandler(new DefaultFSErrorHandler());

        Consumer<Throwable> diskErrorHandler = Mockito.mock(Consumer.class);
        JVMStabilityInspector.setDiskErrorHandler(diskErrorHandler);
        try
        {
            CassandraDaemon daemon = new CassandraDaemon();
            daemon.completeSetup();
            for (boolean daemonSetupCompleted : Arrays.asList(false, true))
            {
                // disk policy acts differently depending on if setup is complete or not; which is defined by
                // the daemon thread not being null
                StorageService.instance.registerDaemon(daemonSetupCompleted ? daemon : null);

                try
                {
                    killerForTests.reset();
                    JVMStabilityInspector.inspectThrowable(new IOException());
                    assertFalse(killerForTests.wasKilled());

                    DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.die);
                    killerForTests.reset();
                    Mockito.reset(diskErrorHandler);
                    JVMStabilityInspector.inspectThrowable(new FSReadError(new IOException(), "blah"));
                    assertTrue(killerForTests.wasKilled());
                    Mockito.verify(diskErrorHandler).accept(ArgumentMatchers.any(FSReadError.class));

                    killerForTests.reset();
                    Mockito.reset(diskErrorHandler);
                    JVMStabilityInspector.inspectThrowable(new FSWriteError(new IOException(), "blah"));
                    assertTrue(killerForTests.wasKilled());
                    Mockito.verify(diskErrorHandler).accept(ArgumentMatchers.any(FSWriteError.class));

                    killerForTests.reset();
                    Mockito.reset(diskErrorHandler);
                    JVMStabilityInspector.inspectThrowable(new CorruptSSTableException(new IOException(), "blah"));
                    assertTrue(killerForTests.wasKilled());
                    Mockito.verify(diskErrorHandler).accept(ArgumentMatchers.any(CorruptSSTableException.class));

                    killerForTests.reset();
                    Mockito.reset(diskErrorHandler);
                    JVMStabilityInspector.inspectThrowable(new RuntimeException(new CorruptSSTableException(new IOException(), "blah")));
                    assertTrue(killerForTests.wasKilled());
                    Mockito.verify(diskErrorHandler).accept(ArgumentMatchers.any(CorruptSSTableException.class));

                    DatabaseDescriptor.setCommitFailurePolicy(Config.CommitFailurePolicy.die);
                    killerForTests.reset();
                    JVMStabilityInspector.inspectCommitLogThrowable("testKill", new Throwable());
                    assertTrue(killerForTests.wasKilled());

                    killerForTests.reset();
                    JVMStabilityInspector.inspectThrowable(new Exception(new IOException()));
                    assertFalse(killerForTests.wasKilled());
                }
                catch (Exception | Error e)
                {
                    throw new AssertionError("Failure when daemonSetupCompleted=" + daemonSetupCompleted, e);
                }
            }
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(originalKiller);
            DatabaseDescriptor.setDiskFailurePolicy(oldPolicy);
            DatabaseDescriptor.setCommitFailurePolicy(oldCommitPolicy);
            StorageService.instance.registerDaemon(null);
            FileUtils.setFSErrorHandler(null);
        }
    }

    /**
     * {@link JVMStabilityInspector#inspectThrowableIgnoringFSError} skips the disk errors of a failure, under
     * {@code disk_failure_policy: die}, and still inspects what they carry; {@code inspectThrowable} on the same
     * failures is unchanged.
     */
    @Test
    public void testInspectThrowableIgnoringFSError()
    {
        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);
        Config.DiskFailurePolicy oldPolicy = DatabaseDescriptor.getDiskFailurePolicy();
        Consumer<Throwable> originalDiskErrorHandler = JVMStabilityInspector.getDiskErrorHandler();
        Consumer<Throwable> diskErrorHandler = Mockito.mock(Consumer.class);
        JVMStabilityInspector.setDiskErrorHandler(diskErrorHandler);
        BiConsumer<Throwable, Boolean> previousGlobalHandler = getGlobalErrorHandler();
        BiConsumer<Throwable, Boolean> globalHandler = Mockito.mock(BiConsumer.class);
        try
        {
            DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.die);

            // a disk error alone, as a cause or suppressed: no kill, no handler call
            FSReadError diskError = new FSReadError(new IOException("disk"), "blah");
            RuntimeException suppressing = new RuntimeException("wrapper");
            suppressing.addSuppressed(new FSWriteError(new IOException("disk"), "blah"));
            for (Throwable t : asList(diskError, new RuntimeException(diskError), suppressing))
            {
                killerForTests.reset();
                Mockito.reset(diskErrorHandler);
                JVMStabilityInspector.inspectThrowableIgnoringFSError(t);
                assertFalse(t.toString(), killerForTests.wasKilled());
                Mockito.verify(diskErrorHandler, Mockito.never()).accept(ArgumentMatchers.any(FSError.class));

                // control: inspectThrowable applies the policy to the same failure
                killerForTests.reset();
                JVMStabilityInspector.inspectThrowable(t);
                assertTrue(t.toString(), killerForTests.wasKilled());
            }

            DatabaseDescriptor.setDiskFailurePolicy(Config.DiskFailurePolicy.best_effort);

            // what a disk error carries is inspected: an unrecoverable state as its cause or suppressed, an
            // exhaustion of file handles as its cause
            FSWriteError withSuppressed = new FSWriteError(new IOException("disk"), "blah");
            withSuppressed.addSuppressed(new UnrecoverableIllegalStateException("unrecoverable"));
            FileSystemException exhaustion = new FileSystemException("blah", null, "Too many open files");
            for (Throwable t : asList(new FSReadError(new UnrecoverableIllegalStateException("unrecoverable"), "blah"),
                                      withSuppressed,
                                      new FSReadError(exhaustion, "blah")))
            {
                killerForTests.reset();
                JVMStabilityInspector.inspectThrowableIgnoringFSError(t);
                assertTrue(t.toString(), killerForTests.wasKilled());
            }

            // an out of memory error inside a disk error is thrown
            OutOfMemoryError oom = new OutOfMemoryError("Java heap space");
            FSReadError carryingOom = new FSReadError(oom, "blah");
            Assertions.assertThatThrownBy(() -> JVMStabilityInspector.inspectThrowableIgnoringFSError(carryingOom))
                      .isSameAs(oom);

            // the global handler sees all but the disk error
            JVMStabilityInspector.setGlobalErrorHandler(globalHandler);
            IOException cause = new IOException("cause");
            Throwable top = new RuntimeException("top", new FSReadError(cause, "blah"));
            JVMStabilityInspector.inspectThrowableIgnoringFSError(top);
            Mockito.verify(globalHandler).accept(Mockito.eq(top), Mockito.eq(false));
            Mockito.verify(globalHandler).accept(Mockito.eq(cause), Mockito.eq(false));
            Mockito.verifyNoMoreInteractions(globalHandler);
        }
        finally
        {
            JVMStabilityInspector.setGlobalErrorHandler(previousGlobalHandler);
            JVMStabilityInspector.setDiskErrorHandler(originalDiskErrorHandler);
            JVMStabilityInspector.replaceKiller(originalKiller);
            DatabaseDescriptor.setDiskFailurePolicy(oldPolicy);
        }
    }

    @Test
    public void testOutOfMemoryHandling()
    {
        for (Throwable oom : asList(new OutOfMemoryError(), new Exception(new OutOfMemoryError())))
        {
            try
            {
                JVMStabilityInspector.inspectThrowable(oom);
                fail("The JVMStabilityInspector should delegate the handling of OutOfMemoryErrors to the JVM");
            }
            catch (OutOfMemoryError e)
            {
                assertTrue(true);
            }
        }
    }

    @Test
    public void testForceHeapSpaceOom()
    {
        try
        {
            JVMStabilityInspector.inspectThrowable(new OutOfMemoryError("Direct buffer memory"));
            fail("The JVMStabilityInspector should force trigger a heap space OutOfMemoryError and delegate the handling to the JVM");
        }
        catch (Throwable e)
        {
            assertSame(e.getClass(), OutOfMemoryError.class);
            assertEquals("Java heap space", e.getMessage());
        }
    }

    @Test
    public void testForceHeapSpaceOomExclude()
    {
        OutOfMemoryError error = new OutOfMemoryError("Java heap space");
        Assertions.assertThatThrownBy(() -> JVMStabilityInspector.inspectThrowable(error))
                  .isInstanceOf(OutOfMemoryError.class)
                  .isEqualTo(error);
    }

    @Test
    public void fileHandleTest()
    {
        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

        try
        {
            killerForTests.reset();
            JVMStabilityInspector.inspectThrowable(new SocketException("Should not fail"));
            assertFalse(killerForTests.wasKilled());

            killerForTests.reset();
            JVMStabilityInspector.inspectThrowable(new FileNotFoundException("Also should not fail"));
            assertFalse(killerForTests.wasKilled());

            killerForTests.reset();
            JVMStabilityInspector.inspectThrowable(new SocketException());
            assertFalse(killerForTests.wasKilled());

            killerForTests.reset();
            JVMStabilityInspector.inspectThrowable(new FileNotFoundException());
            assertFalse(killerForTests.wasKilled());

            killerForTests.reset();
            JVMStabilityInspector.inspectThrowable(new SocketException("Too many open files"));
            assertTrue(killerForTests.wasKilled());

            killerForTests.reset();
            JVMStabilityInspector.inspectCommitLogThrowable("fileHandleTest", new FileNotFoundException("Too many open files"));
            assertTrue(killerForTests.wasKilled());

        }
        finally
        {
            JVMStabilityInspector.replaceKiller(originalKiller);
        }
    }

    @Test
    public void testShutdownHookRemoved()
    {
        class TestShutdownHook {
            boolean shutdownHookRemoved = false;
            
            private void onHookRemoved()
            {
                shutdownHookRemoved = true;
            }

            private void shutdownHook()
            {
            }
        }
        
        TestShutdownHook testShutdownHook = new TestShutdownHook();
        JVMStabilityInspector.registerShutdownHook(new Thread(() -> testShutdownHook.shutdownHook()), () -> testShutdownHook.onHookRemoved());
        JVMStabilityInspector.removeShutdownHooks();
        assertTrue(testShutdownHook.shutdownHookRemoved);
    }

    @Test
    public void testSettingCustomGlobalHandler()
    {
        BiConsumer<Throwable,Boolean> globalHandler = Mockito.mock(BiConsumer.class);
        BiConsumer<Throwable,Boolean> previous = getGlobalErrorHandler();
        JVMStabilityInspector.setGlobalErrorHandler(globalHandler);

        Throwable causeThrowable = new Throwable("cause");
        Throwable topThrowable = new Throwable("hello", causeThrowable);
        Throwable suppressedThrowable = new Throwable("suppressed");
        topThrowable.addSuppressed(suppressedThrowable);

        JVMStabilityInspector.inspectThrowable(topThrowable);

        Mockito.verify(globalHandler).accept(Mockito.eq(topThrowable), Mockito.eq(false));
        Mockito.verify(globalHandler).accept(Mockito.eq(suppressedThrowable), Mockito.eq(false));
        Mockito.verify(globalHandler).accept(Mockito.eq(causeThrowable), Mockito.eq(false));
        
        JVMStabilityInspector.setGlobalErrorHandler(previous);
    }

    @Test
    public void testInspectingNull()
    {
        JVMStabilityInspector.inspectThrowable(null);
    }
}
