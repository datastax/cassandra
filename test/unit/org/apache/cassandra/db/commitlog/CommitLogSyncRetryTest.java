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

package org.apache.cassandra.db.commitlog;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that a commit log segment sync retried after a failed write or flush syncs and closes the segment correctly,
 * and when a segment syncs its directory.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "Acquire Semaphore before sync",
                           targetClass = "AbstractCommitLogService$SyncRunnable",
                           targetMethod = "run",
                           targetLocation = "AT INVOKE org.apache.cassandra.db.commitlog.CommitLog.sync(boolean) ALL",
                           action = "org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.allowSync.acquire()"),
                   @BMRule(name = "Release Semaphore after sync",
                           targetClass = "AbstractCommitLogService$SyncRunnable",
                           targetMethod = "run",
                           targetLocation = "AFTER INVOKE org.apache.cassandra.db.commitlog.CommitLog.sync(boolean) ALL",
                           action = "org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.allowSync.release()") })
public class CommitLogSyncRetryTest
{
    private static final String KEYSPACE = "CommitLogSyncRetryTest";
    private static final String TABLE = "Standard1";

    // Blocks the commit log service from syncing, so that only the test syncs
    private static final Semaphore allowSync = new Semaphore(1);
    static final AtomicBoolean failWrite = new AtomicBoolean();
    static final AtomicBoolean failFlush = new AtomicBoolean();
    static final AtomicInteger segmentDirectorySyncs = new AtomicInteger();
    static final AtomicInteger directorySyncsAtFirstFlush = new AtomicInteger(-1);

    private static TableMetadata metadata;
    private static Mutation mutation;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setCommitLogSync(Config.CommitLogSync.periodic);
        DatabaseDescriptor.setCommitLogSyncPeriod(10000 * 1000);
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE, 0, AsciiType.instance, BytesType.instance));
        metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE).metadata();
        mutation = new RowUpdateBuilder(metadata, 0, "k")
                   .clustering("c")
                   .add("val", ByteBufferUtil.bytes("v"))
                   .build();
    }

    @Test
    @BMRule(name = "fail a segment write",
            targetClass = "^CommitLogSegment",
            targetMethod = "write(int, int)",
            condition = "org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.failWrite.getAndSet(false)",
            action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"No space left on device\"))")
    public void testReplayAfterFailedWrite() throws Exception
    {
        allowSync.acquire();
        try
        {
            CommitLog.instance.add(mutation);
            failWrite.set(true);
            assertThatThrownBy(() -> CommitLog.instance.sync(true)).isInstanceOf(FSWriteError.class);

            CommitLog.instance.add(mutation);
            CommitLog.instance.sync(true);
        }
        finally
        {
            allowSync.release();
        }

        CommitLogReader reader = new CommitLogReader();
        CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(metadata);
        for (File f : CommitLogReaderTest.getCommitLogs())
            reader.readCommitLogSegment(handler, f, CommitLogReader.ALL_MUTATIONS, false);
        assertThat(handler.seenMutationCount()).isEqualTo(2);
    }

    @Test
    @BMRule(name = "fail a segment flush",
            targetClass = "CommitLogSegment",
            targetMethod = "sync(boolean)",
            targetLocation = "AT INVOKE flush",
            condition = "org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.failFlush.getAndSet(false)",
            action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"No space left on device\"))")
    public void testCloseAfterFailedFinalFlush() throws Exception
    {
        allowSync.acquire();
        try
        {
            // A segment the commit log doesn't use, filled to 4 bytes before its end, which leaves no room for a sync marker
            AbstractCommitLogSegmentManager manager = CommitLog.instance.getSegmentManager();
            CommitLogSegment segment = manager.createSegment();
            int position = segment.getCurrentCommitLogPosition().position;
            segment.allocate(mutation, segment.buffer.capacity() - position - 4).markWritten();

            failFlush.set(true);
            assertThatThrownBy(() -> segment.sync(true)).isInstanceOf(FSWriteError.class);

            segment.sync(true);
            assertThat(segment.buffer).isNull();
            manager.discard(segment, true);
        }
        finally
        {
            allowSync.release();
        }
    }

    @Test
    @BMRules(rules = { @BMRule(name = "count directory syncs of segments",
                               targetClass = "SyncUtil",
                               targetMethod = "trySyncDir",
                               condition = "callerMatches(\".*CommitLogSegment[.].*\", true, true)",
                               action = "org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.segmentDirectorySyncs.incrementAndGet()"),
                       @BMRule(name = "record directory syncs at the first flush",
                               targetClass = "CommitLogSegment",
                               targetMethod = "sync(boolean)",
                               targetLocation = "AT INVOKE flush",
                               action = "org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.directorySyncsAtFirstFlush.compareAndSet(-1, org.apache.cassandra.db.commitlog.CommitLogSyncRetryTest.segmentDirectorySyncs.get())") })
    public void testDirectorySyncedOnFirstFlush() throws Exception
    {
        allowSync.acquire();
        try
        {
            AbstractCommitLogSegmentManager manager = CommitLog.instance.getSegmentManager();
            CommitLogSegment segment = manager.createSegment();
            segment.allocate(mutation, 100).markWritten();
            segment.sync(false);
            assertThat(segmentDirectorySyncs.get()).isZero();

            segment.sync(true);
            assertThat(segmentDirectorySyncs.get()).isOne();
            assertThat(directorySyncsAtFirstFlush.get()).as("directory synced before the data").isOne();

            segment.allocate(mutation, 100).markWritten();
            segment.sync(true);
            assertThat(segmentDirectorySyncs.get()).isOne();
            manager.discard(segment, true);
        }
        finally
        {
            allowSync.release();
        }
    }
}
