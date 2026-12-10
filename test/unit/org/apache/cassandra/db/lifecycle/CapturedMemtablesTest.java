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

package org.apache.cassandra.db.lifecycle;

import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Drives the tracker as a flush does: a switch leaves the old memtable live until it is marked flushing, and a flush
 * that succeeds replaces it with its sstables, while one that fails leaves it flushing.
 */
public class CapturedMemtablesTest
{
    private ColumnFamilyStore cfs;
    private Tracker tracker;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        CommitLog.instance.start();
    }

    @AfterClass
    public static void cleanup()
    {
        MockSchema.cleanup();
    }

    @Before
    public void newTable()
    {
        cfs = MockSchema.newCFS();
        tracker = cfs.getTracker();
    }

    private Memtable switchMemtable()
    {
        return tracker.switchMemtable(false, cfs.createMemtable(new AtomicReference<>(CommitLog.instance.getCurrentPosition())));
    }

    private void flushed(Memtable memtable)
    {
        tracker.replaceFlushed(memtable, Collections.emptyList(), Optional.empty());
    }

    /**
     * Writes a row to the current memtable.
     */
    private void write()
    {
        PartitionUpdate.SimpleBuilder update = PartitionUpdate.simpleBuilder(cfs.metadata(), "key");
        update.row("col").add("value", "value");
        try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
        {
            tracker.getView().getCurrentMemtable().put(update.build(), UpdateTransaction.NO_OP, opGroup);
        }
    }

    /**
     * A memtable that the flush does not switch out, as one may refuse to for the reason of the flush, still holds what
     * was accepted before.
     */
    @Test
    public void currentMemtableNotSwitchedOut()
    {
        write();
        CapturedMemtables captured = new CapturedMemtables(tracker);

        assertFalse(captured.allFlushed());
    }

    /**
     * A clean memtable holds nothing from before, even if it takes writes later, is switched out and is still flushing.
     */
    @Test
    public void cleanMemtableIsNotCaptured()
    {
        CapturedMemtables captured = new CapturedMemtables(tracker);
        assertTrue(captured.allFlushed());

        write();
        Memtable current = switchMemtable();
        tracker.markFlushing(current);

        assertTrue(captured.allFlushed());
    }

    @Test
    public void flushedMemtable()
    {
        write();
        CapturedMemtables captured = new CapturedMemtables(tracker);
        Memtable current = switchMemtable();
        assertFalse(captured.allFlushed());
        tracker.markFlushing(current);
        assertFalse(captured.allFlushed());

        flushed(current);

        assertTrue(captured.allFlushed());
    }

    @Test
    public void failedFlush()
    {
        write();
        CapturedMemtables captured = new CapturedMemtables(tracker);
        Memtable current = switchMemtable();
        tracker.markFlushing(current);

        // a failed flush does not replace its memtable
        assertFalse(captured.allFlushed());
    }

    @Test
    public void switchedMemtableNotYetFlushingIsCaptured()
    {
        write();
        Memtable switched = switchMemtable();
        CapturedMemtables captured = new CapturedMemtables(tracker);
        tracker.markFlushing(switched);
        assertFalse(captured.allFlushed());

        flushed(switched);

        assertTrue(captured.allFlushed());
    }

    @Test
    public void memtableAlreadyFlushingIsCaptured()
    {
        write();
        Memtable flushing = switchMemtable();
        tracker.markFlushing(flushing);
        CapturedMemtables captured = new CapturedMemtables(tracker);
        assertFalse(captured.allFlushed());

        flushed(flushing);

        assertTrue(captured.allFlushed());
    }

    @Test
    public void newerMemtableIsIgnored()
    {
        write();
        CapturedMemtables captured = new CapturedMemtables(tracker);
        Memtable current = switchMemtable();
        tracker.markFlushing(current);
        flushed(current);

        write();
        Memtable newer = switchMemtable();
        tracker.markFlushing(newer);

        assertTrue(captured.allFlushed());
    }
}
