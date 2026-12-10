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

import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The memtables of a table that hold something it had accepted when this is created: the live ones, the current one
 * among them, and those flushing, but not the clean ones, which hold nothing from before. Newer memtables hold only
 * what is accepted after, and are not looked at.
 * <p>
 * Waiting for their flushes does not tell whether that data is in the table's sstables: the wait ends for a flush that
 * failed too, and if the node keeps running, the memtable of a failed flush stays in the flushing list; and a memtable
 * that does not switch out for the reason of the flush stays live. {@link #allFlushed} tells.
 */
public final class CapturedMemtables
{
    private static final Logger logger = LoggerFactory.getLogger(CapturedMemtables.class);

    private final Tracker tracker;
    private final List<Memtable> memtables;

    public CapturedMemtables(Tracker tracker)
    {
        this.tracker = tracker;
        View view = tracker.getView();
        ImmutableList.Builder<Memtable> memtables = ImmutableList.builder();
        for (Memtable memtable : Iterables.concat(view.liveMemtables, view.flushingMemtables))
        {
            if (!memtable.isClean())
                memtables.add(memtable);
        }
        this.memtables = memtables.build();
    }

    /**
     * Ask once their flushes have been waited for.
     *
     * @return true if none of the memtables is live or flushing any more, as each was switched out and flushed; false if
     * one of them is still live, as it was not switched out, or still flushing, as its flush failed
     */
    public boolean allFlushed()
    {
        View view = tracker.getView();
        for (Memtable memtable : memtables)
        {
            if (containsSame(view.liveMemtables, memtable) || containsSame(view.flushingMemtables, memtable))
                return false;
        }
        return true;
    }

    /**
     * Reads the clock, then flushes the table and waits for the memtables holding what it had accepted by then, as a
     * repair does to fix the data it validates.
     *
     * @param purpose what the time is for, as a warning names it
     * @return the time read, in seconds, such that everything the table had accepted before it is in its sstables once
     * this returns; or null if one of those memtables was not flushed, which is warned of
     */
    @Nullable
    public static Long readTimeThenFlush(ColumnFamilyStore cfs, Clock clock, ColumnFamilyStore.FlushReason reason, String purpose)
    {
        // read first, so that nothing the table had accepted by then is in a memtable newer than those captured
        long beforeFlushSec = clock.nowInSeconds();
        CapturedMemtables memtables = new CapturedMemtables(cfs.getTracker());
        cfs.forceBlockingFlush(reason);
        // Right after the wait, as a memtable is switched out and flushed later only with what was accepted after the
        // read. One that held some of what was accepted before and is still live or flushing now was not flushed.
        if (memtables.allFlushed())
            return beforeFlushSec;

        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, purpose + " without time " + cfs.metadata.id, 1, TimeUnit.MINUTES,
                         "The {} of {}.{} covers no deletions: a memtable holding data from before it was not flushed, " +
                         "as when a flush of the table fails, which leaves that data out of its sstables",
                         purpose, cfs.getKeyspaceName(), cfs.getTableName());
        return null;
    }

    /**
     * By identity: a newer memtable in the view holds only what was accepted after.
     */
    private static boolean containsSame(List<Memtable> memtables, Memtable memtable)
    {
        for (Memtable inView : memtables)
        {
            if (inView == memtable)
                return true;
        }
        return false;
    }
}
