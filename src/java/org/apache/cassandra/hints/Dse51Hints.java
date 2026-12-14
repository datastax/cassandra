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

package org.apache.cassandra.hints;

import java.util.Collection;
import java.util.Iterator;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * In the DSE modes ({@code DSE_5_1}, {@code DSE_6_8}, {@code DSE_6_9}) hints are written at messaging version 11, for
 * DSE after a rollback ({@link HintsDescriptor#currentWriteMessagingVersion()}). A hint that cannot be written there (a
 * deletion or expiration time past 2038, refused by the pre-4.0 codec) or is larger there than the hints buffer takes
 * is refused before it is buffered, for all its targets, counted and logged; its tables need a repair. Despite its
 * name, the class serves the DSE 6 modes as well as {@code DSE_5_1}.
 */
public final class Dse51Hints
{
    private static final Logger logger = LoggerFactory.getLogger(Dse51Hints.class);

    public static final String REFUSED_HINT = "hint DSE 5.1 cannot read";
    public static final String REFUSED_HINT_DSE6 = "hint DSE 6 cannot read";
    public static final String REFUSED_LARGE_HINT = "hint larger than the hints buffer takes";

    private Dse51Hints()
    {
    }

    /** Why a hint is refused: the counter and the reason logged. */
    static final class Refusal
    {
        final String counted;
        final String reason;

        private Refusal(String counted, String reason)
        {
            this.counted = counted;
            this.reason = reason;
        }
    }

    /** In a DSE mode, refuses, counts and logs a hint {@link #refusal} names; false in the other modes. */
    static boolean refuse(Collection<UUID> hostIds, Hint hint, int maxHintSize)
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.current();
        if (!mode.isDse())
            return false;
        Refusal refusal = refusal(hint, maxHintSize);
        if (refusal == null)
            return false;
        DseCompatRefusals.refused(refusal.counted);
        Set<String> tables = new TreeSet<>();
        for (PartitionUpdate update : hint.mutation().getPartitionUpdates())
            tables.add(update.metadata().toString());
        // keyed by the counter, so that one reason does not silence the other
        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, refusal.counted, 1, TimeUnit.MINUTES,
                         "{} compatibility mode: a hint for {} of {} was not stored: {}; repair the tables",
                         mode.isDse51() ? "DSE 5.1" : "DSE 6", hostIds, tables, refusal.reason);
        return true;
    }

    /**
     * In a DSE mode, why {@link #refuse} would refuse a hint of {@code mutation}, without counting or logging it; null
     * when it would not, and in the other modes.
     */
    @Nullable
    static String refusal(Mutation mutation, int maxHintSize)
    {
        if (!StorageCompatibilityMode.current().isDse())
            return null;
        Refusal refusal = refusal(Hint.create(mutation, currentTimeMillis()), maxHintSize);
        return refusal == null ? null : refusal.reason;
    }

    /** Why the hint cannot be buffered at the messaging version of the mode, null when it can. */
    @Nullable
    static Refusal refusal(Hint hint, int maxHintSize)
    {
        int version = HintsDescriptor.currentWriteMessagingVersion();
        try
        {
            // before the size: the codec refuses such a time as it writes it, the size pass does not
            checkDeletionTimes(hint.mutation(), version);
        }
        catch (IllegalStateException e)
        {
            return new Refusal(StorageCompatibilityMode.current().isDse51() ? REFUSED_HINT : REFUSED_HINT_DSE6,
                               e.getMessage());
        }
        long size = Hint.serializer.serializedSize(hint, version);
        if (size > maxHintSize)
            return new Refusal(REFUSED_LARGE_HINT, "its size at messaging version " + version + ", " + size +
                                                   " bytes, is above " + maxHintSize);
        return null;
    }

    /**
     * Refuses every local deletion or expiration time of {@code mutation} the pre-4.0 codec refuses
     * ({@link UnfilteredSerializer#checkPre40DeletionTime}), without serializing it: those of the partition, its range
     * tombstones, and its rows' liveness, deletion, complex deletions and cells.
     * @throws IllegalStateException for the first such time
     */
    @VisibleForTesting
    static void checkDeletionTimes(Mutation mutation, int version)
    {
        for (PartitionUpdate update : mutation.getPartitionUpdates())
        {
            check(update.partitionLevelDeletion(), version);
            Iterator<RangeTombstone> tombstones = update.deletionInfo().rangeIterator(false);
            while (tombstones.hasNext())
                check(tombstones.next().deletionTime(), version);
            check(update.staticRow(), version);
            for (Row row : update.rows())
                check(row, version);
        }
    }

    private static void check(Row row, int version)
    {
        if (row.primaryKeyLivenessInfo().isExpiring())
            UnfilteredSerializer.checkPre40DeletionTime(row.primaryKeyLivenessInfo().localExpirationTime(), version);
        check(row.deletion().time(), version);
        for (ColumnData data : row)
        {
            if (data.column().isSimple())
            {
                check((Cell<?>) data, version);
                continue;
            }
            ComplexColumnData complex = (ComplexColumnData) data;
            check(complex.complexDeletion(), version);
            for (Cell<?> cell : complex)
                check(cell, version);
        }
    }

    private static void check(Cell<?> cell, int version)
    {
        if (cell.isExpiring() || cell.isTombstone())
            UnfilteredSerializer.checkPre40DeletionTime(cell.localDeletionTime(), version);
    }

    private static void check(DeletionTime deletion, int version)
    {
        if (!deletion.isLive())
            UnfilteredSerializer.checkPre40DeletionTime(deletion.localDeletionTime(), version);
    }
}
