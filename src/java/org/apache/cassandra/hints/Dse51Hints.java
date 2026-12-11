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

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.io.util.WrappedDataOutputStreamPlus;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * In {@code storage_compatibility_mode: DSE_5_1} hints are written at messaging version 11, for DSE 5.1 after a
 * rollback ({@link HintsDescriptor#currentWriteMessagingVersion()}). A hint that cannot be written there (a deletion or
 * expiration time past 2038, refused by the pre-4.0 codec) or is larger there than the hints buffer takes is refused
 * before it is buffered, for all its targets, counted and logged; its tables need a repair.
 */
public final class Dse51Hints
{
    private static final Logger logger = LoggerFactory.getLogger(Dse51Hints.class);

    public static final String REFUSED_HINT = "hint DSE 5.1 cannot read";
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

    /** In {@code DSE_5_1}, refuses, counts and logs a hint {@link #refusal} names; false in the other modes. */
    static boolean refuse(Collection<UUID> hostIds, Hint hint, int maxHintSize)
    {
        if (StorageCompatibilityMode.current() != StorageCompatibilityMode.DSE_5_1)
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
                         "DSE 5.1 compatibility mode: a hint for {} of {} was not stored: {}; repair the tables",
                         hostIds, tables, refusal.reason);
        return true;
    }

    /**
     * In {@code DSE_5_1}, why {@link #refuse} would refuse a hint of {@code mutation}, without counting or logging it;
     * null when it would not, and in the other modes.
     */
    @Nullable
    static String refusal(Mutation mutation, int maxHintSize)
    {
        if (StorageCompatibilityMode.current() != StorageCompatibilityMode.DSE_5_1)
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
            long size = Hint.serializer.serializedSize(hint, version);
            if (size > maxHintSize)
                return new Refusal(REFUSED_LARGE_HINT, "its size at messaging version " + version + ", " + size +
                                                       " bytes, is above " + maxHintSize);
            // written to nowhere: the codec checks every deletion time as it writes
            Hint.serializer.serialize(hint, new WrappedDataOutputStreamPlus(OutputStream.nullOutputStream()), version);
            return null;
        }
        catch (IllegalStateException e)
        {
            return new Refusal(REFUSED_HINT, e.getMessage());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
