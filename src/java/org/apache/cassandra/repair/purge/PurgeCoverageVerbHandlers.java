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

package org.apache.cassandra.repair.purge;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.messages.PurgeCoverageRecord;
import org.apache.cassandra.repair.messages.PurgeCoverageRequest;
import org.apache.cassandra.repair.messages.PurgeCoverageResponse;
import org.apache.cassandra.repair.messages.RepairMessage;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ActiveRepairService;

/**
 * A participant's side of recording a covering repair: it answers the coordinator's {@link PurgeCoverageRequest} from
 * what its validation of the job showed, and merges a {@link PurgeCoverageRecord} into the table's repair purge
 * history. Either is answered whatever the outcome; a record not applied only leaves this node purging later than its
 * peers.
 */
public final class PurgeCoverageVerbHandlers
{
    private static final Logger logger = LoggerFactory.getLogger(PurgeCoverageVerbHandlers.class);

    public static final IVerbHandler<PurgeCoverageRequest> ask = createAskHandler(SharedContext.Global.instance);
    public static final IVerbHandler<PurgeCoverageRecord> record = createRecordHandler(SharedContext.Global.instance);

    private PurgeCoverageVerbHandlers()
    {
    }

    public static IVerbHandler<PurgeCoverageRequest> createAskHandler(SharedContext ctx)
    {
        return message -> {
            RepairJobDesc desc = message.payload.desc;
            // A node with the flag off, or without the table now, vouches for no job. The store is deliberately not
            // checked against the session's here, as record checks it again before applying anything. The job is looked
            // up exactly as received: its hash depends on the order of the ranges.
            boolean answers = DatabaseDescriptor.getRepairCoveredTombstonePurgeEnabled() && currentStore(desc) != null;
            Long dataFixedAtSec = answers ? ctx.repair().getPurgeCoverage(desc) : null;
            PurgeCoverageResponse response = dataFixedAtSec == null
                                             ? PurgeCoverageResponse.NOT_APPLIED
                                             : new PurgeCoverageResponse(true, dataFixedAtSec);
            ctx.messaging().send(message.responseWith(response), message.from());
        };
    }

    public static IVerbHandler<PurgeCoverageRecord> createRecordHandler(SharedContext ctx)
    {
        return message -> {
            PurgeCoverageRecord record = message.payload;
            ColumnFamilyStore cfs = storeToRecordIn(ctx, record);
            if (cfs != null)
                cfs.recordRepairPurgeCoverage(record.desc.ranges, record.repairedBeforeSec, record.participants);
            else
                logger.debug("Not recording the purge coverage of {} before {}: the flag or the table's option is off, the " +
                             "table is not the one the repair session holds, the session is gone, or this node's " +
                             "validation of the job does not cover that time", record.desc, record.repairedBeforeSec);
            RepairMessage.sendAck(ctx, message);
        };
    }

    /**
     * @return the store of the record's table if the record is to be applied, or null. It is applied only with the flag
     * on, as a node with the flag off neither confirms nor records a job, whatever it confirmed before the flag was
     * switched off. Only to a table with only_purge_repair_covered_tombstones on that is still the one the job's parent
     * session, still registered, was prepared with: a record arriving late may be for a table dropped, or dropped and
     * created again under the same id, since the repair started. And only up to the time this node's own validation of
     * the job tells: the coordinator records at most the earliest time its participants told, so a later time, or a job
     * this node did not validate with the rule applied, is a mistake that would cover deletions this node's validation
     * did not see.
     */
    @Nullable
    private static ColumnFamilyStore storeToRecordIn(SharedContext ctx, PurgeCoverageRecord record)
    {
        if (!DatabaseDescriptor.getRepairCoveredTombstonePurgeEnabled())
            return null;

        RepairJobDesc desc = record.desc;
        ColumnFamilyStore cfs = currentStore(desc);
        if (cfs == null || !cfs.onlyPurgeRepairCoveredTombstones())
            return null;

        ActiveRepairService.ParentRepairSession session = ctx.repair().registeredParentSession(desc);
        if (session == null)
            return null;

        Long dataFixedAtSec = session.getPurgeCoverage(desc);
        if (dataFixedAtSec == null || record.repairedBeforeSec > dataFixedAtSec)
            return null;

        // the session keeps the store each of its tables had when it was prepared; a dropped table's is invalidated
        return session.getColumnFamilyStores().contains(cfs) && cfs.isValid() ? cfs : null;
    }

    /**
     * @return the store of the job's table now, or null if there is none; unlike
     * {@link ColumnFamilyStore#getIfExists(String, String)}, does not throw if the keyspace has been dropped
     */
    @Nullable
    private static ColumnFamilyStore currentStore(RepairJobDesc desc)
    {
        TableMetadata table = Schema.instance.getTableMetadata(desc.keyspace, desc.columnFamily);
        return table == null ? null : Schema.instance.getColumnFamilyStoreInstance(table.id);
    }
}
