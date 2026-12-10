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

package org.apache.cassandra.repair.messages;

import java.io.IOException;
import java.util.Objects;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * A participant's answer to a {@link PurgeCoverageRequest}: whether its validation of the job applied the repair purge
 * rule, and if it did, the time in seconds before which everything the participant had accepted was in the data it
 * validated. Matched to its request by the callback, so it carries no job.
 */
public class PurgeCoverageResponse extends RepairMessage
{
    // the time is meaningless when the rule was not applied; a small one stays harmless if it is used all the same
    public static final PurgeCoverageResponse NOT_APPLIED = new PurgeCoverageResponse(false, 0);

    public final boolean ruleApplied;
    public final long dataFixedAtSec;

    public PurgeCoverageResponse(boolean ruleApplied, long dataFixedAtSec)
    {
        super(null);
        this.ruleApplied = ruleApplied;
        this.dataFixedAtSec = dataFixedAtSec;
    }

    @Override
    public String toString()
    {
        return "PurgeCoverageResponse{ruleApplied=" + ruleApplied + ", dataFixedAtSec=" + dataFixedAtSec + '}';
    }

    @Override
    public boolean equals(Object o)
    {
        if (!(o instanceof PurgeCoverageResponse))
            return false;
        PurgeCoverageResponse other = (PurgeCoverageResponse) o;
        return ruleApplied == other.ruleApplied && dataFixedAtSec == other.dataFixedAtSec;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(ruleApplied, dataFixedAtSec);
    }

    public static final IVersionedSerializer<PurgeCoverageResponse> serializer = new IVersionedSerializer<PurgeCoverageResponse>()
    {
        public void serialize(PurgeCoverageResponse message, DataOutputPlus out, int version) throws IOException
        {
            out.writeBoolean(message.ruleApplied);
            out.writeLong(message.dataFixedAtSec);
        }

        public PurgeCoverageResponse deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean ruleApplied = in.readBoolean();
            long dataFixedAtSec = in.readLong();
            return new PurgeCoverageResponse(ruleApplied, dataFixedAtSec);
        }

        public long serializedSize(PurgeCoverageResponse message, int version)
        {
            return TypeSizes.sizeof(message.ruleApplied) + TypeSizes.sizeof(message.dataFixedAtSec);
        }
    };
}
