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
import java.util.Set;
import java.util.UUID;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.utils.UUIDSerializer;

/**
 * Tells a participant that the repair job covered the deletions of its table and ranges made before
 * {@code repairedBeforeSec}, as validated by the participants with these host ids, for it to record in the table's
 * repair purge history.
 */
public class PurgeCoverageRecord extends RepairMessage
{
    public final long repairedBeforeSec;
    public final Set<UUID> participants;

    public PurgeCoverageRecord(RepairJobDesc desc, long repairedBeforeSec, Set<UUID> participants)
    {
        super(desc);
        this.repairedBeforeSec = repairedBeforeSec;
        this.participants = ImmutableSet.copyOf(participants);
    }

    @Override
    public String toString()
    {
        return "PurgeCoverageRecord{desc=" + desc + ", repairedBeforeSec=" + repairedBeforeSec + ", participants=" + participants + '}';
    }

    @Override
    public boolean equals(Object o)
    {
        if (!(o instanceof PurgeCoverageRecord))
            return false;
        PurgeCoverageRecord other = (PurgeCoverageRecord) o;
        return desc.equals(other.desc) && repairedBeforeSec == other.repairedBeforeSec && participants.equals(other.participants);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(desc, repairedBeforeSec, participants);
    }

    public static final IVersionedSerializer<PurgeCoverageRecord> serializer = new IVersionedSerializer<PurgeCoverageRecord>()
    {
        public void serialize(PurgeCoverageRecord message, DataOutputPlus out, int version) throws IOException
        {
            RepairJobDesc.serializer.serialize(message.desc, out, version);
            out.writeLong(message.repairedBeforeSec);
            out.writeInt(message.participants.size());
            for (UUID participant : message.participants)
                UUIDSerializer.serializer.serialize(participant, out, version);
        }

        public PurgeCoverageRecord deserialize(DataInputPlus in, int version) throws IOException
        {
            RepairJobDesc desc = RepairJobDesc.serializer.deserialize(in, version);
            long repairedBeforeSec = in.readLong();
            int numParticipants = in.readInt();
            // no size hint from a count read off the wire
            ImmutableSet.Builder<UUID> participants = ImmutableSet.builder();
            for (int i = 0; i < numParticipants; i++)
                participants.add(UUIDSerializer.serializer.deserialize(in, version));
            return new PurgeCoverageRecord(desc, repairedBeforeSec, participants.build());
        }

        public long serializedSize(PurgeCoverageRecord message, int version)
        {
            long size = RepairJobDesc.serializer.serializedSize(message.desc, version);
            size += TypeSizes.sizeof(message.repairedBeforeSec);
            size += TypeSizes.sizeof(message.participants.size());
            for (UUID participant : message.participants)
                size += UUIDSerializer.serializer.serializedSize(participant, version);
            return size;
        }
    };
}
