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

import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.repair.RepairJobDesc;

/**
 * Asks a participant of a repair job that has succeeded whether its validation of the job applied the repair purge
 * rule, and when the data it validated was fixed; answered with a {@link PurgeCoverageResponse}.
 */
public class PurgeCoverageRequest extends RepairMessage
{
    public PurgeCoverageRequest(RepairJobDesc desc)
    {
        super(desc);
    }

    @Override
    public String toString()
    {
        return "PurgeCoverageRequest{desc=" + desc + '}';
    }

    @Override
    public boolean equals(Object o)
    {
        if (!(o instanceof PurgeCoverageRequest))
            return false;
        PurgeCoverageRequest other = (PurgeCoverageRequest) o;
        return desc.equals(other.desc);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(desc);
    }

    public static final IVersionedSerializer<PurgeCoverageRequest> serializer = new IVersionedSerializer<PurgeCoverageRequest>()
    {
        public void serialize(PurgeCoverageRequest message, DataOutputPlus out, int version) throws IOException
        {
            RepairJobDesc.serializer.serialize(message.desc, out, version);
        }

        public PurgeCoverageRequest deserialize(DataInputPlus in, int version) throws IOException
        {
            RepairJobDesc desc = RepairJobDesc.serializer.deserialize(in, version);
            return new PurgeCoverageRequest(desc);
        }

        public long serializedSize(PurgeCoverageRequest message, int version)
        {
            return RepairJobDesc.serializer.serializedSize(message.desc, version);
        }
    };
}
