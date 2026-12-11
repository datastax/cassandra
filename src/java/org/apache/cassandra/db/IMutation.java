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
package org.apache.cassandra.db;

import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.redaction.Redactable;
import org.apache.cassandra.utils.redaction.Redaction;

public interface IMutation extends Redactable
{
    long MAX_MUTATION_SIZE = DatabaseDescriptor.getMaxMutationSize();

    void apply();
    String getKeyspaceName();
    Collection<TableId> getTableIds();
    DecoratedKey key();
    long getTimeout(TimeUnit unit);

    @Override
    default String toString(Redaction redaction)
    {
        return toString(redaction, false);
    }

    /**
     * @param redaction whether the user data in the mutation should be redacted
     * @param shallow whether only the names of the modified tables should be included instead of their modifications
     * @return the string representation of this mutation
     */
    String toString(Redaction redaction, boolean shallow);

    Collection<PartitionUpdate> getPartitionUpdates();
    Supplier<Mutation> hintOnFailure();
    Keyspace getKeyspace();

    default void validateIndexedColumns(ClientState state)
    {
        for (PartitionUpdate pu : getPartitionUpdates())
            pu.validateIndexedColumns(state);
    }

    /**
     * Validates size of mutation does not exceed {@link DatabaseDescriptor#getMaxMutationSize()}.
     *
     * @param version the MessagingService version the mutation is being serialized for.
     *                see {@link org.apache.cassandra.net.MessagingService#current_version}
     * @param overhead overhadd to add for mutation size to validate. Pass zero if not required but not a negative value.
     * @throws MutationExceededMaxSizeException if {@link DatabaseDescriptor#getMaxMutationSize()} is exceeded
      */
    void validateSize(int version, int overhead);

    /**
     * Computes the total data size of the specified mutations.
     * @param mutations the mutations
     * @return the total data size of the specified mutations
     */
    static long dataSize(Collection<? extends IMutation> mutations)
    {
        long size = 0;
        for (IMutation mutation : mutations)
        {
            for (PartitionUpdate update : mutation.getPartitionUpdates())
                size += update.dataSize();
        }
        return size;
    }
}
