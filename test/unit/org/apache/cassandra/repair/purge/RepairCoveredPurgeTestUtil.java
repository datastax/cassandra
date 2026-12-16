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

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.ImmutableList;
import org.junit.rules.ExternalResource;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionStrategyOptions;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * What the unit tests of only_purge_repair_covered_tombstones share.
 */
final class RepairCoveredPurgeTestUtil
{
    static final String OPTION = CompactionStrategyOptions.ONLY_PURGE_REPAIR_COVERED_TOMBSTONES;

    private static final AtomicInteger messageIds = new AtomicInteger();

    private RepairCoveredPurgeTestUtil()
    {
    }

    static Token t(long token)
    {
        return new LongToken(token);
    }

    static Range<Token> range(long left, long right)
    {
        return new Range<>(t(left), t(right));
    }

    static List<Range<Token>> ranges(long left, long right)
    {
        return ImmutableList.of(range(left, right));
    }

    static Range<Token> fullRing()
    {
        Token minimum = Murmur3Partitioner.instance.getMinimumToken();
        return new Range<>(minimum, minimum);
    }

    /**
     * @param moreOptions more compaction options, each after a comma
     * @return the compaction params of a table with the strategy, and the option on or off
     */
    static String compaction(String strategy, boolean onlyPurgeRepairCovered, String moreOptions)
    {
        return String.format("compaction = {'class': '%s', '%s': '%s'%s}", strategy, OPTION, onlyPurgeRepairCovered, moreOptions);
    }

    static String compaction(String strategy, boolean onlyPurgeRepairCovered)
    {
        return compaction(strategy, onlyPurgeRepairCovered, "");
    }

    static String compaction(boolean onlyPurgeRepairCovered)
    {
        return compaction("SizeTieredCompactionStrategy", onlyPurgeRepairCovered);
    }

    static String alterReplicationFactor(String keyspace, int replicationFactor)
    {
        return String.format("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}",
                             keyspace, replicationFactor);
    }

    static ColumnFamilyStore historyStore()
    {
        return Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.REPAIR_PURGE_HISTORY);
    }

    /**
     * @return a rule that turns repair_covered_tombstone_purge_enabled on for each test, and back to what it was after
     */
    static ExternalResource flagOn()
    {
        return new ExternalResource()
        {
            private boolean flagBefore;

            @Override
            protected void before()
            {
                flagBefore = DatabaseDescriptor.getRepairCoveredTombstonePurgeEnabled();
                DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(true);
            }

            @Override
            protected void after()
            {
                DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(flagBefore);
            }
        };
    }

    /**
     * Registers a full, global repair of the table on this node, as its prepare message would.
     */
    static TimeUUID registerFullRepair(ColumnFamilyStore cfs, Collection<Range<Token>> ranges)
    {
        TimeUUID parentId = nextTimeUUID();
        ActiveRepairService.instance().registerParentRepairSession(parentId, FBUtilities.getBroadcastAddressAndPort(),
                                                                   Collections.singletonList(cfs), ranges, false,
                                                                   ActiveRepairService.UNREPAIRED_SSTABLE, true, PreviewKind.NONE);
        return parentId;
    }

    /**
     * @return a message from this node, with an id of its own
     */
    static <T> Message<T> fromThisNode(Verb verb, T payload)
    {
        return Message.builder(verb, payload)
                      .from(FBUtilities.getBroadcastAddressAndPort())
                      .withId(messageIds.incrementAndGet())
                      .build();
    }
}
