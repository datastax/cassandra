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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.PendingRangeMaps;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The repair purge history of one table, persisted in {@code system.repair_purge_history}, and its effective view for
 * the current ring. Modelled on {@link org.apache.cassandra.service.paxos.TablePaxosRepairHistory}.
 */
public final class TableRepairPurgeHistory
{
    private final TableId tableId;
    private final Keyspace keyspace;
    private volatile RepairPurgeHistory history;
    private volatile CachedBound cached;

    private TableRepairPurgeHistory(TableId tableId, Keyspace keyspace, RepairPurgeHistory history)
    {
        this.tableId = tableId;
        this.keyspace = keyspace;
        this.history = history;
    }

    /**
     * Only for the holder each {@link ColumnFamilyStore} keeps: a second holder of a table's history would save its
     * records over the first's.
     */
    public static TableRepairPurgeHistory load(ColumnFamilyStore cfs)
    {
        TableId tableId = cfs.metadata.id;
        return new TableRepairPurgeHistory(tableId, cfs.keyspace, SystemKeyspace.loadRepairPurgeHistory(tableId));
    }

    /**
     * The history as recorded, ignoring participants; never a bound for purging, see {@link RepairPurgeHistory}.
     */
    public RepairPurgeHistory raw()
    {
        return history;
    }

    /**
     * The history reduced to the entries still valid for the current ring, as {@code RepairPurgeHistory.effectiveFor}
     * tells, or {@link RepairPurgeBound#NOTHING_COVERED} while this node is not in the ring with its host id.
     * It is computed again only when the history, the keyspace's replication strategy, the ring version or the keyspace's
     * pending ranges have changed since it was last computed.
     */
    public RepairPurgeBound effective()
    {
        RepairPurgeHistory history = this.history;
        AbstractReplicationStrategy strategy = keyspace.getReplicationStrategy();
        TokenMetadata tokenMetadata = strategy.getTokenMetadata();
        // The ring version is not bumped when a bootstrap or a replacement starts, only the pending ranges change. Each
        // calculation of the pending ranges publishes a new PendingRangeMaps and never modifies a published one.
        PendingRangeMaps pendingRanges = tokenMetadata.getPendingRanges(keyspace.getName());
        long ringVersion = tokenMetadata.getRingVersion();

        CachedBound cached = this.cached;
        if (cached != null && cached.isFor(history, strategy, ringVersion, pendingRanges))
            return cached.bound;

        // One copy of the ring, so that the pieces and their replicas agree. It is taken after reading the pending ranges:
        // a node leaves the pending ranges only after it has joined the ring, so none of its tokens is missed.
        TokenMetadata ring = tokenMetadata.cloneOnlyTokenMap();
        // Until this node is in the ring it replicates no token, and span minimums would leave every piece out.
        InetAddressAndPort localAddress = FBUtilities.getBroadcastAddressAndPort();
        UUID localHostId = ring.getHostId(localAddress);
        RepairPurgeBound bound = ring.isMember(localAddress) && localHostId != null
                                 ? history.effectiveFor(ringAndPendingBounds(ring, pendingRanges),
                                                        token -> replicasHere(token, strategy, ring, pendingRanges,
                                                                              localAddress, localHostId),
                                                        localHostId)
                                 : RepairPurgeBound.NOTHING_COVERED;
        // concurrent callers may each compute and store a bound; each is valid for what it was computed from
        this.cached = new CachedBound(history, strategy, ring.getRingVersion(), pendingRanges, bound);
        return bound;
    }

    public synchronized void record(Collection<Range<Token>> ranges, long repairedBefore, Set<UUID> participants)
    {
        RepairPurgeHistory update = RepairPurgeHistory.add(history, ranges, repairedBefore, participants);
        SystemKeyspace.saveRepairPurgeHistory(tableId, history, update);
        history = update;
    }

    /**
     * The ring tokens and both bounds of every pending range, sorted. Splitting at all of them leaves every piece either
     * wholly inside or wholly outside each pending range, so a piece can be tested at its upper bound.
     */
    private static List<Token> ringAndPendingBounds(TokenMetadata ring, PendingRangeMaps pendingRanges)
    {
        SortedSet<Token> bounds = new TreeSet<>(ring.sortedTokens());
        if (pendingRanges != null)
        {
            for (Map.Entry<Range<Token>, EndpointsForRange.Builder> pending : pendingRanges)
            {
                bounds.add(pending.getKey().left);
                bounds.add(pending.getKey().right);
            }
        }
        return new ArrayList<>(bounds);
    }

    /**
     * The host ids of the natural replicas of the token, or null if the token has pending replicas or the host id of a
     * replica is unknown. The recorder keeps this stricter rule than {@link #replicasHere}: a record is applied on every
     * participant, so a range in the middle of a topology change must not be recorded, whichever nodes the change
     * involves.
     */
    static Set<UUID> replicasOf(Token token, AbstractReplicationStrategy strategy, TokenMetadata ring,
                                PendingRangeMaps pendingRanges)
    {
        if (pendingRanges != null && !pendingRanges.pendingEndpointsFor(token).isEmpty())
            return null;

        return naturalReplicasOf(token, strategy, ring);
    }

    /**
     * As {@link #replicasOf}, except that a token in the middle of a topology change that does not involve this node,
     * as a replica or as a pending replica, gives its natural replicas: for this node it is a token it does not
     * replicate, as any other.
     */
    private static Set<UUID> replicasHere(Token token, AbstractReplicationStrategy strategy, TokenMetadata ring,
                                          PendingRangeMaps pendingRanges, InetAddressAndPort localAddress, UUID localHostId)
    {
        Set<UUID> natural = naturalReplicasOf(token, strategy, ring);
        if (natural == null || pendingRanges == null)
            return natural;

        EndpointsForToken pending = pendingRanges.pendingEndpointsFor(token);
        boolean changingHere = !pending.isEmpty() && (natural.contains(localHostId) || pending.contains(localAddress));
        return changingHere ? null : natural;
    }

    private static Set<UUID> naturalReplicasOf(Token token, AbstractReplicationStrategy strategy, TokenMetadata ring)
    {
        Set<UUID> hostIds = new HashSet<>();
        for (Replica replica : strategy.calculateNaturalReplicas(token, ring))
        {
            UUID hostId = ring.getHostId(replica.endpoint());
            if (hostId == null)
                return null;
            hostIds.add(hostId);
        }
        return hostIds;
    }

    private static final class CachedBound
    {
        private final RepairPurgeHistory history;
        private final AbstractReplicationStrategy strategy;
        private final long ringVersion;
        private final PendingRangeMaps pendingRanges;
        private final RepairPurgeBound bound;

        private CachedBound(RepairPurgeHistory history, AbstractReplicationStrategy strategy, long ringVersion,
                            PendingRangeMaps pendingRanges, RepairPurgeBound bound)
        {
            this.history = history;
            this.strategy = strategy;
            this.ringVersion = ringVersion;
            this.pendingRanges = pendingRanges;
            this.bound = bound;
        }

        private boolean isFor(RepairPurgeHistory history, AbstractReplicationStrategy strategy, long ringVersion,
                              PendingRangeMaps pendingRanges)
        {
            return this.history == history
                   && this.strategy == strategy
                   && this.ringVersion == ringVersion
                   && this.pendingRanges == pendingRanges;
        }
    }
}
