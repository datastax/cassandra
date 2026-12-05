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

package org.apache.cassandra.service;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The operational guards of the in-place upgrade from DataStax Enterprise 6.
 * <p>
 * While the upgrade is in progress, the cluster topology and the on-disk formats must not change: bootstrap (and
 * bootstrap resume), replace, a join of the ring by a node that has not completed a bootstrap, decommission,
 * removenode, move, rebuild, repair, upgradesstables, recompress_sstables, refresh, sstable
 * import, an incoming bulk load (sstableloader) and resetlocalschema are refused, and so is a change of
 * {@code paxos_variant} to anything but {@code v1} in {@code DSE_6} mode (to a v2 variant in {@code NONE} mode). The
 * schema is frozen too: DDL is refused in {@code DSE_6} mode unless
 * {@code -Dcassandra.storage_compatibility_mode.allow_ddl=true} (a schema change made on a DSE node never reaches
 * this software, and one made here would not be understood by DSE); a statement that would change nothing runs. The
 * refusals of operations requested through JMX or nodetool, of bulk loads, of schema changes and of repair messages
 * (under {@code repair}) are counted in {@link DseCompatRefusals} and shown by {@code nodetool compatstatus}; those of
 * the node's own start are not (the node exits). In {@code DSE_6} mode a status line with the DSE peers, the entries of
 * the record that are not addresses and the counters is logged every {@link #STATUS_LOG_INTERVAL_MINUTES} minutes.
 * <p>
 * The upgrade is in progress in {@code DSE_6} mode, or while any peer is recorded at a pre-4.0 messaging version: with
 * {@code NONE}, a node that gossips with upgraded nodes learns DSE's own {@code NET_VERSION} (256 or more) of the DSE
 * nodes still in the cluster, which counts the same way. A cluster that never ran DSE never holds such a
 * value, so there every guard is inert. A new node is also checked against the gossip states of its shadow round
 * ({@link #refuseJoinWithDsePeersInGossip}), before any version is recorded.
 * <p>
 * {@code assassinate} and {@code removenode force} stream nothing: they stay allowed, with a WARN.
 */
public final class DseUpgradeGuards
{
    private static final Logger logger = LoggerFactory.getLogger(DseUpgradeGuards.class);

    public static final long STATUS_LOG_INTERVAL_MINUTES = 10;

    /** The reason under which refused schema changes are counted. */
    public static final String SCHEMA_CHANGE = "schema change";

    /**
     * The operation name of a refused incoming bulk load (sstableloader), also the reason it is counted under: once
     * per stream session, so a load with several connections per host is counted several times.
     */
    public static final String BULK_LOAD = "bulk load";

    /** The error text of a refused schema change: refused, not only warned about. */
    public static final String SCHEMA_FROZEN = "schema changes are frozen during the DSE 6 upgrade; run them after " +
                                               "the switch to storage_compatibility_mode UPGRADING";

    /** The reason of the refusal of {@code CREATE MATERIALIZED VIEW} in a DSE storage compatibility mode. */
    public static final String MATERIALIZED_VIEWS_NOT_SUPPORTED = "materialized views are not supported while the " +
                                                                  "upgrade from DSE is in progress; create the view " +
                                                                  "after the switch to storage_compatibility_mode " +
                                                                  "UPGRADING";

    /** The error text of a repair message to or from a peer speaking the pre-4.0 dialect. */
    public static final String REPAIR_WITH_DSE_PEER = "repair is refused during the DSE 6 upgrade: repair messages cannot be exchanged " +
                                                      "with a peer speaking the pre-4.0 dialect (DSE 6); run repair " +
                                                      "after the switch to storage_compatibility_mode UPGRADING";

    private static final String DSE6_REMEDY = "finish the upgrade of every node and switch to " +
                                              "storage_compatibility_mode UPGRADING first";
    private static final String NONE_REMEDY = "finish upgrading (or remove) the DSE 6 nodes first";
    private static final AtomicBoolean STATUS_LOG_STARTED = new AtomicBoolean();

    private DseUpgradeGuards()
    {
    }

    /** True in the DSE 6 mode, or while a DSE peer is known ({@link DsePeers#knownDsePeers}). */
    public static boolean upgradeInProgress()
    {
        return DseCompat.enabled() || !DsePeers.knownDsePeers().isEmpty();
    }

    /**
     * Refuses an operation requested through JMX or nodetool while the upgrade is in progress.
     *
     * @param operation the operation as the operator names it ({@code decommission}, {@code repair}, ...); also the
     *                  reason the refusal is counted under
     * @throws UnsupportedOperationException while the upgrade is in progress
     */
    public static void refuseWhileUpgrading(String operation)
    {
        String refusal = refusalWhileUpgrading(operation);
        if (refusal != null)
            throw new UnsupportedOperationException(refusal);
    }

    /**
     * Counts the refusal of {@code operation} while the upgrade is in progress, for a caller that refuses it without an
     * exception ({@link #refuseWhileUpgrading} otherwise).
     *
     * @return the error text of the refusal, or null when the upgrade is not in progress
     */
    public static String refusalWhileUpgrading(String operation)
    {
        if (!upgradeInProgress())
            return null;
        DseCompatRefusals.refused(operation);
        return refusalMessage(operation);
    }

    /**
     * Refuses an operation of the node's own start (bootstrap, replace) while the upgrade is in progress. Not
     * counted: the node exits.
     *
     * @throws ConfigurationException while the upgrade is in progress; the daemon reports it and exits
     */
    public static void refuseAtStartupWhileUpgrading(String operation) throws ConfigurationException
    {
        if (!upgradeInProgress())
            return;
        throw new ConfigurationException(refusalMessage(operation), false);
    }

    /**
     * Logs a WARN for {@code assassinate} or {@code removenode force} while the upgrade is in progress: they stream
     * nothing, so they stay allowed.
     */
    public static void warnIfUpgrading(String operation, Object nodes)
    {
        if (upgradeInProgress())
            logger.warn("{} of {} during the DSE upgrade: nothing is streamed, so their ranges keep fewer replicas " +
                        "until a repair after the upgrade", operation, nodes);
    }

    /**
     * Refuses a new or replacement node whose shadow round of gossip shows DSE nodes, whatever this node's mode: it
     * cannot join a cluster that is being upgraded from DSE 6. A no-op for a cluster that never ran DSE. A DSE node
     * that left the ring does not count ({@link DsePeers#hasLeftTheRing}); one whose removal is still streaming does.
     * <p>
     * The rule is the one of {@link #upgradeInProgress}, on the gossiped {@code NET_VERSION}: any value that maps
     * to a pre-4.0 messaging version counts ({@link DseCompat#messagingVersionFromGossip}), DSE's own (256 or more) and
     * the dialect itself (11 or less), which a new node cannot speak either. It is deliberately wider than
     * {@link DsePeers#gossipedDseVersion}, which tells a DSE node from HCD 1.2 at the dialect for the gossip ordinals and
     * the listing: in a cluster upgraded from DSE only DSE nodes gossip such values, and the HCD 1.2 stand-in of the
     * test harness, which gossips 11, is refused like one.
     * <p>
     * In practice this refuses a node without the mode: a new or replacing node in {@code DSE_6} mode is refused
     * earlier, before its shadow round ({@link #refuseAtStartupWhileUpgrading}). The remedy of the message is the one
     * for a node without the mode.
     * <p>
     * The node a replacement replaces is not counted ({@code replaced}): this check lets a DSE 6 node lost for good be
     * replaced once no other DSE 6 node is in gossip, since the replacement streams its data from the other replicas,
     * which are then all of this software (and without the mode, as a node without the mode joins no node in the mode);
     * the procedure removes the node instead (see the class javadoc). The replacement keeps its own check that the
     * replaced node is not alive.
     *
     * @param states   the endpoint states of the shadow round
     * @param replaced the node being replaced, or null for a bootstrap
     * @throws ConfigurationException when a DSE node other than {@code replaced} is in {@code states}
     */
    public static void refuseJoinWithDsePeersInGossip(Map<InetAddressAndPort, EndpointState> states, InetAddressAndPort replaced, String operation) throws ConfigurationException
    {
        Set<InetAddressAndPort> dsePeers = new TreeSet<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> e : states.entrySet())
            if (!e.getKey().equals(replaced) && !DsePeers.hasLeftTheRing(e.getValue()) && gossipsPre40Version(e.getValue()))
                dsePeers.add(e.getKey());
        if (dsePeers.isEmpty())
            return;
        throw new ConfigurationException(operation + " is refused while the DSE 6 upgrade is in progress (DSE 6 nodes in gossip: " + dsePeers +
                                         "); " + NONE_REMEDY, false);
    }

    /** True when the gossip state carries a {@code NET_VERSION} that maps to a pre-4.0 messaging version (DSE's own, or the dialect). */
    private static boolean gossipsPre40Version(EndpointState state)
    {
        int netVersion = DsePeers.gossipedNetVersion(state);
        return netVersion >= 0 && DseCompat.dialectFor(netVersion) < MessagingService.VERSION_40;
    }

    /** The error text of a refused operation. */
    public static String refusalMessage(String operation)
    {
        return refusalMessage(operation, DseCompat.enabled() ? DSE6_REMEDY : NONE_REMEDY);
    }

    private static String refusalMessage(String operation, String remedy)
    {
        Set<InetAddressAndPort> peers = DsePeers.knownDsePeers();
        StringBuilder message = new StringBuilder(operation);
        message.append(" is refused while the DSE 6 upgrade is in progress (storage_compatibility_mode: ")
               .append(DatabaseDescriptor.getStorageCompatibilityMode());
        if (DseCompat.enabled())
        {
            if (!peers.isEmpty())
                message.append(", DSE 6 peers: ").append(peers);
        }
        else
        {
            message.append(", but DSE 6 peers are in the cluster: ").append(peers);
        }
        return message.append("); ").append(remedy).toString();
    }

    /**
     * True while the schema is frozen: in {@code DSE_6} mode, unless {@code cassandra.storage_compatibility_mode.allow_ddl}
     * is set.
     */
    public static boolean schemaChangesFrozen()
    {
        return DseCompat.enabled() && !CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL.getBoolean();
    }

    /**
     * Refuses a schema change, counted under {@link #SCHEMA_CHANGE}: called by {@code AlterSchemaStatement} for a
     * statement that would change the schema, once it has found the schema frozen ({@link #schemaChangesFrozen()}); one
     * that changes nothing ({@code CREATE ... IF NOT EXISTS} of an existing object, {@code DROP ... IF EXISTS} of a
     * missing one), as applications issue at their start, runs as without the freeze.
     *
     * @throws InvalidRequestException always
     */
    public static void refuseSchemaChange() throws InvalidRequestException
    {
        DseCompatRefusals.refused(SCHEMA_CHANGE);
        throw new InvalidRequestException(SCHEMA_FROZEN + " (or start the node with -D" +
                                          CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL.getKey() + "=true)");
    }

    /**
     * Refuses a schema change that creates a materialized view, counted under {@link #SCHEMA_CHANGE}: called by
     * {@code CreateViewStatement} in a DSE storage compatibility mode, frozen schema or not, once it has found that the
     * view does not exist and before the guardrails of the view are applied. The upgrade from DSE does not support
     * materialized views, and a node whose schema holds one refuses to start in the mode.
     *
     * @throws InvalidRequestException always
     */
    public static void refuseMaterializedView() throws InvalidRequestException
    {
        DseCompatRefusals.refused(SCHEMA_CHANGE);
        throw new InvalidRequestException("storage_compatibility_mode " +
                                          DatabaseDescriptor.getStorageCompatibilityMode() +
                                          " refused: CREATE MATERIALIZED VIEW: " + MATERIALIZED_VIEWS_NOT_SUPPORTED);
    }

    /**
     * The status line logged periodically: the DSE peers known (live or on record), the entries of the record that are
     * not addresses, which keep a start with {@code NONE} refused as well, and the refusals so far, from one snapshot of
     * the counters.
     */
    public static String statusLine()
    {
        Set<InetAddressAndPort> peers = DsePeers.knownDsePeers();
        Map<String, Long> refusals = DseCompatRefusals.snapshot();
        long total = 0;
        for (long count : refusals.values())
            total += count;
        StringBuilder line = new StringBuilder("DSE 6 upgrade in progress (storage_compatibility_mode: ")
                             .append(DatabaseDescriptor.getStorageCompatibilityMode()).append("): ");
        if (peers.isEmpty())
            line.append("no peer speaks the pre-4.0 dialect any more; once every node runs " +
                        "this software, delete the upgrade marker, then switch to storage_compatibility_mode " +
                        "UPGRADING");
        else
            line.append(peers.size()).append(" peer(s) speaking the pre-4.0 dialect: ").append(peers);
        line.append("; requests refused so far: ").append(total);
        if (total > 0)
            line.append(' ').append(refusals);
        return line.toString();
    }

    /** Starts the periodic status line, once at server start in {@code DSE_6} mode (a no-op otherwise). */
    public static void startStatusLog()
    {
        if (!DseCompat.enabled() || !STATUS_LOG_STARTED.compareAndSet(false, true))
            return;
        ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(DseUpgradeGuards::logStatus,
                                                                 STATUS_LOG_INTERVAL_MINUTES, STATUS_LOG_INTERVAL_MINUTES, TimeUnit.MINUTES);
        logger.info("The DSE 6 upgrade status will be logged every {} minutes", STATUS_LOG_INTERVAL_MINUTES);
    }

    /** One status line; a failure is logged and never cancels the next runs. */
    @VisibleForTesting
    static void logStatus()
    {
        try
        {
            logger.warn(statusLine());
        }
        catch (RuntimeException e)
        {
            logger.error("Unable to compute the DSE 6 upgrade status", e);
        }
    }

    @VisibleForTesting
    static boolean statusLogStarted()
    {
        return STATUS_LOG_STARTED.get();
    }
}
