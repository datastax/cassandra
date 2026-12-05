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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.UPGRADE_IN_PROGRESS;

/**
 * The operational guards of the in-place upgrade from DSE. While it is in progress ({@link #upgradeInProgress}),
 * bootstrap, replace, bootstrap resume, join, decommission, removenode, move, rebuild, repair, refresh, import, an
 * incoming bulk load, resetlocalschema and a change to a Paxos v2 {@code paxos_variant} are refused and counted for
 * {@code nodetool compatstatus}; {@code assassinate} and {@code removenode force}, which stream nothing, are allowed
 * with a WARN. In the DSE 6 mode schema, role and permission changes are refused too, unless
 * {@code -Dcassandra.storage_compatibility_mode.allow_ddl=true}. A new node also refuses to join when its shadow round
 * shows DSE nodes ({@link #refuseJoinWithDsePeersInGossip}).
 */
public final class DseUpgradeGuards
{
    private static final Logger logger = LoggerFactory.getLogger(DseUpgradeGuards.class);

    /** What refused schema changes are counted under. */
    public static final String SCHEMA_CHANGE = "schema change";
    /** What refused role and permission statements are counted under. */
    public static final String ROLE_CHANGE = "role or permission change";
    /** What a refused incoming bulk load (sstableloader) is counted under, once per stream session. */
    public static final String BULK_LOAD = "bulk load";

    private DseUpgradeGuards()
    {
    }

    /** True in the DSE 6 mode, or while a DSE peer is known ({@link DsePeers#knownDsePeers}). */
    static boolean upgradeInProgress()
    {
        return DseCompat.enabled() || !DsePeers.knownDsePeers().isEmpty();
    }

    /**
     * Refuses {@code operation}, as the operator names it, while the upgrade is in progress; counted under its name.
     *
     * @throws UnsupportedOperationException while the upgrade is in progress
     */
    public static void refuseWhileUpgrading(String operation)
    {
        String refusal = refusalWhileUpgrading(operation);
        if (refusal != null)
            throw new UnsupportedOperationException(refusal);
    }

    /** Counts the refusal of {@code operation} and returns its text while upgrading; null otherwise. */
    public static String refusalWhileUpgrading(String operation)
    {
        return upgradeInProgress() ? DseCompatRefusals.refuse(operation, UPGRADE_IN_PROGRESS) : null;
    }

    /** Refuses an operation of the node's own start (bootstrap, replace) while the upgrade is in progress. */
    public static void refuseAtStartupWhileUpgrading(String operation) throws ConfigurationException
    {
        String refusal = refusalWhileUpgrading(operation);
        if (refusal != null)
            throw new ConfigurationException(refusal, false);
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
     * Refuses a new or replacement node, in any mode, whose shadow round shows a node that has not left the ring and
     * gossips a {@code NET_VERSION} below 4.0 (DSE's own, or the pre-4.0 dialect), other than the node it replaces.
     */
    public static void refuseJoinWithDsePeersInGossip(Map<InetAddressAndPort, EndpointState> states,
                                                      InetAddressAndPort replaced,
                                                      String operation) throws ConfigurationException
    {
        for (Map.Entry<InetAddressAndPort, EndpointState> e : states.entrySet())
            if (!e.getKey().equals(replaced) && !DsePeers.hasLeftTheRing(e.getValue())
                && gossipsPre40Version(e.getValue()))
                throw new ConfigurationException(DseCompatRefusals.refuse(operation, UPGRADE_IN_PROGRESS), false);
    }

    private static boolean gossipsPre40Version(EndpointState state)
    {
        int netVersion = DsePeers.gossipedNetVersion(state);
        return netVersion >= 0 && DseCompat.dialectFor(netVersion) < MessagingService.VERSION_40;
    }

    /** True in the DSE 6 mode unless {@code cassandra.storage_compatibility_mode.allow_ddl} is set. */
    public static boolean schemaChangesFrozen()
    {
        return DseCompat.enabled() && !CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL.getBoolean();
    }

    /**
     * Refuses a role or permission statement (GRANT, REVOKE, CREATE/ALTER/DROP ROLE or USER, ADD/DROP IDENTITY) while
     * the schema is frozen, also one that changes nothing ({@code IF [NOT] EXISTS}): DSE nodes read the same rows.
     */
    public static void refuseRoleChange() throws InvalidRequestException
    {
        if (schemaChangesFrozen())
            throw new InvalidRequestException(DseCompatRefusals.refuse(ROLE_CHANGE, UPGRADE_IN_PROGRESS));
    }

    /** Refuses a schema change that would change the schema, once {@code AlterSchemaStatement} found it frozen. */
    public static void refuseSchemaChange() throws InvalidRequestException
    {
        throw new InvalidRequestException(DseCompatRefusals.refuse(SCHEMA_CHANGE, UPGRADE_IN_PROGRESS));
    }

    /** Refuses {@code CREATE MATERIALIZED VIEW} of a new view in a DSE mode, allow_ddl or not. */
    public static void refuseMaterializedView() throws InvalidRequestException
    {
        throw new InvalidRequestException(DseCompatRefusals.refuse("CREATE MATERIALIZED VIEW", UPGRADE_IN_PROGRESS));
    }
}
