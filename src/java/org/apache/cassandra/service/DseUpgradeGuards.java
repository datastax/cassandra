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
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.UPGRADE_IN_PROGRESS;

/**
 * The operational guards of the in-place upgrade from DSE. While it is in progress ({@link #upgradeInProgress}),
 * bootstrap, replace, bootstrap resume, join, decommission, removenode, move, rebuild, repair, refresh, import, an
 * incoming bulk load, resetlocalschema and a change to a Paxos v2 {@code paxos_variant} are refused and counted for
 * {@code nodetool compatstatus}; {@code assassinate} and {@code removenode force}, which stream nothing, are allowed
 * with a WARN. In a DSE mode schema, role and permission changes are refused too, and in {@code DSE_5_1}
 * {@code TRUNCATE} of a table of a keyspace without LocalStrategy, unless
 * {@code -Dcassandra.storage_compatibility_mode.allow_ddl=true}. A new node also refuses to join when its shadow
 * round shows DSE nodes ({@link #refuseJoinWithDsePeersInGossip}).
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
    /** What refused {@code TRUNCATE}s are counted under. */
    public static final String TRUNCATE = "TRUNCATE";

    private DseUpgradeGuards()
    {
    }

    /** True in a DSE mode, or while a DSE peer is known ({@link DsePeers#knownDsePeers}). */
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
     * gossips a {@code NET_VERSION} of a DSE peer ({@link DsePeers#isDseVersion}).
     */
    public static void refuseJoinWithDsePeersInGossip(Map<InetAddressAndPort, EndpointState> states,
                                                      String operation) throws ConfigurationException
    {
        for (EndpointState state : states.values())
            if (!DsePeers.hasLeftTheRing(state) && gossipsDseVersion(state))
                throw new ConfigurationException(DseCompatRefusals.refuse(operation, UPGRADE_IN_PROGRESS), false);
    }

    private static boolean gossipsDseVersion(EndpointState state)
    {
        int netVersion = DsePeers.gossipedNetVersion(state);
        return netVersion >= 0 && DsePeers.isDseVersion(netVersion, state);
    }

    /** True in a DSE mode unless {@code cassandra.storage_compatibility_mode.allow_ddl} is set. */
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

    /**
     * Refuses {@code TRUNCATE} of a table of a replicated keyspace while the schema is frozen in the DSE 5.1 mode: a
     * node rolled back to DSE 5.1 has its truncation records of before the upgrade again, so it applies the hints
     * from before the truncation that others held for it, and replays the batches from before it that its own system
     * tables hold to every replica. The DSE 6 modes allow it: they keep DSE 6's truncation records
     * ({@link org.apache.cassandra.nodes.Dse6TruncationRecords}).
     */
    public static void refuseTruncate(String keyspace, String table) throws InvalidRequestException
    {
        String refusal = truncateRefusal(keyspace, table);
        if (refusal != null)
            throw new InvalidRequestException(refusal);
    }

    /**
     * Counts the refusal of {@code TRUNCATE} of {@code keyspace.table} and returns its text; null if allowed, or if the
     * table is unknown, a view or virtual, which keep their own errors.
     */
    public static String truncateRefusal(String keyspace, String table)
    {
        if (!schemaChangesFrozen() || !DseCompat.isDse51() || Schema.isKeyspaceWithLocalStrategy(keyspace))
            return null;
        TableMetadata metadata = Schema.instance.getTableMetadata(keyspace, table);
        if (metadata == null || metadata.isView() || metadata.isVirtual())
            return null;
        return DseCompatRefusals.refuse(TRUNCATE, UPGRADE_IN_PROGRESS);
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
