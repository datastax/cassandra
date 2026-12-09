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
package org.apache.cassandra.net;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.cliffc.high_scale_lib.NonBlockingHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.DsePeersRecord;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * Map of hosts to their known current messaging versions.
 */
public class EndpointMessagingVersions
{
    public volatile int minClusterVersion = MessagingService.current_version;
    private static final Logger logger = LoggerFactory.getLogger(EndpointMessagingVersions.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 60L, TimeUnit.SECONDS);

    // protocol versions of the other nodes in the cluster
    private final ConcurrentMap<InetAddressAndPort, Integer> versions = new NonBlockingHashMap<>();

    /**
     * True only for the node's own map ({@code MessagingService.versions}): in the DSE 6 compatibility mode it feeds the
     * record of DSE peers. Copies handed to outbound connections do not, so that a connection working from a stale
     * copy cannot put a peer back on record after the node's own map has seen it at 4.0 or later.
     */
    private final boolean recordsDsePeers;

    public EndpointMessagingVersions()
    {
        this(false);
    }

    EndpointMessagingVersions(boolean recordsDsePeers)
    {
        this.recordsDsePeers = recordsDsePeers;
    }

    private EndpointMessagingVersions(EndpointMessagingVersions versions)
    {
        this.recordsDsePeers = false;
        this.versions.putAll(versions.versions);
    }

    /**
     * @return the last version associated with address, or @param version if this is the first such version
     */
    public int set(InetAddressAndPort endpoint, int version)
    {
        logger.trace("Setting version {} for {}", version, endpoint);

        // in the DSE 6 compatibility mode the record of DSE peers follows this map: the two updates are made under
        // one lock so that concurrent updates of the same peer (a handshake on an event loop, gossip on its stage)
        // cannot leave the record and the map disagreeing
        if (recordsDsePeers && DseCompat.enabled())
        {
            synchronized (this)
            {
                Integer v = versions.put(endpoint, version);
                minClusterVersion = Collections.min(versions.values());
                DsePeersRecord.versionRecorded(endpoint, version);
                return v == null ? version : v;
            }
        }
        Integer v = versions.put(endpoint, version);
        minClusterVersion = Collections.min(versions.values());
        return v == null ? version : v;
    }

    /**
     * Sets the version this node assumes for {@code endpoint} before any evidence of it, unless a version is known for it
     * already: used in DSE 6 compatibility mode only, for the dialect of a peer stored with a DSE 6 release
     * ({@code DseDialectVersions}), before the node listens. Unlike {@link #set}, it does not enter the record of DSE
     * peers, which holds only the versions peers were seen at (a handshake or their gossip): a stale stored release must
     * not make a start with {@code NONE} refuse a peer that was upgraded meanwhile.
     *
     * @return true when the version was set, false when one was known already
     */
    public boolean assume(InetAddressAndPort endpoint, int version)
    {
        logger.trace("Assuming version {} for {}", version, endpoint);
        synchronized (this)
        {
            if (versions.putIfAbsent(endpoint, version) != null)
                return false;
            minClusterVersion = Collections.min(versions.values());
            return true;
        }
    }

    public void reset(InetAddressAndPort endpoint)
    {
        logger.trace("Resetting version for {}", endpoint);
        if (recordsDsePeers && DseCompat.enabled())
        {
            synchronized (this)
            {
                versions.remove(endpoint);
                if (!versions.values().isEmpty())
                    minClusterVersion = Collections.min(versions.values());
                DsePeersRecord.versionForgotten(endpoint);
            }
            return;
        }
        versions.remove(endpoint);
        if (!versions.values().isEmpty())
            minClusterVersion = Collections.min(versions.values());
    }

    /**
     * Returns the messaging-version as announced by the given node but capped
     * to the min of the version as announced by the node and {@link MessagingService#current_version}.
     */
    public int get(InetAddressAndPort endpoint)
    {
        Integer v = versions.get(endpoint);
        if (v == null)
        {
            // we don't know the version. assume current. we'll know soon enough if that was incorrect.
            noSpamLogger.debug("Assuming current protocol version for {}", endpoint);
            return MessagingService.current_version;
        }
        else
            return Math.min(v, MessagingService.current_version);
    }

    public int get(String endpoint) throws UnknownHostException
    {
        return get(InetAddressAndPort.getByName(endpoint));
    }

    /**
     * Returns the messaging-version exactly as announced by the given endpoint.
     */
    public int getRaw(InetAddressAndPort endpoint)
    {
        Integer v = getRawIfKnown(endpoint);
        if (v == null)
            throw new IllegalStateException("getRawVersion() was called without checking knowsVersion() result first");
        return v;
    }

    /** The raw version for {@code endpoint}, or null when none is known. */
    Integer getRawIfKnown(InetAddressAndPort endpoint)
    {
        return versions.get(endpoint);
    }

    public boolean knows(InetAddressAndPort endpoint)
    {
        return versions.containsKey(endpoint);
    }

    /** A copy of the raw (uncapped) version of every known endpoint, for reporting. */
    public Map<InetAddressAndPort, Integer> snapshot()
    {
        return new HashMap<>(versions);
    }

    public EndpointMessagingVersions copy()
    {
        return new EndpointMessagingVersions(this);
    }
}
