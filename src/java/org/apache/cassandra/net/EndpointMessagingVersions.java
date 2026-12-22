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
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.cliffc.high_scale_lib.NonBlockingHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.gms.PeerCheckCache;
import org.apache.cassandra.locator.InetAddressAndPort;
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

    public EndpointMessagingVersions()
    {
    }

    private EndpointMessagingVersions(EndpointMessagingVersions versions)
    {
        this.versions.putAll(versions.versions);
    }

    /**
     * @return the last version associated with address, or @param version if this is the first such version
     */
    public int set(InetAddressAndPort endpoint, int version)
    {
        logger.trace("Setting version {} for {}", version, endpoint);

        Integer v = versions.put(endpoint, version);
        minClusterVersion = Collections.min(versions.values());
        if (v == null || v != version)
            PeerCheckCache.peersChanged();
        return v == null ? version : v;
    }

    /**
     * Sets {@code version} for {@code endpoint} unless a higher one is known, in one atomic step: a version set
     * concurrently, by a handshake for example, is never lowered. When the higher version is kept, the cluster minimum
     * is left to the update that set it, so a minimum computed here cannot overwrite a newer one.
     */
    public void setUnlessHigher(InetAddressAndPort endpoint, int version)
    {
        logger.trace("Setting version {} for {} unless a higher one is known", version, endpoint);
        if (versions.merge(endpoint, version, Math::max) == version)
        {
            minClusterVersion = Collections.min(versions.values());
            PeerCheckCache.peersChanged();
        }
    }

    /**
     * Sets the version assumed for {@code endpoint} before any evidence of it, unless one is known already: in the
     * DSE 6 mode, the dialect of a peer stored with a DSE 6 release ({@code DseDialectVersions}).
     * @return true when the version was set, false when one was known already
     */
    public boolean assume(InetAddressAndPort endpoint, int version)
    {
        logger.trace("Assuming version {} for {}", version, endpoint);
        if (versions.putIfAbsent(endpoint, version) != null)
            return false;
        minClusterVersion = Collections.min(versions.values());
        PeerCheckCache.peersChanged();
        return true;
    }

    public void reset(InetAddressAndPort endpoint)
    {
        logger.trace("Resetting version for {}", endpoint);
        Integer v = versions.remove(endpoint);
        if (!versions.values().isEmpty())
            minClusterVersion = Collections.min(versions.values());
        if (v != null)
            PeerCheckCache.peersChanged();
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
    public Integer getRawIfKnown(InetAddressAndPort endpoint)
    {
        return versions.get(endpoint);
    }

    /** The endpoints whose version is known (a live view). */
    Set<InetAddressAndPort> endpoints()
    {
        return versions.keySet();
    }

    public boolean knows(InetAddressAndPort endpoint)
    {
        return versions.containsKey(endpoint);
    }

    public EndpointMessagingVersions copy()
    {
        return new EndpointMessagingVersions(this);
    }
}
