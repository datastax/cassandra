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

package org.apache.cassandra.net;

import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.InternodeEncryption;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.OutboundConnectionInitiator.SslFallbackConnectionType;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.net.MessagingService.VERSION_40;

/**
 * Internode TLS ports in the DSE 6 compatibility mode. Every DSE 6 node dials this node's {@code ssl_storage_port} for
 * the connections it encrypts, so this node also listens there. DSE 6.8 and 6.9 before 6.9.7 accept TLS on
 * {@code ssl_storage_port} only, DSE 6.9.7 and later on {@code storage_port}: each DSE peer is dialled on the port its
 * release listens on. A connection the configuration encrypts is never retried in plain text towards a peer not known
 * at messaging version 4.0 or later. Outside the mode every method answers what upstream does.
 * See docs/dse-to-cc5/SECURITY.md, "4. Internode encryption: no plain-text retry towards DSE nodes".
 */
public final class DseTlsPorts
{
    private static final Logger logger = LoggerFactory.getLogger(DseTlsPorts.class);

    private DseTlsPorts()
    {
    }

    /**
     * Whether this node also listens, TLS only, on {@code ssl_storage_port} for DSE 6 nodes: in the mode, with
     * internode encryption on, {@code legacy_ssl_storage_port_enabled} false and the two ports different.
     */
    public static boolean listensOnSslStoragePortForDse(@Nullable ServerEncryptionOptions encryption)
    {
        return DseCompat.enabled()
               && encryption != null
               && !encryption.legacy_ssl_storage_port_enabled
               && encryption.internode_encryption != InternodeEncryption.none
               && DatabaseDescriptor.getSSLStoragePort() != DatabaseDescriptor.getStoragePort();
    }

    /**
     * {@code settings} with {@code ssl_storage_port} for an encrypted connection at a pre-4.0 version to a peer below
     * DSE 6.9.7, or of unknown release when {@code legacy_ssl_storage_port_enabled} is true; else {@code settings}.
     */
    public static OutboundConnectionSettings withDsePort(OutboundConnectionSettings settings, int messagingVersion)
    {
        if (!DseCompat.enabled() || messagingVersion >= VERSION_40 || !settings.withEncryption())
            return settings;
        Boolean tlsOnStoragePort = listensTlsOnStoragePort(settings.to);
        if (tlsOnStoragePort == null ? !settings.encryption.legacy_ssl_storage_port_enabled : tlsOnStoragePort)
            return settings;
        return settings.withConnectTo(settings.connectTo().withPort(DatabaseDescriptor.getSSLStoragePort()));
    }

    /**
     * {@code strategy}, except {@link SslFallbackConnectionType#SERVER_CONFIG} in place of {@code NO_SSL} when
     * {@link #refusesPlainFallback} refuses it. The streaming connection factory stops when the result differs.
     */
    public static SslFallbackConnectionType sslFallback(OutboundConnectionSettings settings, int messagingVersion,
                                                        SslFallbackConnectionType strategy)
    {
        if (strategy != SslFallbackConnectionType.NO_SSL || !DseCompat.enabled()
            || !refusesPlainFallback(settings, messagingVersion, settings.endpointToVersion(),
                                     MessagingService.instance().versions))
            return strategy;

        NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, settings.to.toString(), 1, TimeUnit.MINUTES,
                         "DSE 6 compatibility mode: not retrying the encrypted internode connections to {} " +
                         "in plain text; check that it accepts TLS on port {}",
                         settings.to, settings.connectTo().getPort());
        return SslFallbackConnectionType.SERVER_CONFIG;
    }

    /**
     * Whether an encrypted connection must not fall back to plain text: in the mode, unless the attempt is at 4.0 or
     * later and the connection's or the node's versions know the peer at 4.0 or later, neither below. The node's
     * versions count because the connection's are a copy taken when it was created.
     */
    @VisibleForTesting
    static boolean refusesPlainFallback(OutboundConnectionSettings settings, int messagingVersion,
                                        EndpointMessagingVersions connectionVersions,
                                        EndpointMessagingVersions nodeVersions)
    {
        if (!DseCompat.enabled() || !settings.withEncryption())
            return false;
        Integer connection = connectionVersions.getRawIfKnown(settings.to);
        Integer node = nodeVersions.getRawIfKnown(settings.to);
        // a raw DSE version (256 or more) is the dialect
        return messagingVersion < VERSION_40 || (connection == null && node == null)
               || (connection != null && DseCompat.dialectFor(connection) < VERSION_40)
               || (node != null && DseCompat.dialectFor(node) < VERSION_40);
    }

    /**
     * Whether {@code peer} listens with TLS on {@code storage_port} (DSE 6.9.7 or later), by the DSE version of its
     * gossiped {@code NET_VERSION}, else by the last DSE-flagged first message from its address (a node rolled back to
     * DSE whose gossip state is still the stale one of this software), else, without a gossiped {@code NET_VERSION}, by
     * the release stored for it; null when the one read names no DSE 6 release.
     */
    @VisibleForTesting
    @Nullable
    static Boolean listensTlsOnStoragePort(InetAddressAndPort peer)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
        boolean gossipsNetVersion = state != null && state.getApplicationState(ApplicationState.NET_VERSION) != null;
        int version = gossipsNetVersion ? DsePeers.gossipedDseVersion(state) : -1;
        if (version < 0)
            version = DseDialectVersions.flaggedDseVersion(peer);
        if (version >= 0)
            return version >= DseCompat.DSE_697_VERSION;
        return gossipsNetVersion ? null : isDse697OrLater(SystemKeyspace.getReleaseVersion(peer));
    }

    /** Whether a DSE 6 release is 6.9.7 or later; null for any other release. */
    @VisibleForTesting
    @Nullable
    static Boolean isDse697OrLater(@Nullable CassandraVersion release)
    {
        int[] minorAndPatch = DseCompat.dse6MinorAndPatch(release);
        return minorAndPatch == null ? null : minorAndPatch[0] == 9 && minorAndPatch[1] >= 7;
    }
}
