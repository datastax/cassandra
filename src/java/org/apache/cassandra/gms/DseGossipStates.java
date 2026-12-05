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

package org.apache.cassandra.gms;

import java.net.InetAddress;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import com.google.common.net.HostAndPort;
import com.google.common.net.InetAddresses;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseDialectVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.NoSpamLogger;

/**
 * The application states exchanged with DSE 6 nodes, which gossip at messaging version 11 with their own ordinals.
 * Ordinals 0 to 14 mean the same on both sides. DSE's 15 to 20 (native and storage ports, SSL ports, JMX port, schema
 * compatibility version) are kept in this software's X2 to X7 ({@link #DSE_ONLY_SLOTS}) and relayed unchanged; DSE's
 * 21 is {@code DISK_USAGE}; its padding (22 to 31) is dropped. A DSE address and its port are combined into this
 * software's address-and-port states ({@link #deriveAddressesAndPorts}); states written to a DSE node are cut to DSE's
 * ordinals ({@link #toDse}). The endpoint-state serializer applies both translations below messaging version 4.0.
 */
final class DseGossipStates
{
    private static final Logger logger = LoggerFactory.getLogger(DseGossipStates.class);
    /** One budget per message format: a second endpoint with the same problem within the minute is not logged. */
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /** DSE's ordinals of the states this translation needs by name. */
    static final int DSE_STATUS = 0;
    static final int DSE_INTERNAL_IP = 7;
    static final int DSE_NATIVE_TRANSPORT_ADDRESS = 8;
    static final int DSE_NATIVE_TRANSPORT_PORT = 15;
    static final int DSE_NATIVE_TRANSPORT_PORT_SSL = 16;
    static final int DSE_STORAGE_PORT = 17;
    static final int DSE_STORAGE_PORT_SSL = 18;
    static final int DSE_JMX_PORT = 19;
    static final int DSE_SCHEMA_COMPATIBILITY_VERSION = 20;
    static final int DSE_DISK_USAGE = 21;
    /** The first of DSE's padding ordinals; DSE never gossips a state at or above it. */
    static final int DSE_FIRST_PADDING = 22;

    /** The workload of a DSE node without search, analytics or graph, as DSE writes it in its gossip state. */
    static final String DSE_WORKLOAD = "Cassandra";

    /** DSE's ordinals 15 to 20, kept in this software's padding states X2 to X7, reserved in ApplicationState. */
    static final Map<Integer, ApplicationState> DSE_ONLY_SLOTS =
        ImmutableMap.<Integer, ApplicationState>builder()
                    .put(DSE_NATIVE_TRANSPORT_PORT, ApplicationState.X2)
                    .put(DSE_NATIVE_TRANSPORT_PORT_SSL, ApplicationState.X3)
                    .put(DSE_STORAGE_PORT, ApplicationState.X4)
                    .put(DSE_STORAGE_PORT_SSL, ApplicationState.X5)
                    .put(DSE_JMX_PORT, ApplicationState.X6)
                    .put(DSE_SCHEMA_COMPATIBILITY_VERSION, ApplicationState.X7)
                    .build();
    /** The reverse of {@link #DSE_ONLY_SLOTS}: the DSE ordinal a padding slot is written back at. */
    private static final Map<ApplicationState, Integer> SLOT_TO_DSE_ORDINAL = invert(DSE_ONLY_SLOTS);

    private static Map<ApplicationState, Integer> invert(Map<Integer, ApplicationState> slots)
    {
        Map<ApplicationState, Integer> inverse = new EnumMap<>(ApplicationState.class);
        slots.forEach((dseOrdinal, slot) -> inverse.put(slot, dseOrdinal));
        return Collections.unmodifiableMap(inverse);
    }

    /** The slot of the DSE native port, combined with {@code RPC_ADDRESS} into {@code NATIVE_ADDRESS_AND_PORT}. */
    static final ApplicationState NATIVE_TRANSPORT_PORT_SLOT = DSE_ONLY_SLOTS.get(DSE_NATIVE_TRANSPORT_PORT);
    /** The slot of the DSE storage port, combined with {@code INTERNAL_IP} into {@code INTERNAL_ADDRESS_AND_PORT}. */
    static final ApplicationState STORAGE_PORT_SLOT = DSE_ONLY_SLOTS.get(DSE_STORAGE_PORT);

    private DseGossipStates()
    {
    }

    /** The {@code ApplicationState} whose ordinal is the given DSE ordinal, for writing a state at that ordinal. */
    private static ApplicationState atDseOrdinal(int dseOrdinal)
    {
        return ApplicationState.values()[dseOrdinal];
    }

    /**
     * The states received from a DSE node, keyed by the constants of this software with the same ordinal, translated to
     * what they mean here (see the class comment).
     */
    static Map<ApplicationState, VersionedValue> fromDse(Map<ApplicationState, VersionedValue> received)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (Map.Entry<ApplicationState, VersionedValue> state : received.entrySet())
        {
            int dseOrdinal = state.getKey().ordinal();
            VersionedValue value = state.getValue();
            if (logger.isTraceEnabled())
                logger.trace("Storing the DSE state with ordinal {} and value {}", dseOrdinal, value);
            ApplicationState slot = DSE_ONLY_SLOTS.get(dseOrdinal);
            if (slot != null)
                states.put(slot, value);
            else if (dseOrdinal == DSE_DISK_USAGE)
                states.put(ApplicationState.DISK_USAGE, value);
            else if (dseOrdinal >= DSE_FIRST_PADDING)
                noSpamLogger.warn("Dropping the gossip state with DSE's padding ordinal {} (value '{}')",
                                  dseOrdinal, value.value);
            else
                states.put(state.getKey(), value);
        }
        return states;
    }

    /**
     * Whether a digest of {@code peer} about this node is answered with all of this node's states (CASSANDRA-19983):
     * not to a peer at a pre-4.0 version in the DSE 6 mode. DSE fires its listeners for every state it receives, so it
     * would handle this node's STATUS as new, update its topology and pull the schema every gossip round.
     */
    static boolean sendsAllOwnStates(InetAddressAndPort peer)
    {
        return !DseCompat.enabled() || !DseDialectVersions.isPre40(MessagingService.instance().versions, peer);
    }

    /** The states of an endpoint as a DSE node reads them: at DSE's ordinals, each at most once. */
    static Map<ApplicationState, VersionedValue> toDse(Set<Map.Entry<ApplicationState, VersionedValue>> states)
    {
        Map<ApplicationState, VersionedValue> byState = new EnumMap<>(ApplicationState.class);
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
            byState.put(state.getKey(), state.getValue());

        Map<ApplicationState, VersionedValue> out = new EnumMap<>(ApplicationState.class);
        for (Map.Entry<ApplicationState, VersionedValue> state : byState.entrySet())
        {
            VersionedValue value = state.getValue();
            Integer dseOrdinal = SLOT_TO_DSE_ORDINAL.get(state.getKey());
            if (dseOrdinal != null)
            {
                out.put(atDseOrdinal(dseOrdinal), value);
                continue;
            }
            switch (state.getKey())
            {
                case STATUS_WITH_PORT:
                    // STATUS carries the value DSE expects at ordinal 0; this one only stands in when it is missing
                    if (!byState.containsKey(ApplicationState.STATUS))
                        out.put(atDseOrdinal(DSE_STATUS),
                                VersionedValue.unsafeMakeVersionedValue(withoutPorts(value.value), value.version));
                    break;
                case INTERNAL_IP:
                    out.put(atDseOrdinal(DSE_INTERNAL_IP), value);
                    break;
                case RPC_ADDRESS:
                    out.put(atDseOrdinal(DSE_NATIVE_TRANSPORT_ADDRESS), value);
                    break;
                case INTERNAL_ADDRESS_AND_PORT:
                    putAddressAndPort(value,
                                      byState.containsKey(ApplicationState.INTERNAL_IP) ? -1 : DSE_INTERNAL_IP,
                                      byState.containsKey(STORAGE_PORT_SLOT) ? -1 : DSE_STORAGE_PORT, out);
                    break;
                case NATIVE_ADDRESS_AND_PORT:
                    putAddressAndPort(value,
                                      byState.containsKey(ApplicationState.RPC_ADDRESS)
                                      ? -1 : DSE_NATIVE_TRANSPORT_ADDRESS,
                                      byState.containsKey(NATIVE_TRANSPORT_PORT_SLOT) ? -1 : DSE_NATIVE_TRANSPORT_PORT,
                                      out);
                    break;
                case DISK_USAGE:
                    out.put(atDseOrdinal(DSE_DISK_USAGE), value);
                    break;
                case RELEASE_VERSION:
                    out.put(ApplicationState.RELEASE_VERSION, EndpointStateSerializer.filterValue(state.getKey(), value,
                                                                                                  DseCompat.DSE_DIALECT));
                    break;
                default:
                    // SSTABLE_VERSIONS, INDEX_STATUS and unused padding have no DSE counterpart; below 15 is shared
                    if (state.getKey().ordinal() < DSE_NATIVE_TRANSPORT_PORT)
                        out.put(state.getKey(), value);
            }
        }
        return out;
    }

    /**
     * Writes an {@code address:port} value as DSE's address and port states (an ordinal below 0 skips that piece);
     * a piece the endpoint also has in a legacy state or a DSE port slot is written from there, with its version.
     */
    private static void putAddressAndPort(VersionedValue value, int dseAddressOrdinal, int dsePortOrdinal,
                                          Map<ApplicationState, VersionedValue> out)
    {
        if (dseAddressOrdinal < 0 && dsePortOrdinal < 0)
            return;
        InetAddressAndPort parsed = parseLiteral(value.value, null);
        if (parsed == null)
        {
            noSpamLogger.warn("Not sending the address '{}' to DSE nodes: not an IP address with an optional port",
                              value.value);
            return;
        }
        if (dseAddressOrdinal >= 0)
        {
            String address = parsed.getAddress().getHostAddress();
            out.put(atDseOrdinal(dseAddressOrdinal), VersionedValue.unsafeMakeVersionedValue(address, value.version));
        }
        if (dsePortOrdinal >= 0 && hasPort(value.value))
        {
            String port = String.valueOf(parsed.getPort());
            out.put(atDseOrdinal(dsePortOrdinal), VersionedValue.unsafeMakeVersionedValue(port, value.version));
        }
    }

    /** A status value with every {@code address:port} piece cut to the address, as in a pre-4.0 {@code STATUS}. */
    static String withoutPorts(String status)
    {
        String[] pieces = status.split(VersionedValue.DELIMITER_STR, -1);
        for (int i = 1; i < pieces.length; i++)
        {
            // only an IP address with a port is cut; a token, a host id or a bare address is left as it is
            InetAddressAndPort address = hasPort(pieces[i]) ? parseLiteral(pieces[i], null) : null;
            if (address != null)
                pieces[i] = address.getAddress().getHostAddress();
        }
        return String.join(VersionedValue.DELIMITER_STR, pieces);
    }

    private static boolean hasPort(String value)
    {
        try
        {
            return HostAndPort.fromString(value).hasPort();
        }
        catch (IllegalArgumentException e)
        {
            return false;
        }
    }

    /**
     * An IP address literal with an optional port ({@code 10.0.0.1}, {@code [2001:db8::7]:7000}), without any name
     * resolution; {@code defaultPort} when the value has no port; null when the value is anything else.
     */
    @Nullable
    static InetAddressAndPort parseLiteral(String value, @Nullable Integer defaultPort)
    {
        try
        {
            HostAndPort hap = HostAndPort.fromString(value);
            if (!InetAddresses.isInetAddress(hap.getHost()))
                return null;
            InetAddress address = InetAddresses.forString(hap.getHost());
            Integer port = hap.hasPort() ? Integer.valueOf(hap.getPort()) : defaultPort;
            return InetAddressAndPort.getByAddressOverrideDefaults(address, port);
        }
        catch (IllegalArgumentException e)
        {
            return null;
        }
    }

    /**
     * Adds to a state received for {@code endpoint} the address-and-port states of this software that its DSE address
     * and port states describe, taking the piece a gossip delta does not carry from what this node already stores
     * ({@code stored}, null for an endpoint seen for the first time). Called by the gossiper for every received
     * endpoint state in DSE 6 compatibility mode; a state without DSE port slots is left alone.
     */
    static void deriveAddressesAndPorts(InetAddressAndPort endpoint, EndpointState received,
                                        @Nullable EndpointState stored)
    {
        derive(endpoint, received, stored, ApplicationState.RPC_ADDRESS, NATIVE_TRANSPORT_PORT_SLOT,
               ApplicationState.NATIVE_ADDRESS_AND_PORT);
        derive(endpoint, received, stored, ApplicationState.INTERNAL_IP, STORAGE_PORT_SLOT,
               ApplicationState.INTERNAL_ADDRESS_AND_PORT);
    }

    private static void derive(InetAddressAndPort endpoint, EndpointState received, @Nullable EndpointState stored,
                               ApplicationState addressState, ApplicationState portSlot,
                               ApplicationState addressAndPortState)
    {
        VersionedValue receivedAddress = received.getApplicationState(addressState);
        VersionedValue receivedPort = received.getApplicationState(portSlot);
        if (receivedAddress == null && receivedPort == null)
            return;

        VersionedValue address = receivedAddress;
        String addressValue = address == null ? null : address.value;
        if (address == null && stored != null)
        {
            address = stored.getApplicationState(addressState);
            if (address != null)
            {
                addressValue = address.value;
            }
            else
            {
                // the legacy address state is dropped once the combined one exists: take the address from that
                address = stored.getApplicationState(addressAndPortState);
                InetAddressAndPort previous = address == null ? null : parseLiteral(address.value, null);
                addressValue = previous == null ? null : previous.getAddress().getHostAddress();
            }
        }
        VersionedValue port = receivedPort != null ? receivedPort
                                                   : stored == null ? null : stored.getApplicationState(portSlot);
        if (addressValue == null || port == null)
            return; // the other piece has not arrived yet: the address alone stays in its legacy state

        InetAddressAndPort combined = parseLiteral(addressValue, null);
        int portNumber;
        try
        {
            portNumber = Integer.parseInt(port.value);
        }
        catch (NumberFormatException e)
        {
            portNumber = -1;
        }
        if (combined == null || portNumber < 0 || portNumber > 65535)
        {
            noSpamLogger.warn("Ignoring the {} '{}' and port '{}' gossiped for {}: not an IP address and a port",
                              addressState, addressValue, port.value, endpoint);
            return;
        }
        combined = InetAddressAndPort.getByAddressOverrideDefaults(combined.getAddress(), portNumber);
        int version = Math.max(address.version, port.version);
        VersionedValue already = received.getApplicationState(addressAndPortState);
        if (already != null && already.version >= version)
            return;
        String value = combined.getHostAddressAndPort();
        received.addApplicationState(addressAndPortState, VersionedValue.unsafeMakeVersionedValue(value, version));
    }
}
