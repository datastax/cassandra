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
package org.apache.cassandra.gms;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import com.google.common.base.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import com.google.common.base.Preconditions;

import net.openhft.chronicle.core.util.ThrowingConsumer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.IndexStatusFormat;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.LocalInfo;
import org.apache.cassandra.nodes.NodeInfo;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.NullableSerializer;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.gms.ApplicationState.SCHEMA;
import static org.apache.cassandra.gms.ApplicationState.TOKENS;

/**
 * This abstraction represents both the HeartBeatState and the ApplicationState in an EndpointState
 * instance. Any state for a given endpoint can be retrieved from this instance.
 */
public class EndpointState
{
    protected static final Logger logger = LoggerFactory.getLogger(EndpointState.class);

    static volatile boolean LOOSE_DEF_OF_EMPTY_ENABLED = CassandraRelevantProperties.LOOSE_DEF_OF_EMPTY_ENABLED.getBoolean();

    public final static IVersionedSerializer<EndpointState> serializer = new EndpointStateSerializer();
    public final static IVersionedSerializer<EndpointState> nullableSerializer = NullableSerializer.wrap(serializer);

    private static class View
    {
        final HeartBeatState hbState;
        final Map<ApplicationState, VersionedValue> applicationState;

        private View(HeartBeatState hbState, Map<ApplicationState, VersionedValue> applicationState)
        {
            this.hbState = hbState;
            this.applicationState = applicationState;
        }
    }

    private final AtomicReference<View> ref;

    /* fields below do not get serialized */
    private volatile long updateTimestamp;
    private volatile boolean isAlive;
    private volatile Consumer<UnaryOperator<NodeInfo<?>>> updater;

    public EndpointState(HeartBeatState initialHbState)
    {
        this(initialHbState, new EnumMap<>(ApplicationState.class));
    }

    public EndpointState(EndpointState other)
    {
        ref = new AtomicReference<>(other.ref.get());
        updateTimestamp = nanoTime();
        isAlive = true;
    }

    @VisibleForTesting
    public EndpointState(HeartBeatState initialHbState, Map<ApplicationState, VersionedValue> states)
    {
        ref = new AtomicReference<>(new View(initialHbState, new EnumMap<>(states)));
        updateTimestamp = nanoTime();
        isAlive = true;
    }

    @VisibleForTesting
    public HeartBeatState getHeartBeatState()
    {
        return ref.get().hbState;
    }

    public synchronized void maybeSetUpdater(Consumer<UnaryOperator<NodeInfo<?>>> updater)
    {
        Preconditions.checkNotNull(updater);
        if (this.updater == null)
            this.updater = updater;
    }

    public synchronized void maybeUpdate()
    {
        if (this.updater != null)
            update(states());
    }

    public synchronized void maybeRemoveUpdater()
    {
        this.updater = null;
    }

    public void update(Set<Map.Entry<ApplicationState, VersionedValue>> entries)
    {
        Consumer<UnaryOperator<NodeInfo<?>>> updater = this.updater;
        if (updater == null)
            return;

        List<ThrowingConsumer<NodeInfo<?>, UnknownHostException>> allUpdates = entries.stream()
                                                                                      .map(e -> updateNodeInfo(e.getKey(), e.getValue()))
                                                                                      .filter(Objects::nonNull)
                                                                                      .collect(Collectors.toList());

        if (!allUpdates.isEmpty())
        {
            updater.accept(info -> {
                allUpdates.forEach(update -> {
                    try
                    {
                        update.accept(info);
                    }
                    catch (UnknownHostException e)
                    {
                        throw Throwables.cleaned(e);
                    }
                });
                return info;
            });
        }
    }

    void updateHeartBeat()
    {
        updateHeartBeat(HeartBeatState::updateHeartBeat);
    }

    public void forceNewerGenerationUnsafe()
    {
        updateHeartBeat(HeartBeatState::forceNewerGenerationUnsafe);
    }

    @VisibleForTesting
    public void forceHighestPossibleVersionUnsafe()
    {
        updateHeartBeat(HeartBeatState::forceHighestPossibleVersionUnsafe);
    }

    void unsafeSetEmptyHeartBeatState()
    {
        updateHeartBeat(ignore -> HeartBeatState.empty());
    }

    private void updateHeartBeat(Function<HeartBeatState, HeartBeatState> fn)
    {
        HeartBeatState previous = null;
        HeartBeatState update = null;
        while (true)
        {
            View view = ref.get();
            if (previous == null || view.hbState != previous) // if this races with updating states then can avoid bumping versions
                update = fn.apply(view.hbState);
            if (ref.compareAndSet(view, new View(update, view.applicationState)))
                return;
            previous = view.hbState;
        }
    }

    public VersionedValue getApplicationState(ApplicationState key)
    {
        return ref.get().applicationState.get(key);
    }

    public boolean containsApplicationState(ApplicationState key)
    {
        return ref.get().applicationState.containsKey(key);
    }

    public Set<Map.Entry<ApplicationState, VersionedValue>> states()
    {
        return ref.get().applicationState.entrySet();
    }

    public void addApplicationState(ApplicationState key, VersionedValue value)
    {
        addApplicationStates(Collections.singletonMap(key, value));
    }

    public void addApplicationStates(Map<ApplicationState, VersionedValue> values)
    {
        addApplicationStates(values.entrySet());
    }

    public synchronized void addApplicationStates(Set<Map.Entry<ApplicationState, VersionedValue>> values)
    {
        addApplicationStates(values, null);
    }

    public void addApplicationStates(Set<Map.Entry<ApplicationState, VersionedValue>> values, @Nullable HeartBeatState hbState)
    {
        while (true)
        {
            View view = this.ref.get();
            Map<ApplicationState, VersionedValue> orig = view.applicationState;
            Map<ApplicationState, VersionedValue> copy = new EnumMap<>(orig);

            for (Map.Entry<ApplicationState, VersionedValue> value : values)
                copy.put(value.getKey(), value.getValue());

            if (this.ref.compareAndSet(view, new View(hbState == null ? view.hbState : hbState, copy)))
            {

                EnumMap<ApplicationState, VersionedValue> diff = new EnumMap<>(copy);
                for (Map.Entry<ApplicationState, VersionedValue> entry : copy.entrySet())
                {
                    if (Objects.equals(entry.getValue(), orig.get(entry.getKey())))
                        diff.remove(entry.getKey());
                }
                update(diff.entrySet());
                return;
            }
        }
    }

    void removeMajorVersion3LegacyApplicationStates()
    {
        while (hasLegacyFields())
        {
            View view = ref.get();
            Map<ApplicationState, VersionedValue> orig = view.applicationState;
            Map<ApplicationState, VersionedValue> updatedStates = filterMajorVersion3LegacyApplicationStates(orig);
            // avoid updating if no state is removed
            if (orig.size() == updatedStates.size()
                || ref.compareAndSet(view, new View(view.hbState, updatedStates)))
                return;
        }
    }

    private boolean hasLegacyFields()
    {
        Set<ApplicationState> statesPresent = ref.get().applicationState.keySet();
        if (statesPresent.isEmpty())
            return false;
        return (statesPresent.contains(ApplicationState.STATUS) && statesPresent.contains(ApplicationState.STATUS_WITH_PORT))
               || (statesPresent.contains(ApplicationState.INTERNAL_IP) && statesPresent.contains(ApplicationState.INTERNAL_ADDRESS_AND_PORT))
               || (statesPresent.contains(ApplicationState.RPC_ADDRESS) && statesPresent.contains(ApplicationState.NATIVE_ADDRESS_AND_PORT));
    }

    private static Map<ApplicationState, VersionedValue> filterMajorVersion3LegacyApplicationStates(Map<ApplicationState, VersionedValue> states)
    {
        return states.entrySet().stream().filter(entry -> {
            // Filter out pre-4.0 versions of data for more complete 4.0 versions
            switch (entry.getKey())
            {
                case INTERNAL_IP:
                    return !states.containsKey(ApplicationState.INTERNAL_ADDRESS_AND_PORT);
                case STATUS:
                    return !states.containsKey(ApplicationState.STATUS_WITH_PORT);
                case RPC_ADDRESS:
                    return !states.containsKey(ApplicationState.NATIVE_ADDRESS_AND_PORT);
                default:
                    return true;
            }
        }).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /* getters and setters */

    /**
     * @return System.nanoTime() when state was updated last time.
     */
    public long getUpdateTimestamp()
    {
        return updateTimestamp;
    }

    void updateTimestamp()
    {
        updateTimestamp = nanoTime();
    }

    @VisibleForTesting
    public void unsafeSetUpdateTimestamp(long value)
    {
        updateTimestamp = value;
    }

    public boolean isAlive()
    {
        return isAlive;
    }

    @VisibleForTesting
    public void markAlive()
    {
        isAlive = true;
    }

    @VisibleForTesting
    public void markDead()
    {
        isAlive = false;
    }

    public boolean isStateEmpty()
    {
        return ref.get().applicationState.isEmpty();
    }

    /**
     * @return true if {@link HeartBeatState#isEmpty()} is true and no STATUS application state exists
     */
    public boolean isEmptyWithoutStatus()
    {
        View view = ref.get();
        Map<ApplicationState, VersionedValue> state = view.applicationState;
        boolean hasStatus = state.containsKey(ApplicationState.STATUS_WITH_PORT) || state.containsKey(ApplicationState.STATUS);
        return view.hbState.isEmpty() && !hasStatus
               // In the very specific case where hbState.isEmpty and STATUS is missing, this is known to be safe to "fake"
               // the data, as this happens when the gossip state isn't coming from the node but instead from a peer who
               // restarted and is missing the node's state.
               //
               // When hbState is not empty, then the node gossiped an empty STATUS; this happens during bootstrap, and it's not
               // possible to tell if this is ok or not (we can't really tell if the node is dead or having networking issues).
               // For these cases allow an external actor to verify and inform Cassandra that it is safe - this is done by
               // updating the LOOSE_DEF_OF_EMPTY_ENABLED field.
               || (LOOSE_DEF_OF_EMPTY_ENABLED && !hasStatus);
    }

    public boolean isRpcReady()
    {
        VersionedValue rpcState = getApplicationState(ApplicationState.RPC_READY);
        return rpcState != null && Boolean.parseBoolean(rpcState.value);
    }

    public boolean isNormalState()
    {
        return getStatus().equals(VersionedValue.STATUS_NORMAL);
    }

    public String getStatus()
    {
        VersionedValue status = getApplicationState(ApplicationState.STATUS_WITH_PORT);
        if (status == null)
        {
            status = getApplicationState(ApplicationState.STATUS);
        }
        if (status == null)
        {
            return "";
        }

        String[] pieces = status.value.split(VersionedValue.DELIMITER_STR, -1);
        assert (pieces.length > 0);
        return pieces[0];
    }

    @Nullable
    public UUID getSchemaVersion()
    {
        VersionedValue applicationState = getApplicationState(SCHEMA);
        return applicationState != null
               ? UUID.fromString(applicationState.value)
               : null;
    }

    @Nullable
    public Collection<Token> getTokens(IPartitioner partitioner)
    {
        VersionedValue value = getApplicationState(TOKENS);
        return value != null ? getTokens(partitioner, value) : null;
    }

    @Nonnull
    private static Collection<Token> getTokens(IPartitioner partitioner, @Nonnull VersionedValue value)
    {
        try
        {
            return TokenSerializer.deserialize(partitioner, new DataInputStream(new ByteArrayInputStream(value.toBytes())));
        }
        catch (IOException e)
        {
            throw Throwables.unchecked(e);
        }
    }

    private static ThrowingConsumer<NodeInfo<?>, UnknownHostException> updateNodeInfo(ApplicationState state, VersionedValue value)
    {
        switch (state)
        {
            case TOKENS:
                return info -> info.setTokens(getTokens(DatabaseDescriptor.getPartitioner(), value));
            case HOST_ID:
                return info -> info.setHostId(UUID.fromString(value.value));
            case RELEASE_VERSION:
                return info -> info.setReleaseVersion(new CassandraVersion(value.value));
            case DC:
                return info -> info.setDataCenter(value.value);
            case RACK:
                return info -> info.setRack(value.value);
            case SCHEMA:
                return info -> info.setSchemaVersion(UUID.fromString(value.value));
            case INTERNAL_IP:
                return info -> {
                    if (info instanceof LocalInfo)
                        ((LocalInfo) info).setListenAddressOnly(InetAddress.getByName(value.value), FBUtilities.getLocalAddressAndPort().getPort());
                };
            case INTERNAL_ADDRESS_AND_PORT:
                return info -> {
                    if (info instanceof LocalInfo)
                        ((LocalInfo) info).setListenAddressAndPort(InetAddressAndPort.getByName(value.value));
                };
            case RPC_ADDRESS:
                return info -> info.setNativeTransportAddressOnly(InetAddress.getByName(value.value), DatabaseDescriptor.getNativeTransportPort());
            case NATIVE_ADDRESS_AND_PORT:
                return info -> info.setNativeTransportAddressAndPort(InetAddressAndPort.getByName(value.value));
            default:
                return null;
        }
    }

    public String toString()
    {
        View view = ref.get();
        return "EndpointState: HeartBeatState = " + view.hbState + ", AppStateMap = " + view.applicationState;
    }

    public boolean isSupersededBy(EndpointState that)
    {
        int thisGeneration = this.getHeartBeatState().getGeneration();
        int thatGeneration = that.getHeartBeatState().getGeneration();

        if (thatGeneration > thisGeneration)
            return true;

        if (thisGeneration > thatGeneration)
            return false;

        return Gossiper.getMaxEndpointStateVersion(that) > Gossiper.getMaxEndpointStateVersion(this);
    }

    @VisibleForTesting // delegates package-protected static access for tests to EndpointStateSerializer.filterValue
    static VersionedValue serializerFilterValue(ApplicationState state, VersionedValue value, int version)
    {
        return EndpointStateSerializer.filterValue(state, value, version);
    }
}

class EndpointStateSerializer implements IVersionedSerializer<EndpointState>
{
    private static final Logger logger = LoggerFactory.getLogger(EndpointStateSerializer.class);

    public void serialize(EndpointState epState, DataOutputPlus out, int version) throws IOException
    {
        /* serialize the HeartBeatState */
        HeartBeatState hbState = epState.getHeartBeatState();
        HeartBeatState.serializer.serialize(hbState, out, version);

        /* serialize the map of ApplicationState objects */
        Set<Map.Entry<ApplicationState, VersionedValue>> states = filterOutgoingStates(epState.states(), version);
        out.writeInt(states.size());
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            out.writeInt(onWire(state.getKey(), version).ordinal());
            VersionedValue.serializer.serialize(state.getValue(), out, version);
        }
    }

    public EndpointState deserialize(DataInputPlus in, int version) throws IOException
    {
        HeartBeatState hbState = HeartBeatState.serializer.deserialize(in, version);

        int appStateSize = in.readInt();
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (int i = 0; i < appStateSize; ++i)
        {
            int key = in.readInt();
            VersionedValue value = VersionedValue.serializer.deserialize(in, version);
            states.put(onWire(Gossiper.STATES[key], version), value);
        }

        return new EndpointState(hbState, filterIncomingStates(states, version));
    }

    public long serializedSize(EndpointState epState, int version)
    {
        long size = HeartBeatState.serializer.serializedSize(epState.getHeartBeatState(), version);
        Set<Map.Entry<ApplicationState, VersionedValue>> states = filterOutgoingStates(epState.states(), version);
        size += TypeSizes.sizeof(states.size());
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            size += TypeSizes.sizeof(state.getKey().ordinal());
            size += VersionedValue.serializer.serializedSize(state.getValue(), version);
        }
        return size;
    }

    /**
     * DataStax 4.0 ({@link MessagingService#VERSION_DS_10} to {@link MessagingService#VERSION_DS_12}) has
     * {@link ApplicationState#DISK_USAGE} and {@link ApplicationState#SSTABLE_VERSIONS} in the opposite order, so the
     * two are swapped both ways for its nodes.
     */
    private static ApplicationState onWire(ApplicationState state, int version)
    {
        if (!MessagingService.isDataStax40(version))
            return state;
        switch (state)
        {
            case DISK_USAGE:
                return ApplicationState.SSTABLE_VERSIONS;
            case SSTABLE_VERSIONS:
                return ApplicationState.DISK_USAGE;
            default:
                return state;
        }
    }

    @VisibleForTesting
    static VersionedValue filterValue(ApplicationState state, VersionedValue value, int version)
    {
        // CC versions come with a sha suffix that C* 3.x nodes cannot parse
        return version < MessagingService.VERSION_40 && ApplicationState.RELEASE_VERSION == state
                ? VersionedValue.unsafeMakeVersionedValue(value.value.replaceFirst("-[0-9a-f]{7,40}$", ""), value.version)
                : value;
    }

    @VisibleForTesting
    static Set<Map.Entry<ApplicationState, VersionedValue>> filterOutgoingStates(Set<Map.Entry<ApplicationState, VersionedValue>> states, int version)
    {
        if (version < MessagingService.VERSION_40)
        {
            Set<Map.Entry<ApplicationState, VersionedValue>> filteredStates = new HashSet<>();
            for (Map.Entry<ApplicationState, VersionedValue> state : states)
                filteredStates.addAll(filterOutgoingState(state, version).entrySet());
            return filteredStates;
        }
        if (version < MessagingService.VERSION_DS_20)
            return withLegacyIndexStatus(states);
        return states;
    }

    /**
     * Peers older than {@link MessagingService#VERSION_DS_20} (HCD 1.2) can only parse the legacy index status
     * format ("keyspace.index" -> status name), so the compact format is rewritten for them. The version of the
     * value is kept: both formats carry the same statuses, so whichever reaches a node first is equally valid.
     * <p>
     * This includes {@link MessagingService#VERSION_40} and {@link MessagingService#VERSION_50}: the latter is also
     * used by Apache Cassandra 5.0.3+, which parses the compact format, but it has the same value as the HCD 1.2
     * VERSION_41, which HCD 1.2 nodes use when their current messaging version is lowered with
     * {@code -Dds.current_messaging_version}. The legacy format is
     * understood by every version that knows INDEX_STATUS, so it is the safe choice when the peer is ambiguous.
     */
    private static Set<Map.Entry<ApplicationState, VersionedValue>> withLegacyIndexStatus(Set<Map.Entry<ApplicationState, VersionedValue>> states)
    {
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            if (state.getKey() != ApplicationState.INDEX_STATUS)
                continue;

            // there is at most one INDEX_STATUS entry, so we are done whether or not it needs rewriting
            VersionedValue vv = state.getValue();
            String legacy = IndexStatusFormat.toLegacySerializedFormat(vv.value);
            if (legacy.equals(vv.value))
                return states;

            Set<Map.Entry<ApplicationState, VersionedValue>> filteredStates = new HashSet<>(states);
            filteredStates.remove(state);
            filteredStates.add(new AbstractMap.SimpleImmutableEntry<>(ApplicationState.INDEX_STATUS,
                                                                      VersionedValue.unsafeMakeVersionedValue(legacy, vv.version)));
            return filteredStates;
        }
        return states;
    }

    private static Map<ApplicationState, VersionedValue> filterOutgoingState(Map.Entry<ApplicationState, VersionedValue> state, int version)
    {
        assert version < MessagingService.VERSION_40;
        VersionedValue vv = state.getValue();
        if (logger.isTraceEnabled())
            logger.trace("Fetching the key from state {}({}) with value of {}", state.getKey(), state.getKey().ordinal(), vv);
        String[] values;
        switch (state.getKey())
        {
            case INTERNAL_ADDRESS_AND_PORT:
                values = splitAddressAndPort(vv);
                if (values.length > 1)
                    return Map.of(ApplicationState.values()[7], VersionedValue.unsafeMakeVersionedValue(values[0], vv.version),
                                  ApplicationState.values()[17], VersionedValue.unsafeMakeVersionedValue(values[1], vv.version));
                else
                    return Map.of(ApplicationState.values()[17], VersionedValue.unsafeMakeVersionedValue(vv.value, vv.version));
            case NATIVE_ADDRESS_AND_PORT:
                values = splitAddressAndPort(vv);
                if (values.length > 1)
                    return Map.of(ApplicationState.values()[15], VersionedValue.unsafeMakeVersionedValue(values[1], vv.version));
                else
                    return Map.of(ApplicationState.values()[15], VersionedValue.unsafeMakeVersionedValue(vv.value, vv.version));
            case STATUS_WITH_PORT:
                values = splitStatusAndPort(vv);
                if (values.length > 1)
                    return Map.of(ApplicationState.values()[0], VersionedValue.unsafeMakeVersionedValue(values[0], vv.version));
                else
                    return Map.of(ApplicationState.values()[0], VersionedValue.unsafeMakeVersionedValue(vv.value, vv.version));
            case DISK_USAGE:
                return Map.of(ApplicationState.values()[21], state.getValue());
            case SSTABLE_VERSIONS:
                return Map.of();
            case INDEX_STATUS:
                return Map.of();
            case RELEASE_VERSION:
                return Map.of(ApplicationState.RELEASE_VERSION, filterValue(state.getKey(), vv, version));
            default:
                return Map.of(state.getKey(), state.getValue());
        }
    }

    private static String[] splitStatusAndPort(VersionedValue vv)
    {
        return vv.value.split("[:,]");
    }

    private static String[] splitAddressAndPort(VersionedValue vv)
    {
        return vv.value.split(":");
    }

    @VisibleForTesting
    static Map<ApplicationState, VersionedValue> filterIncomingStates(Map<ApplicationState, VersionedValue> states, int version)
    {
        if (version < MessagingService.VERSION_40)
        {
            Map<ApplicationState, VersionedValue> filteredStates = new EnumMap<>(ApplicationState.class);
            for (Map.Entry<ApplicationState, VersionedValue> state : states.entrySet())
            {
                VersionedValue vv = state.getValue();
                if (logger.isTraceEnabled())
                    logger.trace("Storing the key to state {}({}) with value of {}", state.getKey(), state.getKey().ordinal(), vv);
                switch (state.getKey().ordinal())
                {
                    case 15:
                        filteredStates.put(ApplicationState.NATIVE_ADDRESS_AND_PORT, vv);
                        break;
                    case 16:
                        break;
                    case 17:
                        filteredStates.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, vv);
                        break;
                    case 18:
                    case 19:
                    case 20:
                        break;
                    case 21:
                        filteredStates.put(ApplicationState.DISK_USAGE, vv);
                        break;
                    default:
                        filteredStates.put(state.getKey(), vv);
                }
            }
            return filteredStates;
        }
        return states;
    }
}
