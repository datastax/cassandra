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

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseCompatRefusalsCounters;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The operational guards of the DSE 6 upgrade: every guarded operation is refused with its text and counted while
 * the upgrade is in progress, and nothing changes without the mode and without DSE peers.
 */
public class Dse6UpgradeGuardsTest
{
    private static final String REASON = ": it is not available while the upgrade from DSE is in progress";
    private static final String REFUSED = "storage_compatibility_mode DSE_6_8 refuses ";
    private static final Config.PaxosVariant NON_LINEARIZABLE_V1 =
        Config.PaxosVariant.v1_without_linearizable_reads_or_rejected_writes;
    private static final Config.PaxosVariant[] V2_VARIANTS = {
        Config.PaxosVariant.v2,
        Config.PaxosVariant.v2_without_linearizable_reads,
        Config.PaxosVariant.v2_without_linearizable_reads_or_rejected_writes };
    private static final String BOOTSTRAP = "bootstrapping a new node";
    private static InetAddressAndPort dsePeer;
    private StorageCompatibilityMode storageModeBefore;
    private Config.PaxosVariant paxosVariantBefore;

    @BeforeClass
    public static void init() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        dsePeer = InetAddressAndPort.getByName("127.0.0.47:7000");
    }

    @Before
    public void setUp()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        paxosVariantBefore = Paxos.getPaxosVariant();
        DseCompatRefusalsCounters.clear();
    }

    @After
    public void tearDown()
    {
        dse6();
        MessagingService.instance().versions.reset(dsePeer);
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        Paxos.setPaxosVariant(paxosVariantBefore);
        DseCompatRefusalsCounters.clear();
    }

    private static void dse6()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    private static void withoutTheMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
    }

    @Test
    public void upgradeIsInProgressWithTheModeOrADsePeer()
    {
        withoutTheMode();
        assertThat(DseUpgradeGuards.upgradeInProgress()).isFalse();
        assertThat(DsePeers.knownDsePeers()).isEmpty();
        // versions of this software do not count
        MessagingService.instance().versions.set(dsePeer, MessagingService.VERSION_DS_20);
        assertThat(DseUpgradeGuards.upgradeInProgress()).isFalse();
        // without the mode, a DSE node gossiped by an upgraded peer (DSE's own NET_VERSION): the upgrade is in progress
        MessagingService.instance().versions.set(dsePeer, 1536);
        assertThat(DsePeers.knownDsePeers()).containsExactly(dsePeer);
        assertThat(DseUpgradeGuards.upgradeInProgress()).isTrue();
        assertThatThrownBy(() -> DseUpgradeGuards.refuseWhileUpgrading("decommission"))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("storage_compatibility_mode UPGRADING refuses decommission" + REASON);
        assertThatThrownBy(() -> DseUpgradeGuards.refuseAtStartupWhileUpgrading("bootstrapping a new node"))
        .isInstanceOf(ConfigurationException.class);
        // the schema freeze is a property of the mode only
        assertThat(DseUpgradeGuards.schemaChangesFrozen()).isFalse();
        MessagingService.instance().versions.set(dsePeer, MessagingService.VERSION_DS_20);
        assertThat(DseUpgradeGuards.upgradeInProgress()).isFalse();
        MessagingService.instance().versions.set(dsePeer, MessagingService.VERSION_3014);

        dse6();
        assertThat(DseUpgradeGuards.upgradeInProgress()).isTrue();
        assertThat(DsePeers.knownDsePeers()).containsExactly(dsePeer);
        MessagingService.instance().versions.set(dsePeer, MessagingService.VERSION_40);
        assertThat(DsePeers.knownDsePeers()).isEmpty();
        assertThat(DseUpgradeGuards.upgradeInProgress()).isTrue();
    }

    @Test
    public void refusalTextsAndCounters()
    {
        dse6();
        assertThatThrownBy(() -> DseUpgradeGuards.refuseWhileUpgrading("decommission"))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(REFUSED + "decommission" + REASON);
        assertThatThrownBy(() -> DseUpgradeGuards.refuseAtStartupWhileUpgrading("bootstrapping a new node"))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(REFUSED + "bootstrapping a new node" + REASON);
        assertThat(DseCompatRefusals.count("decommission")).isEqualTo(1);
        assertThat(DseCompatRefusals.count("bootstrapping a new node")).isEqualTo(1);
        assertThat(DseCompatRefusals.total()).isEqualTo(2);
    }

    @Test
    public void aBulkLoadIsRefusedWhileUpgrading()
    {
        dse6();
        assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD))
        .isEqualTo(REFUSED + "bulk load" + REASON);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.BULK_LOAD)).isEqualTo(1);

        // without the mode: refused only while a DSE peer is recorded
        withoutTheMode();
        assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD)).isNull();
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.BULK_LOAD)).isEqualTo(1);
        MessagingService.instance().versions.set(dsePeer, 1536);
        assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD))
        .isEqualTo("storage_compatibility_mode UPGRADING refuses bulk load" + REASON);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.BULK_LOAD)).isEqualTo(2);
    }

    @Test
    public void guardsAreInertInNoneMode()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                             StorageCompatibilityMode.UPGRADING })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            DseUpgradeGuards.refuseWhileUpgrading("decommission");
            DseUpgradeGuards.refuseAtStartupWhileUpgrading("bootstrapping a new node");
            DseUpgradeGuards.refuseRoleChange();
            assertThat(DseUpgradeGuards.schemaChangesFrozen()).as(mode.name()).isFalse();
        }
        assertThat(DseCompatRefusals.total()).isZero();
    }

    @Test
    public void storageServiceOperationsAreRefusedInDse6Mode()
    {
        dse6();
        StorageService ss = StorageService.instance;
        assertRefused("decommission", () -> ss.decommission(false));
        assertRefused("move", () -> ss.move("0"));
        assertRefused("removenode", () -> ss.removeNode(UUID.randomUUID().toString()));
        assertRefused("rebuild", () -> ss.rebuild(null));
        assertRefused("rebuild", () -> ss.rebuild(null, null, null, null));
        assertRefused("rebuild", () -> ss.rebuild(null, null, null, null, false));
        assertRefused("bootstrap resume", ss::resumeBootstrap);
        // a node that has not completed a bootstrap (started without gossip, for example)
        assertRefused("join", ss::joinRing);
        assertRefused("refresh", () -> ColumnFamilyStore.loadNewSSTables("system", "local"));
        assertRefused("repair", () -> ss.repairAsync("system", Collections.emptyMap()));
        assertRefused("import", Dse6UpgradeGuardsTest::importNewSSTables);
        assertThat(DseCompatRefusals.count("rebuild")).isEqualTo(3);
        assertThat(DseCompatRefusals.count("join")).isEqualTo(1);
        assertThat(DseCompatRefusals.total()).isEqualTo(11);
    }

    /** The DSE 5.1 mode guards the same operations and freezes the schema, from its start, with no peer yet. */
    @Test
    public void operationsAreRefusedInDse51Mode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        StorageService ss = StorageService.instance;
        String refused = "storage_compatibility_mode DSE_5_1 refuses ";
        assertThatThrownBy(() -> ss.decommission(false)).isInstanceOf(UnsupportedOperationException.class)
                                                        .hasMessage(refused + "decommission" + REASON);
        assertThatThrownBy(() -> ss.repairAsync("system", Collections.emptyMap()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(refused + "repair" + REASON);
        assertThat(DseUpgradeGuards.schemaChangesFrozen()).isTrue();
        assertThat(DseCompatRefusals.total()).isEqualTo(2);
    }

    @Test
    public void storageServiceOperationsAreNotGuardedInNoneMode()
    {
        withoutTheMode();
        assertStorageServiceOperationsNotGuarded();
    }

    private static void assertStorageServiceOperationsNotGuarded()
    {
        StorageService ss = StorageService.instance;
        // these fail for their usual reasons on a node that never joined a ring, or do nothing; never with the
        // guard's text
        assertNotGuarded(() -> ss.decommission(false));
        assertNotGuarded(() -> ss.move("0"));
        assertNotGuarded(() -> ss.removeNode(UUID.randomUUID().toString()));
        assertNotGuarded(() -> ss.rebuild(null, null, "1", null));
        assertNotGuarded(ss::resumeBootstrap);
        assertNotGuarded(ss::forceRemoveCompletion);
        assertNotGuarded(() -> ColumnFamilyStore.loadNewSSTables("system", "local"));
        assertNotGuarded(() -> ss.repairAsync("system", Collections.emptyMap()));
        assertNotGuarded(Dse6UpgradeGuardsTest::importNewSSTables);
        assertThat(DseCompatRefusals.total()).isZero();
    }

    @Test
    public void paxosVariantCannotChangeDuringTheUpgrade()
    {
        dse6();
        Paxos.setPaxosVariant(Config.PaxosVariant.v1);
        // DSE_6 accepts exactly v1 at startup, and so at run time: setting it again is not a change of the variant
        StorageProxy.instance.setPaxosVariant("v1");
        assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
        for (Config.PaxosVariant variant : V2_VARIANTS)
        {
            assertRefused("changing paxos_variant to " + variant,
                          () -> StorageProxy.instance.setPaxosVariant(variant.name()));
            assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
            assertThat(DseCompatRefusals.count("changing paxos_variant to " + variant)).isEqualTo(1);
        }
        // the other v1 variant is refused by the check of the mode itself, not counted
        assertThatThrownBy(() -> StorageProxy.instance.setPaxosVariant(NON_LINEARIZABLE_V1.name()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("storage_compatibility_mode DSE_6_8 requires paxos_variant v1, found " +
                                NON_LINEARIZABLE_V1);
        assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
        assertThat(DseCompatRefusals.total()).isEqualTo(3);

        // without the mode and without DSE peers, every variant is accepted
        withoutTheMode();
        for (Config.PaxosVariant variant : Config.PaxosVariant.values())
        {
            StorageProxy.instance.setPaxosVariant(variant.name());
            assertThat(Paxos.getPaxosVariant()).isEqualTo(variant);
        }
        assertThat(DseCompatRefusals.total()).isEqualTo(3);
    }

    @Test
    public void paxosVariantChangeWithoutTheModeButWithADsePeerRefusesOnlyV2()
    {
        withoutTheMode();
        Paxos.setPaxosVariant(Config.PaxosVariant.v1);
        MessagingService.instance().versions.set(dsePeer, 1536);
        assertThat(DseUpgradeGuards.upgradeInProgress()).isTrue();
        // without the mode both v1 variants are accepted
        StorageProxy.instance.setPaxosVariant("v1_without_linearizable_reads_or_rejected_writes");
        assertThat(Paxos.getPaxosVariant()).isEqualTo(NON_LINEARIZABLE_V1);
        StorageProxy.instance.setPaxosVariant("v1");
        assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
        for (Config.PaxosVariant variant : V2_VARIANTS)
        {
            assertThatThrownBy(() -> StorageProxy.instance.setPaxosVariant(variant.name()))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessage("storage_compatibility_mode UPGRADING refuses changing paxos_variant to " + variant + REASON);
            assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
            assertThat(DseCompatRefusals.count("changing paxos_variant to " + variant)).isEqualTo(1);
        }
        assertThat(DseCompatRefusals.total()).isEqualTo(3);
    }

    @Test
    public void schemaChangesAreFrozenInDse6ModeUnlessAllowed()
    {
        dse6();
        assertThat(DseUpgradeGuards.schemaChangesFrozen()).isTrue();
        assertThatThrownBy(DseUpgradeGuards::refuseSchemaChange)
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(REFUSED + "schema change" + REASON);
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(1);

        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            assertThat(DseUpgradeGuards.schemaChangesFrozen()).isFalse();
        }

        withoutTheMode();
        assertThat(DseUpgradeGuards.schemaChangesFrozen()).isFalse();
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.SCHEMA_CHANGE)).isEqualTo(1);
    }

    @Test
    public void aNewNodeIsRefusedWhenItsShadowRoundShowsDseNodes() throws Exception
    {
        withoutTheMode();
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.49:7000");
        Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
        states.put(upgraded, stateWithNetVersion(MessagingService.VERSION_DS_20));
        // a cluster of this software: nothing to refuse
        DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, "bootstrapping a new node");
        // a DSE node that left the ring (decommissioned or removed) stays in gossip for days: it does not count
        EndpointState left = stateWithNetVersion(1536);
        left.addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                 new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner())
                                 .left(Collections.singleton(DatabaseDescriptor.getPartitioner().getMinimumToken()),
                                       0L));
        states.put(InetAddressAndPort.getByName("127.0.0.52:7000"), left);
        DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, "bootstrapping a new node");
        // a NET_VERSION that is not a number is not interpreted
        Map<InetAddressAndPort, EndpointState> garbled = new HashMap<>();
        EndpointState notANumber = new EndpointState(new HeartBeatState(1, 1));
        notANumber.addApplicationState(ApplicationState.NET_VERSION,
                                       VersionedValue.unsafeMakeVersionedValue("not-a-version", 1));
        garbled.put(InetAddressAndPort.getByName("127.0.0.60:7000"), notANumber);
        DseUpgradeGuards.refuseJoinWithDsePeersInGossip(garbled, "bootstrapping a new node");
        // a DSE node as the upgraded peer gossips it, a 4.0 node, and one without NET_VERSION
        states.put(dsePeer, stateWithNetVersion(1024));
        states.put(InetAddressAndPort.getByName("127.0.0.50:7000"), new EndpointState(new HeartBeatState(1, 1)));
        states.put(InetAddressAndPort.getByName("127.0.0.51:7000"), stateWithNetVersion(MessagingService.VERSION_40));
        assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, "replacing a node"))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode UPGRADING refuses replacing a node" + REASON);
        // the text does not depend on the mode (a node in the mode is refused before its shadow round)
        dse6();
        assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, "replacing a node"))
        .hasMessage(REFUSED + "replacing a node" + REASON);
        // in the mode a node gossiping the dialect itself (HCD 1.2 at 11, the stand-in of the test harness) counts too
        InetAddressAndPort atTheDialect = InetAddressAndPort.getByName("127.0.0.58:7000");
        Map<InetAddressAndPort, EndpointState> dialectOnly = new HashMap<>();
        dialectOnly.put(atTheDialect, stateWithNetVersion(MessagingService.VERSION_3014));
        assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(dialectOnly, BOOTSTRAP))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("refuses bootstrapping a new node");
    }

    /**
     * A node of this software drained in the DSE 6 mode keeps gossiping the DSE version it sent its DSE peers until it
     * restarts: in any mode it does not count as a DSE node, as its release shows; the same version with a DSE 6
     * release, one that does not parse, or none, does.
     */
    @Test
    public void aDrainedNodeOfThisSoftwareDoesNotRefuseAJoin() throws Exception
    {
        InetAddressAndPort drained = InetAddressAndPort.getByName("127.0.0.61:7000");
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                                 StorageCompatibilityMode.UPGRADING,
                                                                                 StorageCompatibilityMode.DSE_6_8 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                EndpointState ours = stateWithNetVersion(1536);
                ours.addApplicationState(ApplicationState.RELEASE_VERSION,
                                         VersionedValue.unsafeMakeVersionedValue(FBUtilities.getReleaseVersionString(),
                                                                                 1));
                DseUpgradeGuards.refuseJoinWithDsePeersInGossip(Collections.singletonMap(drained, ours), BOOTSTRAP);

                EndpointState dse = stateWithNetVersion(1536);
                Map<InetAddressAndPort, EndpointState> gossip = Collections.singletonMap(drained, dse);
                assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(gossip, BOOTSTRAP))
                .as(mode.name())
                .isInstanceOf(ConfigurationException.class);
                for (String release : new String[]{ DseVersion.DSE_6_9_26.releaseVersion, "not a release" })
                {
                    dse.addApplicationState(ApplicationState.RELEASE_VERSION,
                                            VersionedValue.unsafeMakeVersionedValue(release, 1));
                    assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(gossip, BOOTSTRAP))
                    .as(mode.name() + ' ' + release)
                    .isInstanceOf(ConfigurationException.class);
                }
            }
        }
        finally
        {
            withoutTheMode();
        }
    }

    /**
     * Without the mode, only DSE's own {@code NET_VERSION} (256 or more) is that of a DSE peer: not 10 and 11 (a node
     * started with -Dds.current_messaging_version), Apache 4.0 and 5.0, HCD 1.x, this software or 168.
     */
    @Test
    public void guardsAreInertWithoutTheModeWithPeersBelowDseVersions() throws Exception
    {
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                                 StorageCompatibilityMode.UPGRADING })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                for (int version : new int[]{ MessagingService.VERSION_30, MessagingService.VERSION_3014,
                                              MessagingService.VERSION_40, MessagingService.VERSION_50,
                                              MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_11,
                                              MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_20,
                                              MessagingService.VERSION_DSE_68 })
                {
                    String as = mode + ", version " + version;
                    MessagingService.instance().versions.set(dsePeer, version);
                    Gossiper.instance.endpointStateMap.put(dsePeer, stateWithNetVersion(version));
                    assertThat(DsePeers.knownDsePeers()).as(as).isEmpty();
                    assertThat(DseUpgradeGuards.upgradeInProgress()).as(as).isFalse();
                    Map<InetAddressAndPort, EndpointState> states =
                        Collections.singletonMap(dsePeer, stateWithNetVersion(version));
                    DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, BOOTSTRAP);
                    DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, "replacing a node");
                    assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD)).as(as).isNull();
                    assertStorageServiceOperationsNotGuarded();
                }
            }
        }
        finally
        {
            Gossiper.instance.endpointStateMap.remove(dsePeer);
        }
    }

    @Test
    public void onlyADseNodeThatLeftTheRingIsNoLongerAPeer() throws Exception
    {
        VersionedValue.VersionedValueFactory factory =
            new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.53:7000");
        InetAddressAndPort removing = InetAddressAndPort.getByName("127.0.0.54:7000");
        InetAddressAndPort hibernating = InetAddressAndPort.getByName("127.0.0.55:7000");
        EndpointState removedState = stateWithNetVersion(1536);
        removedState.addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                         factory.removedNonlocal(UUID.randomUUID(), 0L));
        EndpointState removingState = stateWithNetVersion(1536);
        removingState.addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                          factory.removingNonlocal(UUID.randomUUID()));
        EndpointState hibernatingState = stateWithNetVersion(1536);
        hibernatingState.addApplicationState(ApplicationState.STATUS_WITH_PORT, factory.hibernate(true));
        try
        {
            // a new node: a removed DSE node does not hold it back, one whose removal is streaming or that is being
            // replaced (hibernating) does
            withoutTheMode();
            Map<InetAddressAndPort, EndpointState> states = new HashMap<>();
            states.put(removed, removedState);
            DseUpgradeGuards.refuseJoinWithDsePeersInGossip(states, BOOTSTRAP);
            Map<InetAddressAndPort, EndpointState> stillInTheRing = Map.of(removing, removingState,
                                                                           hibernating, hibernatingState);
            for (Map.Entry<InetAddressAndPort, EndpointState> counted : stillInTheRing.entrySet())
            {
                Map<InetAddressAndPort, EndpointState> withIt = new HashMap<>(states);
                withIt.put(counted.getKey(), counted.getValue());
                assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(withIt, BOOTSTRAP))
                .as(String.valueOf(counted.getKey()))
                .isInstanceOf(ConfigurationException.class);
            }

            // the DSE peers known, as nodetool compatstatus lists them: a removed DSE node is not one, also when its
            // version is recorded at the dialect
            dse6();
            Gossiper.instance.endpointStateMap.put(removed, removedState);
            Gossiper.instance.endpointStateMap.put(hibernating, hibernatingState);
            MessagingService.instance().versions.set(removed, MessagingService.VERSION_3014);
            assertThat(DsePeers.knownDsePeers()).containsExactly(hibernating);
            assertThat(MessagingService.instance().getDsePeers()).containsOnlyKeys(hibernating.getHostAddressAndPort());
        }
        finally
        {
            MessagingService.instance().versions.reset(removed);
            Gossiper.instance.endpointStateMap.remove(removed);
            Gossiper.instance.endpointStateMap.remove(hibernating);
        }
    }

    @Test
    public void aDseNodeKnownOnlyFromItsGossipStateIsKnown() throws Exception
    {
        // a DSE node whose version the storage service does not record (not a ring member yet, or hibernating) is a
        // DSE peer in every mode, and nodetool compatstatus lists it
        InetAddressAndPort inGossip = InetAddressAndPort.getByName("127.0.0.56:7000");
        InetAddressAndPort hcd = InetAddressAndPort.getByName("127.0.0.57:7000");
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        EndpointState selfBefore = null;
        try
        {
            Gossiper.instance.endpointStateMap.put(inGossip, stateWithNetVersion(1536));
            // HCD 1.2 at the dialect gossips 11: not a DSE version
            Gossiper.instance.endpointStateMap.put(hcd, stateWithNetVersion(MessagingService.VERSION_3014));
            // this node's own state is never a peer, whatever it carries
            selfBefore = Gossiper.instance.endpointStateMap.put(self, stateWithNetVersion(1536));
            withoutTheMode();
            assertThat(DsePeers.knownDsePeers()).containsExactly(inGossip);
            assertThat(MessagingService.instance().getDsePeers()).containsOnlyKeys(inGossip.getHostAddressAndPort());
            dse6();
            assertThat(DsePeers.knownDsePeers()).containsExactly(inGossip);
            assertThat(MessagingService.instance().getDsePeers()).containsOnlyKeys(inGossip.getHostAddressAndPort());
        }
        finally
        {
            Gossiper.instance.endpointStateMap.remove(inGossip);
            Gossiper.instance.endpointStateMap.remove(hcd);
            if (selfBefore == null)
                Gossiper.instance.endpointStateMap.remove(self);
            else
                Gossiper.instance.endpointStateMap.put(self, selfBefore);
        }
    }

    /** assassinate and removenode force stream nothing: allowed while upgrading, with a WARN, in every mode. */
    @Test
    public void assassinateAndForcedRemovalAreAllowedWithAWarning()
    {
        String warning = "assassinate of " + dsePeer + " during the DSE upgrade: nothing is streamed, so their " +
                         "ranges keep fewer replicas until a repair after the upgrade";
        withoutTheMode();
        assertThat(logged(() -> DseUpgradeGuards.warnIfUpgrading("assassinate", dsePeer), Level.WARN)).isEmpty();
        MessagingService.instance().versions.set(dsePeer, 1536);
        assertThat(loggedWarning(() -> DseUpgradeGuards.warnIfUpgrading("assassinate", dsePeer))).isEqualTo(warning);
        MessagingService.instance().versions.reset(dsePeer);
        dse6();
        assertThat(loggedWarning(() -> DseUpgradeGuards.warnIfUpgrading("assassinate", dsePeer))).isEqualTo(warning);
        // nothing to force: no WARN
        assertThat(logged(StorageService.instance::forceRemoveCompletion, Level.WARN)).isEmpty();
        assertThat(DseCompatRefusals.total()).isZero();
    }

    private static void importNewSSTables()
    {
        Keyspace.open("system").getColumnFamilyStore("local")
                .importNewSSTables(Collections.singleton("/nonexistent/dse6"),
                                   false, false, false, false, false, false);
    }

    private static EndpointState stateWithNetVersion(int version)
    {
        EndpointState state = new EndpointState(new HeartBeatState(1, 1));
        state.addApplicationState(ApplicationState.NET_VERSION,
                                  new VersionedValue.VersionedValueFactory(null).networkVersion(version));
        return state;
    }

    @Test
    public void resetLocalSchemaIsRefusedInDse6Mode()
    {
        dse6();
        assertRefused("resetlocalschema", StorageService.instance::resetLocalSchema);
        assertThat(DseCompatRefusals.count("resetlocalschema")).isEqualTo(1);
    }

    /** Runs {@code action} and returns the one message {@link DseUpgradeGuards} logged at WARN meanwhile. */
    private static String loggedWarning(Runnable action)
    {
        List<String> warnings = logged(action, Level.WARN);
        assertThat(warnings).hasSize(1);
        return warnings.get(0);
    }

    /** Runs {@code action} and returns the messages {@link DseUpgradeGuards} logged at {@code level} meanwhile. */
    private static List<String> logged(Runnable action, Level level)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(DseUpgradeGuards.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            action.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        return appender.list.stream()
                            .filter(e -> e.getLevel() == level)
                            .map(ILoggingEvent::getFormattedMessage)
                            .collect(Collectors.toList());
    }

    @Test
    public void aDsePeerSeededFromItsStoredReleaseIsKnown() throws Exception
    {
        dse6();
        InetAddressAndPort down = InetAddressAndPort.getByName("127.0.0.48:7000");
        MessagingService.instance().versions.assume(down, MessagingService.VERSION_3014);
        try
        {
            assertThat(DsePeers.knownDsePeers()).containsExactly(down);
        }
        finally
        {
            MessagingService.instance().versions.reset(down);
        }
    }

    private interface Operation
    {
        void run() throws Exception;
    }

    private static void assertRefused(String operation, Operation op)
    {
        assertThatThrownBy(op::run)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(REFUSED + operation + REASON);
    }

    private static void assertNotGuarded(Operation op)
    {
        Throwable t = catchThrowable(op::run);
        if (t != null)
            assertThat(t).hasMessageNotContaining(REASON);
    }
}
