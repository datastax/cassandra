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

import java.util.Map;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompatRefusals.Reason;
import org.apache.cassandra.utils.CassandraVersion;

/**
 * The facts about the internode protocol and releases of DataStax Enterprise that the DSE modes rely on.
 * <p>
 * DSE talks to a non-DSE peer in the pre-4.0 dialect of Cassandra 3.0.14, messaging version 11. Its own first
 * handshake message has {@code 0xFF} in the version byte and DSE's relative version (4 = 6.8.1+, 5 = 6.9.0–6.9.6,
 * 6 = 6.9.7+) in the top byte; a 4-byte second message of 256 or more is such a relative version shifted left by 8.
 * DSE 5.1 speaks the Apache Cassandra 3.11 dialect, messaging version 11, with no DSE flag in its handshake.
 * Recorded examples are under {@code test/data/dse-compat}.
 */
public final class DseCompat
{
    /** The messaging version DSE uses with non-DSE peers, and the only one this software speaks with DSE. */
    public static final int DSE_DIALECT = MessagingService.VERSION_3014;

    /** The value DSE puts in the "requested version" byte of its first handshake message. */
    public static final int DSE_VERSION_BYTE = 255;

    /** The lowest DSE relative messaging version accepted; there is no upper bound, for future DSE releases. */
    public static final int DSE_RELATIVE_MIN = 1;

    /** DSE 6.0, relative version 1: DSE 6's messaging versions are {@code relative << 8}. */
    public static final int DSE_60_VERSION = 1 << 8;
    /** DSE 6.0.3, relative version 2 (see {@link #DSE_60_VERSION}). */
    public static final int DSE_603_VERSION = 2 << 8;
    /** DSE 6.8.0, relative version 3 (see {@link #DSE_60_VERSION}). */
    public static final int DSE_68_VERSION = 3 << 8;
    /** DSE 6.8.1 and later 6.8 releases, relative version 4 (see {@link #DSE_60_VERSION}). */
    public static final int DSE_681_VERSION = 4 << 8;
    /** DSE 6.9.0 to 6.9.6, relative version 5 (see {@link #DSE_60_VERSION}). */
    public static final int DSE_69_VERSION = 5 << 8;
    /** DSE 6.9.7 and later, relative version 6 (see {@link #DSE_60_VERSION}). */
    public static final int DSE_697_VERSION = 6 << 8;

    /** The lowest DSE messaging version in a handshake or a gossiped {@code NET_VERSION}; see {@link #dialectFor}. */
    public static final int DSE_HANDSHAKE_MIN = DSE_60_VERSION;

    /** The lowest pre-4.0 version a peer may request; older versions are refused (Cassandra 3.0.0). */
    public static final int OLDEST_PRE40_VERSION = MessagingService.VERSION_30;

    /** The gossip {@code NET_VERSION} a node in the DSE 6 mode publishes: DSE parses it as Cassandra 4.0. */
    public static final int NET_VERSION_PUBLISHED = MessagingService.VERSION_40;

    /** The value of {@link CassandraRelevantProperties#STORAGE_COMPATIBILITY_MODE_DSE_VERSION} for no DSE version. */
    public static final String NO_DSE_VERSION = "none";

    /** The DSE version a node may gossip: below 6.8.2, which sends index range reads with a verb only DSE knows. */
    private static final String GOSSIPED_DSE_VERSION = "6.8.1";

    /** A {@code dse_version} of DSE 5.1 ({@link #isDse51DseVersion}). */
    private static final Pattern DSE51_DSE_VERSION = Pattern.compile("5\\.1\\.(0|[1-9]\\d?)");
    /** The DSE version the DSE 5.1 mode gossips: that of the DSE 5.1 nodes, which keeps their version gates. */
    private static final String DSE51_GOSSIPED_DSE_VERSION = "5.1.51";

    /** The {@code compatstatus} key of the refused reads of Thrift clients that DSE 5.1 nodes forward. */
    public static final String REFUSED_DSE51_THRIFT_READ = "Thrift read from a DSE 5.1 peer";

    /** The {@code compatstatus} key of the refused reads with DSE 5.1's row-level access control. */
    public static final String REFUSED_DSE51_RLAC_READ = "reads with row-level access control from DSE 5.1 peers";

    /** The {@code compatstatus} key of the refused repair messages of DSE 5.1 nodes. */
    public static final String REFUSED_DSE51_REPAIR_MESSAGE = "repair message from a DSE 5.1 peer";

    /** The payload of Cassandra 3.x's {@code REPAIR_MESSAGE}, which DSE 5.1 sends: refused when read. */
    static final IVersionedSerializer<Object> DSE51_REPAIR_SERIALIZER = new IVersionedSerializer<>()
    {
        public void serialize(Object t, DataOutputPlus out, int version)
        {
            throw new UnsupportedOperationException("_DSE51_REPAIR is never sent");
        }

        public Object deserialize(DataInputPlus in, int version)
        {
            String refusal = DseCompatRefusals.refuse(REFUSED_DSE51_REPAIR_MESSAGE, Reason.UPGRADE_IN_PROGRESS);
            throw new DseRefusedMessageException(refusal);
        }

        public long serializedSize(Object t, int version)
        {
            throw new UnsupportedOperationException("_DSE51_REPAIR is never sent");
        }
    };

    private DseCompat()
    {
    }

    /**
     * In a DSE mode, adds the {@code DSE_GOSSIP_STATE} this node gossips, at the ordinal of {@code X_11_PADDING},
     * unless the gossiped DSE version is {@link #NO_DSE_VERSION}.
     */
    public static void addDseState(Map<ApplicationState, VersionedValue> appStates,
                                   VersionedValue.VersionedValueFactory valueFactory)
    {
        if (!enabled())
            return;
        String dseVersion = gossipedDseVersion();
        if (dseVersion != null)
            appStates.put(ApplicationState.X_11_PADDING, valueFactory.dseState(dseVersion));
    }

    /**
     * The DSE version to gossip to DSE nodes, from
     * {@link CassandraRelevantProperties#STORAGE_COMPATIBILITY_MODE_DSE_VERSION}, or null for {@link #NO_DSE_VERSION};
     * always {@link #DSE51_GOSSIPED_DSE_VERSION} in the DSE 5.1 mode, which refuses the property.
     * @throws ConfigurationException if the property is not none or such a version, or is set in DSE_5_1
     */
    @Nullable
    public static String gossipedDseVersion()
    {
        String key = CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_VERSION.getKey();
        if (isDse51())
        {
            if (CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_VERSION.isPresent())
                throw new ConfigurationException(String.format("storage_compatibility_mode DSE_5_1 gossips the DSE " +
                                                               "version %s: remove %s",
                                                               DSE51_GOSSIPED_DSE_VERSION, key));
            return DSE51_GOSSIPED_DSE_VERSION;
        }
        String configured = CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_VERSION.getString();
        if (NO_DSE_VERSION.equals(configured))
            return null;
        if (!GOSSIPED_DSE_VERSION.equals(configured))
            throw new ConfigurationException(String.format("%s is '%s': it must be '%s' or '%s'",
                                                           key, configured, GOSSIPED_DSE_VERSION, NO_DSE_VERSION));
        return configured;
    }

    /**
     * True while the node runs in a DSE mode, {@code DSE_6_8}, {@code DSE_6_9} or {@code DSE_5_1}, and so accepts DSE
     * peers: the guard of every DSE-specific code path; what only DSE 6 needs is guarded by {@link #isDse6()}. Never
     * for tools and clients, which run with the storage mode {@code NONE}; for what they write see
     * {@link #writesForDse()}.
     */
    public static boolean enabled()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode().isDse();
    }

    /** True while the node runs in {@code storage_compatibility_mode} {@code DSE_6_8} or {@code DSE_6_9}. */
    public static boolean isDse6()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode().isDse6();
    }

    /** True while the node runs in {@code storage_compatibility_mode} {@code DSE_5_1}; never for tools and clients. */
    public static boolean isDse51()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode().isDse51();
    }

    /**
     * True when the files written must stay readable by DSE 6 after a rollback: {@code storage_compatibility_mode}
     * {@code DSE_6_8} or {@code DSE_6_9}, for the node and for tools and clients, which run with the storage mode
     * {@code NONE} but write what the node writes
     * ({@link DatabaseDescriptor#getConfiguredStorageCompatibilityMode()}).
     */
    public static boolean writesForDse6()
    {
        return DatabaseDescriptor.getConfiguredStorageCompatibilityMode().isDse6();
    }

    /** As {@link #writesForDse6()}, for DSE 6 or DSE 5.1: the files written stay readable by the configured release. */
    public static boolean writesForDse()
    {
        return DatabaseDescriptor.getConfiguredStorageCompatibilityMode().isDse();
    }

    /** As {@link #writesForDse6()}, for DSE 5.1: {@code storage_compatibility_mode} {@code DSE_5_1}. */
    public static boolean writesForDse51()
    {
        return DatabaseDescriptor.getConfiguredStorageCompatibilityMode().isDse51();
    }

    /** True for the first handshake message DSE sends to a peer whose version it does not know yet. */
    public static boolean isDseFlaggedInitiate(int requestedVersion, int minVersion, int maxVersion)
    {
        return requestedVersion == DSE_VERSION_BYTE && minVersion == 0 && maxVersion >= DSE_RELATIVE_MIN;
    }

    /**
     * True for a plain pre-4.0 first handshake message: a requested version up to 4.0 and no accepted range. DSE sends
     * one at 12 once it has stored {@code OSS_40} for the peer (from a gossip {@code NET_VERSION} of
     * {@link #NET_VERSION_PUBLISHED}); a 4.0-style message always carries a maximum of 12 or more, so there is no
     * ambiguity.
     */
    public static boolean isPre40Initiate(int requestedVersion, int minVersion, int maxVersion)
    {
        return requestedVersion <= MessagingService.VERSION_40 && minVersion == 0 && maxVersion == 0;
    }

    /**
     * Maps a DSE messaging version (256 or more), from the second handshake message or the gossip {@code NET_VERSION}
     * of a DSE peer, to the dialect; other values are returned as they are.
     */
    public static int dialectFor(int version)
    {
        return version >= DSE_HANDSHAKE_MIN ? DSE_DIALECT : version;
    }

    /**
     * True for a DSE messaging version as DSE writes it in a handshake: a multiple of 256 from 256 to {@code 255 << 8}.
     * Other values of 256 or more still map to the dialect but identify no DSE node.
     */
    static boolean isDseHandshakeVersion(int version)
    {
        return version >= DSE_HANDSHAKE_MIN && version <= 255 << 8 && (version & 0xFF) == 0;
    }

    /**
     * True when a payload serializer must use the pre-4.0 layout: a messaging version below 4.0 in a DSE mode. With
     * the mode off such a version keeps its former layout byte for byte.
     */
    public static boolean isPre40Layout(int version)
    {
        return version < MessagingService.VERSION_40 && enabled();
    }

    /**
     * Refuses the pre-4.0 message codec when the mode is off, with an {@link AssertionError} whether or not assertions
     * are enabled: outside the mode no peer speaks it.
     */
    public static void checkPre40Layout(int version)
    {
        if (!enabled())
            throw new AssertionError("pre-4.0 serialization version " + version);
    }

    /**
     * The messaging version to decode bytes stored in {@code system.paxos} or {@code system.batches} next to their
     * messaging version: DSE 6's mapped to the layout DSE wrote (6.0 and 6.0.3 at 4.0), DSE 5.1's 10 and 11 at 4.0
     * in {@code DSE_5_1}, where they would take the pre-4.0 layout ({@link #isPre40Layout}); this software's, and 10
     * and 11 in every other mode, as they are: the DSE 6 mode keeps its pre-4.0 path for them, outside the DSE modes
     * they take the layout of 4.0.
     * @throws IllegalArgumentException for a version of 256 or more that is none of DSE 6's
     */
    public static int storedDecodingVersion(int storedVersion)
    {
        // DSE 5.1 stores at 10 or 11 in the 3.0 layout, which decodes at 4.0
        boolean dse51 = storedVersion == MessagingService.VERSION_30 || storedVersion == MessagingService.VERSION_3014;
        if (dse51 && isDse51())
            return MessagingService.VERSION_40;
        if (storedVersion < DSE_60_VERSION)
            return storedVersion;

        switch (storedVersion)
        {
            case DSE_60_VERSION:
            case DSE_603_VERSION:
                return MessagingService.VERSION_40;
            case DSE_68_VERSION:
            case DSE_681_VERSION:
            case DSE_69_VERSION:
            case DSE_697_VERSION:
                return MessagingService.VERSION_DSE_68;
            default:
                throw new IllegalArgumentException("Not a DSE 6 messaging version: " + storedVersion);
        }
    }

    /** Counts a Thrift read forwarded by a DSE 5.1 peer and returns its refusal; {@code found} is its Thrift part. */
    public static DseRefusedMessageException refuseDse51ThriftRead(String found)
    {
        String refusal = DseCompatRefusals.refuse(REFUSED_DSE51_THRIFT_READ, Reason.THRIFT, found);
        return new DseRefusedMessageException(refusal);
    }

    /** Refuses a read carrying a user expression from a DSE 5.1 node, its row-level access control: never served. */
    public static DseRefusedMessageException refuseDse51RlacRead()
    {
        return new DseRefusedMessageException(DseCompatRefusals.refuse(REFUSED_DSE51_RLAC_READ, Reason.NOT_ENFORCED));
    }

    /** The {@code compatstatus} refusal reason of a request whose verb does not exist in the pre-4.0 dialect. */
    public static String refusedVerb(Verb verb)
    {
        return "verb " + verb + " to a DSE peer";
    }

    /**
     * True for the release a DSE 6 node reports: {@code 4.0.0.<build>}, e.g. {@code 4.0.0.6865} for 6.8.65. Apache
     * Cassandra 4.0.0 reports three components, HCD 1.2 {@code 4.0.11.x}.
     */
    public static boolean isDse6ReleaseVersion(@Nullable CassandraVersion version)
    {
        return version != null && version.major == 4 && version.minor == 0 && version.patch == 0 && version.hotfix >= 0;
    }

    /** True for a release DSE of the mode stores: DSE 6's in the DSE 6 mode, DSE 5.1's else. */
    static boolean isDseReleaseVersion(@Nullable CassandraVersion version)
    {
        return isDse6() ? isDse6ReleaseVersion(version) : isDse51ReleaseVersion(version);
    }

    /**
     * True for the release a DSE 5.1 node reports: {@code 3.11.3.<build>}, e.g. {@code 3.11.3.5151} for 5.1.51. Apache
     * Cassandra 3.11 reports three components.
     */
    static boolean isDse51ReleaseVersion(@Nullable CassandraVersion version)
    {
        return version != null && version.major == 3 && version.minor == 11 && version.patch == 3
               && version.hotfix >= 0;
    }

    /**
     * The release {@code system.local} records in {@code DSE_5_1}: only the numbers of {@code version}. DSE 5.1 parses
     * it at its start after a rollback, as the version it upgrades from, and its {@code CassandraVersion} refuses a
     * pre-release or build after a fourth number, such as a build suffix {@code -<sha>}.
     */
    public static String dse51StoredReleaseVersion(CassandraVersion version)
    {
        return version.major + "." + version.minor + "." + version.patch +
               (version.hotfix < 0 ? "" : "." + version.hotfix);
    }

    /** True for a {@code dse_version} of DSE 5.1, {@code 5.1.<patch>}, as DSE 5.1 gossips it ({@code 5.1.51}). */
    static boolean isDse51DseVersion(@Nullable String dseVersion)
    {
        return dseVersion != null && DSE51_DSE_VERSION.matcher(dseVersion).matches();
    }

    /**
     * The {@code {minor, patch}} of a DSE 6 release, read from its build number {@code 6<minor><patch>} of 3 or 4
     * digits ({@code 4.0.0.697} is 6.9.7), or null for any other release or build number.
     */
    @Nullable
    public static int[] dse6MinorAndPatch(@Nullable CassandraVersion release)
    {
        if (!isDse6ReleaseVersion(release))
            return null;
        String build = Integer.toString(release.hotfix);
        if ((build.length() != 3 && build.length() != 4) || build.charAt(0) != '6')
            return null;
        return new int[]{ build.charAt(1) - '0', Integer.parseInt(build.substring(2)) };
    }
}
