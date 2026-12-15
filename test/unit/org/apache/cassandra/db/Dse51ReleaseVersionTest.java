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

package org.apache.cassandra.db;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.nodes.LocalInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * DSE 5.1.51 parses the {@code release_version} of {@code system.local} at its start, as the version it upgrades from,
 * and does not start on one with a pre-release or build after a fourth number ({@code 5.0.7.0-b403a0a6069c}). In
 * {@code DSE_5_1} the node stores only the numbers of its release, and does not take them for a change of release at
 * its next start.
 */
public class Dse51ReleaseVersionTest extends CQLTester
{
    private static final String SUFFIXED = "5.0.7.0-b403a0a6069c";
    /** DSE 5.1.51's {@code CassandraVersion.pattern}, which it full-matches after removing a {@code -SNAPSHOT} */
    private static final Pattern DSE_51_VERSION = Pattern.compile("(\\d+)\\.(\\d+)(?:\\.(\\w+))?(\\-[.\\w]+)?" +
                                                                  "([.+][.\\w]+)?");

    private StorageCompatibilityMode modeBefore;
    private LocalInfo localBefore;
    private String previousReleaseBefore;

    @Before
    public void rememberState()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        localBefore = new NodesPersistence().loadLocal();
        previousReleaseBefore = FBUtilities.getPreviousReleaseVersionString();
    }

    @After
    public void restoreState()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        new NodesPersistence().saveLocal(localBefore);
        Nodes.local().update(info -> info.setReleaseVersion(SystemKeyspace.CURRENT_VERSION), true);
        FBUtilities.setPreviousReleaseVersionString(previousReleaseBefore);
        StorageService.instance.clearSnapshot(Collections.emptyMap(), null,
                                              SchemaConstants.LOCAL_SYSTEM_KEYSPACE_NAMES.toArray(new String[0]));
    }

    @Test
    public void systemLocalHoldsTheNumbersOfTheReleaseInDse51Only()
    {
        List<String> releases = List.of(SUFFIXED, "5.0.7.0-SNAPSHOT", "5.0.7.0-SNAPSHOT-b403a0a6069c", "5.0.7.0-rc1",
                                        "5.0.7.0");
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String release : releases)
            {
                String stored = stored(release);
                // the other modes store the release as CassandraVersion writes it
                assertThat(stored).as(mode + " " + release)
                                  .isEqualTo(mode.isDse51() ? "5.0.7.0" : new CassandraVersion(release).toString());
                if (mode.isDse51())
                    assertThat(isDse51Version(stored)).as(stored).isTrue();
            }
            assertThat(stored("5.0.7")).as(mode.name()).isEqualTo("5.0.7");
        }
        // what the other modes store, DSE 5.1.51 refuses
        assertThat(isDse51Version(SUFFIXED)).isFalse();
    }

    @Test
    public void theNumbersOfTheReleaseAreNoChangeInDse51Only()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String next : List.of(SUFFIXED, "5.0.7.0-SNAPSHOT"))
                assertThat(SystemKeyspace.isVersionChange("5.0.7.0", next)).as(mode + " " + next)
                                                                           .isEqualTo(!mode.isDse51());
            assertThat(SystemKeyspace.isVersionChange(SUFFIXED, SUFFIXED)).as(mode.name()).isFalse();
            assertThat(SystemKeyspace.isVersionChange(CassandraVersion.NULL_VERSION.toString(), SUFFIXED))
            .as(mode.name())
            .isFalse();
            assertThat(SystemKeyspace.isVersionChange("3.11.3.5151", SUFFIXED)).as(mode.name()).isTrue();
            assertThat(SystemKeyspace.isVersionChange("5.0.6.0", SUFFIXED)).as(mode.name()).isTrue();
        }
    }

    /** The start in DSE_5_1 takes no snapshot of the system keyspaces for the release it stored itself. */
    @Test
    public void theStartInDse51TakesNoSnapshotForTheStoredRelease() throws IOException
    {
        String stored = DseCompat.dse51StoredReleaseVersion(SystemKeyspace.CURRENT_VERSION);
        // a build of the release without a suffix (-Drelease) stores its whole release in every mode
        Assume.assumeFalse(stored.equals(FBUtilities.getReleaseVersionString()));
        Nodes.local().update(info -> info.setReleaseVersion(new CassandraVersion(stored)), true);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        SystemKeyspace.snapshotOnVersionChange();
        assertThat(upgradeSnapshots()).isEmpty();

        // another mode stores the whole release: these numbers are another one
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SystemKeyspace.snapshotOnVersionChange();
        assertThat(upgradeSnapshots()).isNotEmpty();
    }

    /** The snapshots of system.local taken for a change of release. */
    private static List<String> upgradeSnapshots()
    {
        return Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                       .getColumnFamilyStore(SystemKeyspace.LOCAL)
                       .listSnapshots()
                       .keySet()
                       .stream()
                       .filter(tag -> tag.contains("-upgrade-"))
                       .collect(Collectors.toList());
    }

    /** Whether DSE 5.1.51's {@code CassandraVersion} parses {@code version}. */
    private static boolean isDse51Version(String version)
    {
        Matcher matcher = DSE_51_VERSION.matcher(version.replaceFirst("-SNAPSHOT", ""));
        if (!matcher.matches())
            return false;
        for (int group = 1; group <= 3; group++)
        {
            if (matcher.group(group) != null && !matcher.group(group).matches("\\d+"))
                return false;
        }
        return true;
    }

    /** The {@code release_version} {@code system.local} holds after a save of {@code release}. */
    private static String stored(String release)
    {
        NodesPersistence persistence = new NodesPersistence();
        LocalInfo info = persistence.loadLocal();
        info.setReleaseVersion(new CassandraVersion(release));
        persistence.saveLocal(info);
        UntypedResultSet rows = QueryProcessor.executeInternal("SELECT release_version FROM system.local " +
                                                               "WHERE key = 'local'");
        return rows.one().getString("release_version");
    }
}
