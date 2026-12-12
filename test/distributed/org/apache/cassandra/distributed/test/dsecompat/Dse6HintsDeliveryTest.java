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

package org.apache.cassandra.distributed.test.dsecompat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;

import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node upgraded in place finds a hints file DataStax Enterprise 6 wrote for a peer that is still DSE (the HCD 1.2
 * stand-in at messaging version 11; HCD 1.2 writes hints files in its own format, so the file is the 6.8.65 fixture
 * written for the peer's host id, with its hints created now so that they are live). In the DSE 6 mode the file is
 * dispatched as it is: its hints reach the peer at 11, which applies them, and the file and its companions are
 * deleted once delivered; while the hints do not reach the peer, the file stays as DSE wrote it. One test has the
 * file with the {@code .crc32} and {@code -Statistics.hints} DSE writes when it closes a file, the other without
 * them, as DSE leaves a file it was still writing when it stopped. The in-JVM nodes run without gossip, so the
 * dispatch is started by reflection ({@link #startHintsDispatch}).
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6HintsDeliveryTest extends DseDialectTestBase
{
    private static final int UPGRADED = 1;
    private static final int DSE = 2;
    private static final String FIXTURE_TABLE = DseFixtures.FIXTURE_KEYSPACE + ".t";

    @Test
    public void dseHintsAreDeliveredInPlaceToTheDsePeer() throws Throwable
    {
        Map<Path, byte[]> dseFiles = new LinkedHashMap<>();
        testCase(dseFiles, true)
        .runAfterNodeUpgrade((cluster, node) -> {
            assertThat(fixtureRowsOnTheDsePeer(cluster)).isZero();
            assertUntouched(cluster, node, dseFiles);
            startHintsDispatch(node);

            assertDelivered(cluster, dseFiles);
            Path dseFile = dseFiles.keySet().iterator().next();
            // DSE's nodesync_status is the one table of the fixture this software does not know
            assertThat(cluster.get(node).logs().grep("Skipped " + unknownTableHints() + " hints of unknown tables " +
                                                     "and 0 of unknown columns in DSE 6 hints file " +
                                                     dseFile.getFileName())
                              .getResult()).isNotEmpty();
            assertThat(cluster.get(node).logs().grep("Finished hinted handoff of file " + dseFile.getFileName())
                              .getResult()).isNotEmpty();
            assertNoStatsComponentLog(cluster, node);
        })
        .run();
    }

    @Test
    public void undeliveredDseHintsLeaveTheDseFileAsItWas() throws Throwable
    {
        Map<Path, byte[]> dseFiles = new LinkedHashMap<>();
        testCase(dseFiles, false)
        .runAfterNodeUpgrade((cluster, node) -> {
            Path dseFile = dseFiles.keySet().iterator().next();
            cluster.filters().outbound().verbs(HINT_REQ.id).from(node).to(DSE).drop();
            try
            {
                startHintsDispatch(node);
                String unacknowledged = "Hints not acknowledged by DSE node .*: \\d+ in file " +
                                        dseFile.getFileName();
                awaitAsserted(60, () -> assertThat(cluster.get(node).logs().grep(unacknowledged).getResult())
                                        .isNotEmpty());
                assertThat(fixtureRowsOnTheDsePeer(cluster)).isZero();
                assertUntouched(cluster, node, dseFiles);
            }
            finally
            {
                cluster.filters().reset();
            }
            // the next dispatch, at most ten seconds later, reaches the peer
            assertDelivered(cluster, dseFiles);
            assertNoStatsComponentLog(cluster, node);
        })
        .run();
    }

    /**
     * A cluster whose node {@link #UPGRADED} restarts with the DSE file of the fixtures for node {@link #DSE}, with its
     * companions if {@code closed}.
     */
    private static TestCase testCase(Map<Path, byte[]> dseFiles, boolean closed)
    {
        return dse6TestCase(2)
               .nodesToUpgrade(UPGRADED)
               .setup(cluster -> {
                   // the fixture table with the id it had on the DSE node that wrote the hints, on both nodes
                   for (String statement : fixtureSchema(DseVersion.DSE_6_8_65, 2))
                       cluster.schemaChange(statement);
               })
               .runBeforeNodeRestart((cluster, node) -> {
                   Path hints = Path.of(cluster.get(node).config().getString("hints_directory"));
                   for (Path file : writeDseHintsFile(hints, cluster.get(DSE).config().hostId(), closed))
                       dseFiles.put(file, read(file));
               });
    }

    /** The hints directory holds the DSE file and its companions only, byte for byte as written before the start. */
    private static void assertUntouched(UpgradeableCluster cluster, int node, Map<Path, byte[]> dseFiles)
    {
        List<String> expected = new ArrayList<>();
        for (Map.Entry<Path, byte[]> file : dseFiles.entrySet())
        {
            expected.add(file.getKey().getFileName().toString());
            assertThat(read(file.getKey())).as(file.getKey().getFileName().toString()).isEqualTo(file.getValue());
        }
        try (Stream<Path> files = Files.list(Path.of(cluster.get(node).config().getString("hints_directory"))))
        {
            assertThat(files.map(p -> p.getFileName().toString()).collect(Collectors.toList()))
            .containsExactlyInAnyOrderElementsOf(expected);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /** The data set of the fixtures README reaches the peer, which nothing else sends it, and the DSE files go. */
    private static void assertDelivered(UpgradeableCluster cluster, Map<Path, byte[]> dseFiles)
    {
        awaitAsserted(120, () -> assertThat(fixtureRowsOnTheDsePeer(cluster))
                                 .isEqualTo((long) DseFixtures.COLLECTION_TABLE_COUNT_STAR));
        String row25 = "SELECT v FROM " + FIXTURE_TABLE + " WHERE id = 25 AND ck = 'ck2'";
        assertThat(cluster.get(DSE).executeInternal(row25)[0][0]).isEqualTo("val50");
        assertThat(cluster.get(DSE).executeInternal("SELECT id, ck FROM " + FIXTURE_TABLE + " WHERE id = 1")).isEmpty();
        awaitAsserted(60, () -> assertThat(dseFiles.keySet()).allMatch(file -> !Files.exists(file)));
    }

    private static long fixtureRowsOnTheDsePeer(UpgradeableCluster cluster)
    {
        return (long) cluster.get(DSE).executeInternal("SELECT count(*) FROM " + FIXTURE_TABLE)[0][0];
    }

    /** The statistics companion, present or not, was neither missed nor unreadable. */
    private static void assertNoStatsComponentLog(UpgradeableCluster cluster, int node)
    {
        assertThat(cluster.get(node).logs().grep("stats component").getResult()).isEmpty();
    }

    /** The hints of the fixture file for DSE's nodesync_status, unknown here. */
    private static int unknownTableHints()
    {
        try
        {
            int unknown = 0;
            for (byte[] record : DseFixtures.hintsRecords(DseVersion.DSE_6_8_65))
                if (DseFixtures.hintTableId(record).equals(DseFixtures.NODESYNC_STATUS_TABLE_ID))
                    unknown++;
            assertThat(unknown).isPositive();
            return unknown;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] read(Path file)
    {
        try
        {
            return Files.readAllBytes(file);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
