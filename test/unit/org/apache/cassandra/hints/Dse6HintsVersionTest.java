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

package org.apache.cassandra.hints;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.redaction.Redaction;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * In the DSE 6 mode the node writes hints files of version 1 ({@code <host id>-<timestamp>-1.hints}), their hints at
 * messaging version 11, as DSE 6 delivers after a rollback; it reads them back as any file of version 1.
 */
public class Dse6HintsVersionTest extends CQLTester
{
    private static final int V11 = MessagingService.VERSION_3014;

    private StorageCompatibilityMode modeBefore;
    private HintsService service;
    private UUID host;

    @Before
    public void save()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore() throws Exception
    {
        if (service != null && !service.isShutDown())
            service.shutdownBlocking();
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        if (host != null)
            for (Path file : filesOf(host))
                Files.delete(file);
        if (service != null)
            HintsService.instance = new HintsService(HintsEndpointProvider.instance::isAlive);
    }

    /** The messaging version of the hints and the hints version per mode, as literals. */
    @Test
    public void versionsPerMode()
    {
        Map<StorageCompatibilityMode, List<Integer>> expected = new EnumMap<>(StorageCompatibilityMode.class);
        expected.put(StorageCompatibilityMode.CASSANDRA_4, List.of(12, 2));
        expected.put(StorageCompatibilityMode.HCD_1, List.of(12, 2));
        expected.put(StorageCompatibilityMode.DSE_6_8, List.of(11, 1));
        expected.put(StorageCompatibilityMode.DSE_6_9, List.of(11, 1));
        expected.put(StorageCompatibilityMode.DSE_5_1, List.of(11, 1));
        expected.put(StorageCompatibilityMode.UPGRADING, List.of(110, 110));
        expected.put(StorageCompatibilityMode.NONE, List.of(110, 110));
        assertThat(expected).hasSize(StorageCompatibilityMode.values().length);
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(List.of(HintsDescriptor.currentWriteMessagingVersion(), HintsDescriptor.currentStorageVersion()))
                .as(mode.name())
                .isEqualTo(expected.get(mode));
        }
    }

    @Test
    public void aFileWrittenInTheModeIsOfVersion1AtEleven() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        host = UUID.randomUUID();
        if (!HintsService.instance.isShutDown())
            HintsService.instance.shutdownBlocking();
        service = new HintsService(h -> false);
        HintsService.instance = service;

        long now = FBUtilities.now().toEpochMilli();
        List<byte[]> expected = new ArrayList<>();
        for (int k = 0; k < 3; k++)
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), k)
                                                                   .timestamp(FBUtilities.timestampMicros());
            builder.row(1).add("v", "v" + k);
            Mutation mutation = builder.buildAsMutation();
            Hint hint = Hint.create(mutation, now + k);
            assertThat(service.tryWrite(List.of(host), hint)).isTrue();
            expected.add(serializedAt(hint, V11));
        }
        service.shutdownBlocking();

        Path file = hintsFileOf(host);
        HintsDescriptor descriptor = HintsDescriptor.readFromFileQuietly(file).get();
        assertThat(file.getFileName().toString()).isEqualTo(host + "-" + descriptor.timestamp + "-1.hints");
        assertThat(descriptor.version).isEqualTo(HintsDescriptor.VERSION_30);
        assertThat(DseFixtures.hintsRecords(file)).containsExactlyElementsOf(expected);

        // read back by the node: version 1 is read at 10, the same bytes
        List<byte[]> read = new ArrayList<>();
        try (HintsReader reader = HintsReader.open(new File(file)))
        {
            assertThat(reader.descriptor().messagingVersion()).isEqualTo(MessagingService.VERSION_30);
            for (HintsReader.Page page : reader)
                for (Iterator<Hint> it = page.hintsIterator(); it.hasNext(); )
                    read.add(serializedAt(it.next(), V11));
        }
        assertThat(read).containsExactlyElementsOf(expected);
    }

    /**
     * After the switch to {@code UPGRADING} or {@code NONE}, the node loads a file of the DSE 6 mode into its catalog
     * for dispatch, and reads its hints.
     */
    @Test
    public void aFileOfTheModeIsLoadedAndReadAfterTheSwitch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        host = UUID.randomUUID();
        if (!HintsService.instance.isShutDown())
            HintsService.instance.shutdownBlocking();
        service = new HintsService(h -> false);
        HintsService.instance = service;
        long now = FBUtilities.now().toEpochMilli();
        List<Mutation> written = new ArrayList<>();
        for (int k = 0; k < 3; k++)
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), k)
                                                                   .timestamp(FBUtilities.timestampMicros());
            builder.row().add("v", "v" + k);
            Mutation mutation = builder.buildAsMutation();
            written.add(mutation);
            assertThat(service.tryWrite(List.of(host), Hint.create(mutation, now + k))).isTrue();
        }
        service.shutdownBlocking();
        Path file = hintsFileOf(host);
        assertThat(file.getFileName().toString()).endsWith("-1.hints");

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING,
                                                                            StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            service = new HintsService(h -> false);
            HintsService.instance = service;
            assertThat(service.getPendingHintsInfo()).as(mode.name())
                                                     .anySatisfy(info -> assertThat(info.hostId).isEqualTo(host));
            service.shutdownBlocking();
            List<String> read = new ArrayList<>();
            try (HintsReader reader = HintsReader.open(new File(file)))
            {
                for (HintsReader.Page page : reader)
                    for (Iterator<Hint> it = page.hintsIterator(); it.hasNext(); )
                        read.add(it.next().mutation().toString(Redaction.NONE, false));
            }
            List<String> expected = new ArrayList<>();
            for (Mutation mutation : written)
                expected.add(mutation.toString(Redaction.NONE, false));
            assertThat(read).as(mode.name()).containsExactlyElementsOf(expected);
        }
    }

    private static byte[] serializedAt(Hint hint, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Hint.serializer.serialize(hint, out, version);
            return out.toByteArray();
        }
    }

    private static List<Path> filesOf(UUID host) throws IOException
    {
        try (Stream<Path> files = Files.list(DatabaseDescriptor.getHintsDirectory().toPath()))
        {
            return files.filter(f -> f.getFileName().toString().startsWith(host.toString()))
                        .collect(Collectors.toList());
        }
    }

    private static Path hintsFileOf(UUID host) throws IOException
    {
        List<Path> files = filesOf(host).stream()
                                        .filter(f -> f.getFileName().toString().endsWith(".hints") &&
                                                     !f.getFileName().toString().endsWith("-Statistics.hints"))
                                        .collect(Collectors.toList());
        assertThat(files).hasSize(1);
        return files.get(0);
    }
}
