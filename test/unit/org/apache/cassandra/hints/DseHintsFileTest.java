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

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the hints catalog does with a hints file left behind by DataStax Enterprise 6 on a node upgraded in place
 * ({@code <host id>-<timestamp>-v1.hints}, descriptor version -1): with {@code NONE} nothing; in the DSE 6
 * compatibility mode it loads the file as it is, for dispatch in place ({@link DseHintsInPlaceTest}).
 */
public class DseHintsFileTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void initialize()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void dseHintsFileIsNeitherLoadedNorTouchedWithNone() throws IOException
    {
        assertDseFileUntouched(DatabaseDescriptor.getStorageCompatibilityMode(), DseVersion.DSE_6_8_65);
    }

    @Test
    public void dseHintsFileIsLoadedInDse6Mode() throws IOException
    {
        assertDseFileLoaded(DseVersion.DSE_6_8_65);
    }

    @Test
    public void dse6926HintsFileIsNeitherLoadedNorTouchedWithNone() throws IOException
    {
        assertDseFileUntouched(DatabaseDescriptor.getStorageCompatibilityMode(), DseVersion.DSE_6_9_26);
    }

    @Test
    public void dse6926HintsFileIsLoadedInDse6Mode() throws IOException
    {
        assertDseFileLoaded(DseVersion.DSE_6_9_26);
    }

    /** A compressed DSE file (DSE encrypts through its compressor too) is not read here: left in place with a WARN. */
    @Test
    public void compressedDseFileIsLeftInPlace() throws IOException
    {
        File directory = new File(folder.newFolder());
        String compression = "{\"compression\":{\"class_name\":\"LZ4Compressor\"}}";
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), UUID.randomUUID(),
                                                     1L, 1L, -1, compression);
        assertLeftInPlace(directory, dseFile, "version -1, parameters {compression=");
    }

    /** A file named as DSE names its files but of another version is not DSE's: left in place with a WARN. */
    @Test
    public void dseNamedFileOfAnotherVersionIsLeftInPlace() throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), UUID.randomUUID(),
                                                     1L, 1L, HintsDescriptor.VERSION_40, "{}");
        assertLeftInPlace(directory, dseFile, "version 2, parameters {}");
    }

    /** A DSE file whose header fails its checksum is left in place with a WARN, without an FSReadError. */
    @Test
    public void dseFileWithADamagedHeaderIsLeftInPlace() throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = install(directory, DseVersion.DSE_6_8_65);
        byte[] bytes = Files.readAllBytes(dseFile);
        bytes[4] ^= 1; // the first byte of the timestamp
        Files.write(dseFile, bytes);
        assertLeftInPlace(directory, dseFile, "Hints Descriptor CRC Mismatch");
    }

    /** A DSE file cut inside its header stays as written, not renamed as corrupt as a file of this software is. */
    @Test
    public void dseFileCutInItsHeaderIsLeftInPlace() throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = install(directory, DseVersion.DSE_6_8_65);
        Files.write(dseFile, Arrays.copyOf(Files.readAllBytes(dseFile), 20));
        assertLeftInPlace(directory, dseFile, "java.io.EOFException");
    }

    /** A header whose parameters fail the descriptor's constructor does not stop the catalog load. */
    @Test
    public void dseFileWithUnreadableEncryptionParametersIsLeftInPlace() throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), UUID.randomUUID(),
                                                     1L, 1L, -1, "{\"encryption\":\"x\"}");
        assertLeftInPlace(directory, dseFile, "java.lang.ClassCastException");
    }

    /** Outside the mode a file named as this software names its files is loaded, whatever version its header has. */
    @Test
    public void noneModeLoadsAFileOfThisSoftwaresNameWithVersionMinusOne() throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = DseFixtures.writeDseHintsFile(DseVersion.DSE_6_8_65, directory.toPath(), UUID.randomUUID(),
                                                     1L, 1L);
        Files.move(dseFile, dseFile.resolveSibling(dseFile.getFileName().toString().replace("-v1.hints", "-2.hints")));
        assertThat(loadAndCollectWarnings(directory, DatabaseDescriptor.getStorageCompatibilityMode(), 1)).isEmpty();
    }

    /** Loads the catalog in the DSE 6 mode: the file is not loaded, stays as written, and one WARN gives the reason. */
    private static void assertLeftInPlace(File directory, Path dseFile, String reason) throws IOException
    {
        byte[] before = Files.readAllBytes(dseFile);
        List<String> warnings = loadAndCollectWarnings(directory, StorageCompatibilityMode.DSE_6_8, 0);
        assertThat(warnings).hasSize(1);
        assertThat(warnings.get(0)).startsWith("Left DSE 6 hints file " + dseFile +
                                               " in place, it cannot be dispatched: " + reason);
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(before);
        assertThat(list(directory)).contains(dseFile.getFileName().toString());
    }

    @Test
    public void dseHintsDescriptorOf6865IsDsesOwn() throws IOException
    {
        assertDescriptorIsDsesOwn(DseVersion.DSE_6_8_65);
    }

    @Test
    public void dseHintsDescriptorOf6926IsDsesOwn() throws IOException
    {
        assertDescriptorIsDsesOwn(DseVersion.DSE_6_9_26);
    }

    /** The catalog load logs nothing about DSE files in either mode. */
    @Test
    public void catalogLoadIsSilentInBothModes() throws IOException
    {
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore, StorageCompatibilityMode.DSE_6_8 })
        {
            File directory = new File(folder.newFolder());
            Path dseFile = install(directory, DseVersion.DSE_6_8_65);
            Path second = install(directory, DseVersion.DSE_6_9_26);

            int stores = mode == StorageCompatibilityMode.DSE_6_8 ? 2 : 0;
            assertThat(loadAndCollectEvents(directory, mode, stores)).as("log of the catalog load in " + mode)
                                                                     .isEmpty();
            assertThat(list(directory)).containsExactlyInAnyOrder(dseFile.getFileName().toString(),
                                                                  statistics(dseFile).getFileName().toString(),
                                                                  second.getFileName().toString(),
                                                                  statistics(second).getFileName().toString());
        }
    }

    @Test
    public void dse6ModeIgnoresDseCompanionFilesAndLoadsItsOwnHints() throws IOException
    {
        File directory = new File(folder.newFolder());
        // DSE's companion files of a hints file are not hints files
        String dseBase = UUID.randomUUID() + "-1790335633208-v1";
        Files.createFile(directory.toPath().resolve(dseBase + "-Statistics.hints"));
        Files.createFile(directory.toPath().resolve(dseBase + ".crc32"));
        // a hints file of this software, version 2 as written with storage_compatibility_mode HCD_1
        HintsDescriptor own = new HintsDescriptor(UUID.randomUUID(), HintsDescriptor.VERSION_40,
                                                  Clock.Global.currentTimeMillis(), ImmutableMap.of());
        HintsWriter.create(directory, own).close();

        assertThat(loadAndCollectWarnings(directory, StorageCompatibilityMode.DSE_6_8, 1)).isEmpty();
    }

    private void assertDseFileUntouched(StorageCompatibilityMode mode, DseVersion version) throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = install(directory, version);
        byte[] before = Files.readAllBytes(dseFile);

        loadAndCollectWarnings(directory, mode, 0);

        assertThat(Files.readAllBytes(dseFile)).isEqualTo(before);
        assertThat(list(directory)).containsExactlyInAnyOrder(dseFile.getFileName().toString(),
                                                              statistics(dseFile).getFileName().toString());
    }

    private void assertDseFileLoaded(DseVersion version) throws IOException
    {
        File directory = new File(folder.newFolder());
        Path dseFile = install(directory, version);
        byte[] before = Files.readAllBytes(dseFile);
        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertThat(HintsDescriptor.isHintFileName(dseFile)).isTrue();
            HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
            HintsDescriptor descriptor = catalog.stores().findFirst().get().poll();
            assertThat(descriptor.fileName()).isEqualTo(dseFile.getFileName().toString());
            String name = dseFile.getFileName().toString();
            assertThat(descriptor.checksumFileName()).isEqualTo(name.replace(".hints", ".crc32"));
            assertThat(descriptor.statisticsFileName()).isEqualTo(name.replace(".hints", "-Statistics.hints"));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
        }
        assertThat(HintsDescriptor.isHintFileName(dseFile)).isFalse();
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(before);
    }

    private static void assertDescriptorIsDsesOwn(DseVersion version) throws IOException
    {
        Path dseFile = DseFixtures.hintsFile(version);
        // <host id>-<timestamp>-v1.hints
        String[] parts = dseFile.getFileName().toString().split("-");
        UUID hostId = UUID.fromString(String.join("-", parts[0], parts[1], parts[2], parts[3], parts[4]));
        long timestamp = Long.parseLong(parts[5]);

        HintsDescriptor descriptor;
        try (FileInputStreamPlus in = new FileInputStreamPlus(dseFile))
        {
            descriptor = HintsDescriptor.deserialize(in);
        }
        // the header layout is the 3.0 one (version, timestamp, host id, parameters, checksums); DSE writes -1 as the
        // version, whose hints decode at the DSE 6.8 messaging version
        assertThat(descriptor.hostId).isEqualTo(hostId);
        assertThat(descriptor.timestamp).isEqualTo(timestamp);
        assertThat(descriptor.version).isEqualTo(-1);
        assertThat(descriptor.parameters).isEmpty();
        assertThat(descriptor.messagingVersion()).isEqualTo(MessagingService.VERSION_DSE_68);
    }

    /** Copies the fixture file of a version, with the statistics companion DSE writes when it closes a file. */
    private static Path install(File directory, DseVersion version) throws IOException
    {
        Path source = DseFixtures.hintsFile(version);
        Path file = Files.copy(source, directory.toPath().resolve(source.getFileName().toString()));
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(statistics(file))))
        {
            out.writeLong(DseFixtures.hintsRecords(file).size());
        }
        return file;
    }

    private static Path statistics(Path dseFile)
    {
        return dseFile.resolveSibling(dseFile.getFileName().toString().replace(".hints", "-Statistics.hints"));
    }

    private static List<String> list(File directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory.toPath()))
        {
            return files.map(p -> p.getFileName().toString()).collect(Collectors.toList());
        }
    }

    /** Loads the catalog in the given mode, asserts the number of stores it found, returns its WARN messages. */
    private static List<String> loadAndCollectWarnings(File directory, StorageCompatibilityMode mode,
                                                       int expectedStores)
    {
        return messages(loadAndCollectEvents(directory, mode, expectedStores), Level.WARN);
    }

    private static List<String> messages(List<ILoggingEvent> events, Level level)
    {
        return events.stream()
                     .filter(event -> event.getLevel() == level)
                     .map(ILoggingEvent::getFormattedMessage)
                     .collect(Collectors.toList());
    }

    /** Loads the catalog in the given mode, asserts the number of stores it found, returns what it logged. */
    private static List<ILoggingEvent> loadAndCollectEvents(File directory, StorageCompatibilityMode mode,
                                                            int expectedStores)
    {
        Logger catalogLogger = (Logger) LoggerFactory.getLogger(HintsCatalog.class);
        Logger descriptorLogger = (Logger) LoggerFactory.getLogger(HintsDescriptor.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        catalogLogger.addAppender(appender);
        descriptorLogger.addAppender(appender);
        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            HintsCatalog catalog = HintsCatalog.load(directory, ImmutableMap.of());
            assertThat(catalog.stores().count()).isEqualTo(expectedStores);
            assertThat(catalog.hasFiles()).isEqualTo(expectedStores > 0);
            return new ArrayList<>(appender.list);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
            catalogLogger.detachAppender(appender);
            descriptorLogger.detachAppender(appender);
            appender.stop();
        }
    }
}
