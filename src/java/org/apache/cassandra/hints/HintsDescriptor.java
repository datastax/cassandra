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
package org.apache.cassandra.hints;

import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import javax.crypto.Cipher;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.base.Objects;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.google.common.io.CountingOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.FBUtilities.updateChecksumInt;

/**
 * Describes the host id, the version, the timestamp of creation, and an arbitrary map of JSON-encoded parameters of a
 * hints file.
 *
 * Written in the beginning of each hints file.
 */
final class HintsDescriptor
{
    private static final Logger logger = LoggerFactory.getLogger(HintsDescriptor.class);

    static final int VERSION_30 = 1;
    static final int VERSION_40 = 2;
    static final int VERSION_50 = 3;
    static final int VERSION_DS_10 = MessagingService.VERSION_DS_10;
    static final int VERSION_DS_11 = MessagingService.VERSION_DS_11;
    static final int VERSION_DS_12 = MessagingService.VERSION_DS_12;
    static final int VERSION_DS_20 = MessagingService.VERSION_DS_20;
    static final int VERSION_DS_21 = MessagingService.VERSION_DS_21;
    static final int CURRENT_VERSION = MessagingService.current_version;
    /** The version of DSE 6.8 and 6.9 hints files: read in place in the DSE 6 compatibility mode, never written. */
    static final int VERSION_DSE_6 = -1;

    static final String COMPRESSION = "compression";
    static final String ENCRYPTION = "encryption";

    /** The host id that starts the name of a hints file, of this software and of DataStax Enterprise 6 alike. */
    static final String HOST_ID_REGEX =
        "[a-fA-F0-9]{8}\\-[a-fA-F0-9]{4}\\-[a-fA-F0-9]{4}\\-[a-fA-F0-9]{4}\\-[a-fA-F0-9]{12}";

    static final Pattern pattern =
        Pattern.compile("^" + HOST_ID_REGEX + "\\-(\\d+)\\-(\\d+)\\.hints$");

    private static final Pattern DSE_6_PATTERN = Pattern.compile("^" + HOST_ID_REGEX + "\\-\\d+\\-v1\\.hints$");

    final UUID hostId;
    final int version;
    final long timestamp;
    final String hintsFileName;
    final String crc32FileName;

    final ImmutableMap<String, Object> parameters;
    final ParameterizedClass compressionConfig;

    // It's set when HintsWriter closed for new hint file or
    // when descriptor is deserialized from local hint file.
    private volatile long dataSize = 0;

    private final Cipher cipher;
    private final ICompressor compressor;

    private volatile Statistics statistics = EMPTY_STATS;

    HintsDescriptor(UUID hostId, int version, long timestamp, ImmutableMap<String, Object> parameters)
    {
        this.hostId = hostId;
        this.version = version;
        this.timestamp = timestamp;
        hintsFileName = hostId + "-" + timestamp + '-' + fileNameVersion(version) + ".hints";
        crc32FileName = hostId + "-" + timestamp + '-' + fileNameVersion(version) + ".crc32";
        compressionConfig = createCompressionConfig(parameters);

        EncryptionData encryption = createEncryption(parameters);
        if (encryption == null)
        {
            cipher = null;
            compressor = null;
        }
        else
        {
            if (compressionConfig != null)
                throw new IllegalStateException("a hints file cannot be configured for both compression and encryption");
            cipher = encryption.cipher;
            compressor = encryption.compressor;
            parameters = encryption.params;
        }

        this.parameters = parameters;
    }

    HintsDescriptor(UUID hostId, long timestamp, ImmutableMap<String, Object> parameters)
    {
        this(hostId, currentStorageVersion(), timestamp, parameters);
    }

    HintsDescriptor(UUID hostId, long timestamp)
    {
        this(hostId, currentStorageVersion(), timestamp, ImmutableMap.<String, Object>of());
    }

    /**
     * Returns the hints version to use for new hints files, respecting storage compatibility mode.
     * When compatibility mode is set (e.g., HCD_1), this ensures hints are written in a format
     * that older versions can read.
     *
     * @return the hints version appropriate for the current storage compatibility mode
     */
    static int currentStorageVersion()
    {
        return hintsVersionFromMessagingVersion(currentWriteMessagingVersion());
    }

    /**
     * The messaging version this node writes hints at: the storage one, but 11 in the DSE modes, so that files are of
     * hints version 1, which a node rolled back to DSE 5.1 or DSE 6 delivers.
     */
    static int currentWriteMessagingVersion()
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.current();
        return mode.isDse() ? MessagingService.VERSION_3014 : mode.storageMessagingVersion();
    }

    /**
     * Translates a messaging version to the corresponding hints file version.
     * This is necessary because hints versions have their own numbering scheme
     * (1, 2, 3 for OSS versions 3.0, 4.0, 5.0) that differs from messaging versions.
     *
     * @param messagingVersion the messaging protocol version
     * @return the hints file version corresponding to the messaging version
     */
    @VisibleForTesting
    static int hintsVersionFromMessagingVersion(int messagingVersion)
    {
        switch (messagingVersion)
        {
            case MessagingService.VERSION_30:
            case MessagingService.VERSION_3014:
                return VERSION_30;
            case MessagingService.VERSION_40:
                return VERSION_40;
            case MessagingService.VERSION_50:
                return VERSION_50;
            case MessagingService.VERSION_DS_10:
                return VERSION_DS_10;
            case MessagingService.VERSION_DS_11:
                return VERSION_DS_11;
            case MessagingService.VERSION_DS_12:
                return VERSION_DS_12;
            case MessagingService.VERSION_DS_20:
                return VERSION_DS_20;
            case MessagingService.VERSION_DS_21:
                return VERSION_DS_21;
            default:
                throw new IllegalStateException("Unknown messaging version " + messagingVersion);
        }
    }

    @SuppressWarnings("unchecked")
    static ParameterizedClass createCompressionConfig(Map<String, Object> params)
    {
        if (params.containsKey(COMPRESSION))
        {
            Map<String, Object> compressorConfig = (Map<String, Object>) params.get(COMPRESSION);
            return new ParameterizedClass((String) compressorConfig.get(ParameterizedClass.CLASS_NAME),
                                          (Map<String, String>) compressorConfig.get(ParameterizedClass.PARAMETERS));
        }
        else
        {
            return null;
        }
    }

    /**
     * Create, if necessary, the required encryption components (for either decrpyt or encrypt operations).
     * Note that in the case of encyption (this is, when writing out a new hints file), we need to write
     * the cipher's IV out to the header so it can be used when decrypting. Thus, we need to add an additional
     * entry to the {@code params} map.
     *
     * @param params the base parameters into the descriptor.
     * @return null if not using encryption; else, the initialized {@link Cipher} and a possibly updated version
     * of the {@code params} map.
     */
    @SuppressWarnings("unchecked")
    static EncryptionData createEncryption(ImmutableMap<String, Object> params)
    {
        if (params.containsKey(ENCRYPTION))
        {
            Map<?, ?> encryptionConfig = (Map<?, ?>) params.get(ENCRYPTION);
            EncryptionContext encryptionContext = EncryptionContext.createFromMap(encryptionConfig, DatabaseDescriptor.getEncryptionContext());

            try
            {
                Cipher cipher;
                if (encryptionConfig.containsKey(EncryptionContext.ENCRYPTION_IV))
                {
                    cipher = encryptionContext.getDecryptor();
                }
                else
                {
                    cipher = encryptionContext.getEncryptor();
                    ImmutableMap<String, Object> encParams = ImmutableMap.<String, Object>builder()
                                                                 .putAll(encryptionContext.toHeaderParameters())
                                                                 .put(EncryptionContext.ENCRYPTION_IV, Hex.bytesToHex(cipher.getIV()))
                                                                 .build();

                    Map<String, Object> map = new HashMap<>(params);
                    map.put(ENCRYPTION, encParams);
                    params = ImmutableMap.<String, Object>builder().putAll(map).build();
                }
                return new EncryptionData(cipher, encryptionContext.getCompressor(), params);
            }
            catch (IOException ioe)
            {
                logger.warn("failed to create encyption context for hints file. ignoring encryption for hints.", ioe);
                return null;
            }
        }
        else
        {
            return null;
        }
    }

    public void setDataSize(long length)
    {
        this.dataSize = length;
    }

    public long getDataSize()
    {
        return dataSize;
    }

    public void setStatistics(Statistics statistics)
    {
        this.statistics = statistics;
    }

    public Statistics statistics()
    {
        return statistics;
    }

    String statisticsFileName()
    {
        return statisticsFileName(hostId, timestamp, version);
    }

    static String statisticsFileName(UUID hostId, long timestamp, int version)
    {
        return String.format("%s-%s-%s-Statistics.hints", hostId, timestamp, fileNameVersion(version));
    }

    private static String fileNameVersion(int version)
    {
        return version == VERSION_DSE_6 ? "v1" : Integer.toString(version);
    }

    private static final class EncryptionData
    {
        final Cipher cipher;
        final ICompressor compressor;
        final ImmutableMap<String, Object> params;

        private EncryptionData(Cipher cipher, ICompressor compressor, ImmutableMap<String, Object> params)
        {
            this.cipher = cipher;
            this.compressor = compressor;
            this.params = params;
        }
    }

    String fileName()
    {
        return hintsFileName;
    }

    String checksumFileName()
    {
        return crc32FileName;
    }

    File file(File hintsDirectory)
    {
        return new File(hintsDirectory, fileName());
    }

    File checksumFile(File hintsDirectory)
    {
        return new File(hintsDirectory, checksumFileName());
    }

    /** cached size of the represented hints file */
    private transient volatile long hintsFileSize = -1L;

    long hintsFileSize(File hintsDirectory)
    {
        long size = hintsFileSize;
        if (size == -1L) // we may race and duplicate lookup the first time the size is being queried, but that is fine
            hintsFileSize = size = file(hintsDirectory).length();
        return size;
    }

    void hintsFileSize(long value)
    {
        hintsFileSize = value;
    }

    int messagingVersion()
    {
        return messagingVersion(version);
    }

    static int messagingVersion(int hintsVersion)
    {
        switch (hintsVersion)
        {
            case VERSION_30:
                // the bytes of a mutation are the same at 10 and 11; 11 lets the dispatch to DSE 5.1 skip decoding.
                // DSE 6 nodes and upgraded nodes use other messaging versions, so in the DSE 6 modes the dispatch
                // decodes either way and 10 is kept, as outside the DSE modes
                return StorageCompatibilityMode.current() == StorageCompatibilityMode.DSE_5_1
                       ? MessagingService.VERSION_3014
                       : MessagingService.VERSION_30;
            case VERSION_40:
                return MessagingService.Version.VERSION_40.value;
            case VERSION_50:
                return MessagingService.Version.VERSION_50.value;
            case VERSION_DS_10:
                return MessagingService.VERSION_DS_10;
            case VERSION_DS_11:
                return MessagingService.VERSION_DS_11;
            case VERSION_DS_12:
                return MessagingService.VERSION_DS_12;
            case VERSION_DS_20:
                return MessagingService.Version.VERSION_DS_20.value;
            case VERSION_DS_21:
                return MessagingService.Version.VERSION_DS_21.value;
            case VERSION_DSE_6:
                return MessagingService.VERSION_DSE_68;
            default:
                throw new AssertionError();
        }
    }

    static boolean isHintFileName(Path path)
    {
        return pattern.matcher(path.getFileName().toString()).matches() || isDse6FileName(path);
    }

    /** A DSE 6 hints file name, recognised only in the DSE 6 compatibility mode. */
    private static boolean isDse6FileName(Path path)
    {
        return DseCompat.isDse6()
               && DSE_6_PATTERN.matcher(path.getFileName().toString()).matches();
    }

    static Optional<HintsDescriptor> readFromFileQuietly(Path path)
    {
        try (FileInputStreamPlus raf = new FileInputStreamPlus(path))
        {
            HintsDescriptor descriptor = deserialize(raf);
            if (DseCompat.isDse6() && !isDispatchable(descriptor, path))
                return skipDse6File(path, "version " + descriptor.version + ", parameters " + descriptor.parameters);
            descriptor.setDataSize(FileUtils.size(path));
            descriptor.loadStatsComponent(path.getParent());
            return Optional.of(descriptor);
        }
        catch (ChecksumMismatchException e)
        {
            if (isDse6FileName(path))
                return skipDse6File(path, e.getMessage());
            throw new FSReadError(e, path);
        }
        catch (IOException e)
        {
            if (isDse6FileName(path) && new File(path).length() > 0)
                return skipDse6File(path, String.valueOf(e));
            handleDescriptorIOE(e, path);
            return Optional.empty();
        }
    }

    /** Only DSE 6 files named {@code -v1}, of version -1 and neither compressed nor encrypted, are dispatched. */
    private static boolean isDispatchable(HintsDescriptor descriptor, Path path)
    {
        boolean dse6 = descriptor.version == VERSION_DSE_6;
        return isDse6FileName(path) == dse6 && (!dse6 || descriptor.parameters.isEmpty());
    }

    /** A DSE 6 file that cannot be dispatched stays as DSE wrote it, never moved or deleted. */
    private static Optional<HintsDescriptor> skipDse6File(Path path, String reason)
    {
        logger.warn("Left DSE 6 hints file {} in place, it cannot be dispatched: {}", path, reason);
        return Optional.empty();
    }

    @VisibleForTesting
    static void handleDescriptorIOE(IOException e, Path path)
    {
        try
        {
            if (Files.size(path) > 0)
            {
                String newFileName = path.getFileName().toString().replace(".hints", ".corrupt.hints");
                Path target = path.getParent().resolve(newFileName);
                logger.error("Failed to deserialize hints descriptor {} - saving file as {}", path.toString(), target, e);
                Files.move(path, target);
            }
            else
            {
                logger.warn("Found empty hints file {} on startup, removing", path.toString());
                Files.delete(path);
            }
        }
        catch (IOException ex)
        {
            logger.error("Error handling corrupt hints file {}", path.toString(), ex);
        }
    }

    public boolean isCompressed()
    {
        return compressionConfig != null;
    }

    public boolean isEncrypted()
    {
        return cipher != null;
    }

    public ICompressor createCompressor()
    {
        if (isCompressed())
            return CompressionParams.createCompressor(compressionConfig);
        if (isEncrypted())
            return compressor;
        return null;
    }

    public Cipher getCipher()
    {
        return isEncrypted() ? cipher : null;
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("hostId", hostId)
                          .add("version", version)
                          .add("timestamp", timestamp)
                          .add("parameters", parameters)
                          .toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof HintsDescriptor))
            return false;

        HintsDescriptor hd = (HintsDescriptor) o;

        return Objects.equal(hostId, hd.hostId)
            && Objects.equal(version, hd.version)
            && Objects.equal(timestamp, hd.timestamp)
            && Objects.equal(parameters, hd.parameters);
    }

    @Override
    public int hashCode()
    {
        return Objects.hashCode(hostId, version, timestamp, parameters);
    }

    void serialize(DataOutputPlus out) throws IOException
    {
        CRC32 crc = new CRC32();

        out.writeInt(version);
        updateChecksumInt(crc, version);

        out.writeLong(timestamp);
        updateChecksumLong(crc, timestamp);

        out.writeLong(hostId.getMostSignificantBits());
        updateChecksumLong(crc, hostId.getMostSignificantBits());
        out.writeLong(hostId.getLeastSignificantBits());
        updateChecksumLong(crc, hostId.getLeastSignificantBits());

        byte[] paramsBytes = JsonUtils.writeAsJsonBytes(parameters);
        out.writeInt(paramsBytes.length);
        updateChecksumInt(crc, paramsBytes.length);
        out.writeInt((int) crc.getValue());

        out.write(paramsBytes);
        crc.update(paramsBytes, 0, paramsBytes.length);

        out.writeInt((int) crc.getValue());
    }

    int serializedSize()
    {
        int size = TypeSizes.sizeof(version);
        size += TypeSizes.sizeof(timestamp);

        size += TypeSizes.sizeof(hostId.getMostSignificantBits());
        size += TypeSizes.sizeof(hostId.getLeastSignificantBits());

        // Let's avoid allocation of serialized output, use counting output stream
        int serializedParamsLength;
        try (CountingOutputStream out = new CountingOutputStream(ByteStreams.nullOutputStream()))
        {
            JsonUtils.JSON_OBJECT_MAPPER.writeValue(out, parameters);
            serializedParamsLength = (int) out.getCount();
        }
        catch (IOException e)
        {
            throw new RuntimeException(e); // should never happen
        }
        size += TypeSizes.sizeof(serializedParamsLength);
        size += 4; // size checksum
        size += serializedParamsLength;
        size += 4; // total checksum

        return size;
    }

    static HintsDescriptor deserialize(DataInput in) throws IOException
    {
        CRC32 crc = new CRC32();

        int version = in.readInt();
        updateChecksumInt(crc, version);

        long timestamp = in.readLong();
        updateChecksumLong(crc, timestamp);

        long msb = in.readLong();
        updateChecksumLong(crc, msb);
        long lsb = in.readLong();
        updateChecksumLong(crc, lsb);

        UUID hostId = new UUID(msb, lsb);

        int paramsLength = in.readInt();
        updateChecksumInt(crc, paramsLength);
        validateCRC(in.readInt(), (int) crc.getValue());

        byte[] paramsBytes = new byte[paramsLength];
        in.readFully(paramsBytes, 0, paramsLength);
        crc.update(paramsBytes, 0, paramsLength);
        validateCRC(in.readInt(), (int) crc.getValue());

        return new HintsDescriptor(hostId, version, timestamp, decodeJSONBytes(paramsBytes));
    }

    @SuppressWarnings("unchecked")
    private static ImmutableMap<String, Object> decodeJSONBytes(byte[] bytes)
    {
        // note: There is a Jackson module (datatype-guava) for directly reading into ImmutableMap,
        // but would require adding dependency to that
        try
        {
            return ImmutableMap.copyOf(JsonUtils.fromJsonMap(bytes));
        }
        catch (MarshalException e)
        {
            // Couple of options here: up to 4.0 simply returned null and caller failed with NPE.
            // Seems cleaner to throw an exception
            throw new MarshalException("Corrupt HintsDescriptor serialization, problem: " + e.getMessage(), e);
        }
    }

    private static void updateChecksumLong(CRC32 crc, long value)
    {
        updateChecksumInt(crc, (int) (value & 0xFFFFFFFFL));
        updateChecksumInt(crc, (int) (value >>> 32));
    }

    private static void validateCRC(int expected, int actual) throws IOException
    {
        if (expected != actual)
            throw new ChecksumMismatchException("Hints Descriptor CRC Mismatch");
    }

    @VisibleForTesting
    void loadStatsComponent(Path hintsDirectory)
    {
        Path file = hintsDirectory.resolve(statisticsFileName());
        // a DSE 6 file DSE was still writing when it stopped has no stats component
        if (version == VERSION_DSE_6 && !Files.exists(file))
        {
            this.statistics = EMPTY_STATS;
            return;
        }
        try (InputStream inputStream = Files.newInputStream(file);
             DataInputStream statsFile = new DataInputStream(inputStream))
        {
            this.statistics = Statistics.deserialize(statsFile);
        }
        catch (FileNotFoundException | NoSuchFileException e)
        {
            // Statistics are only used for metrics; it's ok to ignore an absent component during upgrades.
            // Files.newInputStream throws NoSuchFileException for an absent file
            logger.warn("Cannot find stats component `{}` for hints descriptor, initialising with empty statistics.", file);
            this.statistics = EMPTY_STATS;
        }
        catch (IOException e)
        {
            // Ignore error in case of corruption
            logger.error("Cannot read stats component `{}` for hints descriptor, initialising with empty statistics.", file, e);
            this.statistics = EMPTY_STATS;
        }
    }

    void writeStatsComponent(Path directory)
    {
        File file = new File(directory, statisticsFileName());
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(file.toPath())))
        {
            statistics.serialize(out);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, file);
        }
    }

    public static Statistics EMPTY_STATS = new Statistics(0);

    public static class Statistics
    {
        private final long totalCount;

        public Statistics(long totalCount)
        {
            this.totalCount = totalCount;
        }

        public long totalCount()
        {
            return totalCount;
        }

        public void serialize(DataOutput out) throws IOException
        {
            out.writeLong(totalCount);
        }

        public static Statistics deserialize(DataInput in) throws IOException
        {
            long totalCount = in.readLong();
            return new Statistics(totalCount);
        }

        public static int serializedSize()
        {
            return Long.BYTES;
        }
    }
}
