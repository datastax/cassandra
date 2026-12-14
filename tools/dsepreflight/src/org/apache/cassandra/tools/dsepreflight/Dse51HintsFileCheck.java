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

package org.apache.cassandra.tools.dsepreflight;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.hints.Dse51HintsCompression;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

/**
 * Reads a hints file of version 1 to its end as DSE 5.1.51 frames it, without decoding the mutations. Damaged: DSE
 * 5.1.51 sets the file aside as corrupt or never delivers it: a name other than its descriptor's, a compression it
 * cannot build, a size whose checksum does not match or negative, zeros after the last entry or block, a compressed
 * block it cannot read. Truncated: it drops some hints (a partial last entry, a hint whose checksum does not match,
 * what follows an empty block). Unverified: this check cannot read the file (an encryption parameter, a compressor of
 * DSE 5.1.51 that encrypts, one that cannot be built here, a block too large).
 * <p>
 * It serves the DSE 6 nodes too, for the version-1 files HCD 2.0 writes in the DSE 6 modes
 * ({@link #check(Path, String)}): DSE 6 is assumed to frame and set aside these files as DSE 5.1.51 does, and builds
 * the same compressors.
 */
public final class Dse51HintsFileCheck
{
    /** The block header of a compressed hints file: the uncompressed size, then the compressed size. */
    private static final int BLOCK_HEADER_SIZE = 8;
    /** The largest block, compressed and uncompressed together, the check reads: a quarter of the heap. */
    private static final long MAX_BLOCK_SIZE = Runtime.getRuntime().maxMemory() / 4;
    /** The largest array a JVM allocates. */
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    private Dse51HintsFileCheck()
    {
    }

    /** What the read found: at most one of the three is set, none for a sound file. */
    public static final class Outcome
    {
        @Nullable
        public final String damaged;
        @Nullable
        public final String unverified;
        @Nullable
        public final String truncated;

        private Outcome(@Nullable String damaged, @Nullable String unverified, @Nullable String truncated)
        {
            this.damaged = damaged;
            this.unverified = unverified;
            this.truncated = truncated;
        }
    }

    private static final Outcome SOUND = new Outcome(null, null, null);

    private static Outcome damaged(String reason)
    {
        return new Outcome(reason, null, null);
    }

    /** A compressed block DSE 5.1.51 cannot read. */
    private static final class DamagedBlock extends IOException
    {
        DamagedBlock(String message)
        {
            super(message);
        }
    }

    /** A compressed block this JVM cannot hold or decompress. */
    private static final class UnreadableBlock extends IOException
    {
        UnreadableBlock(String message)
        {
            super(message);
        }
    }

    /** Reads the file, whose descriptor the caller has read; throws when it cannot be read. */
    public static Outcome check(Path file) throws IOException
    {
        return check(file, "DSE 5.1.51", "DSE 5.1");
    }

    /** As {@link #check(Path)}, for the DSE release {@code release} names in the reasons. */
    public static Outcome check(Path file, String release) throws IOException
    {
        return check(file, release, release);
    }

    private static Outcome check(Path file, String release, String compressionRelease) throws IOException
    {
        long fileSize = Files.size(file);
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file))))
        {
            int version = in.readInt();
            long timestamp = in.readLong();
            UUID hostId = new UUID(in.readLong(), in.readLong());
            int length = in.readInt();
            in.readInt(); // the checksum of the fields above
            byte[] parameters = new byte[length];
            in.readFully(parameters);
            in.readInt(); // the checksum of the parameters
            long descriptorSize = 4 + 8 + 16 + 4 + 4 + length + 4;

            String expected = hostId + "-" + timestamp + '-' + version + ".hints";
            if (!expected.equals(file.getFileName().toString()))
                return damaged("its descriptor names it " + expected);
            Map<String, Object> params = JsonUtils.fromJsonMap(parameters);
            if (params.containsKey("encryption"))
                return new Outcome(null, "its descriptor has an encryption parameter, which this check does not read",
                                   null);
            // DSE 5.1.51's descriptor reader fails on a null compression, and the node stops at start
            if (!params.containsKey("compression"))
                return readEntries(in, null);
            Object compression = params.get("compression");
            if (!(compression instanceof Map))
                return damaged("its compression " + compression + " is not a class with options");
            Object className = ((Map<?, ?>) compression).get(ParameterizedClass.CLASS_NAME);
            Object options = ((Map<?, ?>) compression).get(ParameterizedClass.PARAMETERS);
            if (options != null && !(options instanceof Map))
                return damaged("the options " + options + " of its compression are not a map");
            String name = className == null ? null : String.valueOf(className);
            String simpleName = name == null || name.isEmpty() ? null : Dse51HintsCompression.simpleName(name);
            if (simpleName != null && NodeInspector.isEncryptingCompressor(simpleName))
                return new Outcome(null, "its compressor " + name + " encrypts, and this software does not have it",
                                   null);
            // as DSE 5.1.51 reads them: without crc_check_chance, an option without a value at its default
            Map<String, String> textOptions = new LinkedHashMap<>();
            if (options != null)
                for (Map.Entry<?, ?> option : ((Map<?, ?>) options).entrySet())
                    textOptions.put(option.getKey() == null ? null : String.valueOf(option.getKey()),
                                    option.getValue() == null ? null : String.valueOf(option.getValue()));
            textOptions.remove(Dse51HintsCompression.CRC_CHECK_CHANCE);
            String refusal = Dse51HintsCompression.refusal(name, textOptions, compressionRelease);
            if (refusal != null)
                return damaged("its compression " + compression + " is not one " + release + " builds: " + refusal);
            textOptions.values().removeIf(value -> value == null);
            ICompressor compressor;
            try
            {
                compressor = CompressionParams.createCompressor(new ParameterizedClass(name, textOptions));
            }
            catch (RuntimeException | LinkageError e)
            {
                return new Outcome(null, "its compressor " + name + " cannot be built here: " + e, null);
            }
            return readEntries(in, new Blocks(in, compressor, descriptorSize, fileSize));
        }
    }

    /** The entries, as DSE 5.1.51 frames them, through the blocks of a compressed file if not null. */
    private static Outcome readEntries(DataInputStream file, @Nullable Blocks blocks) throws IOException
    {
        DataInputStream in = blocks == null ? file : new DataInputStream(blocks);
        long position = 0;
        int mismatches = 0;
        byte[] chunk = new byte[64 * 1024];
        try
        {
            for (int first = in.read(); first >= 0; first = in.read())
            {
                long entryStart = position;
                try
                {
                    int size = (first << 24) | (in.readUnsignedByte() << 16) | (in.readUnsignedByte() << 8) |
                               in.readUnsignedByte();
                    int sizeChecksum = in.readInt();
                    CRC32 crc = new CRC32();
                    FBUtilities.updateChecksumInt(crc, size);
                    if ((int) crc.getValue() != sizeChecksum)
                    {
                        String flaw = size == 0 && sizeChecksum == 0 ? "zeros after its last entry"
                                                                     : "an entry size whose checksum does not match";
                        return damaged(flaw + ", at byte " + entryStart + " of its entries");
                    }
                    if (size < 0)
                        return damaged("a negative entry size, at byte " + entryStart + " of its entries");
                    for (int left = size; left > 0; )
                    {
                        int read = Math.min(left, chunk.length);
                        in.readFully(chunk, 0, read);
                        crc.update(chunk, 0, read);
                        left -= read;
                    }
                    if ((int) crc.getValue() != in.readInt())
                        mismatches++;
                    position += 8 + size + 4;
                }
                catch (EOFException e)
                {
                    if (blocks != null && blocks.emptyBlockAt >= 0)
                        return afterEmptyBlock(blocks, mismatches);
                    return new Outcome(null, null, "a partial entry at byte " + entryStart + " of its entries" +
                                                   (mismatches == 0 ? "" : ", " + mismatches(mismatches)));
                }
            }
        }
        catch (DamagedBlock e)
        {
            return damaged(e.getMessage());
        }
        catch (UnreadableBlock e)
        {
            return new Outcome(null, e.getMessage(), null);
        }
        if (blocks != null && blocks.emptyBlockAt >= 0)
            return afterEmptyBlock(blocks, mismatches);
        return mismatches == 0 ? SOUND : new Outcome(null, null, mismatches(mismatches));
    }

    private static Outcome afterEmptyBlock(Blocks blocks, int mismatches)
    {
        return new Outcome(null, null, "the hints after an empty compressed block, at byte " + blocks.emptyBlockAt +
                                       " of the file" + (mismatches == 0 ? "" : ", " + mismatches(mismatches)));
    }

    private static String mismatches(int count)
    {
        return count + " hint(s) whose checksum does not match";
    }

    /** The uncompressed bytes of a compressed hints file, block by block, as DSE 5.1.51 reads them. */
    private static final class Blocks extends InputStream
    {
        private final DataInputStream file;
        private final ICompressor compressor;
        private final long fileSize;
        private long filePosition;
        private byte[] block = new byte[0];
        private int blockPosition;
        /** Where an empty block ended the read before the end of the file, -1 if none did. */
        private long emptyBlockAt = -1;

        Blocks(DataInputStream file, ICompressor compressor, long descriptorSize, long fileSize)
        {
            this.file = file;
            this.compressor = compressor;
            this.filePosition = descriptorSize;
            this.fileSize = fileSize;
        }

        @Override
        public int read() throws IOException
        {
            if (blockPosition == block.length && !nextBlock())
                return -1;
            return block[blockPosition++] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException
        {
            if (len == 0)
                return 0;
            if (blockPosition == block.length && !nextBlock())
                return -1;
            int read = Math.min(len, block.length - blockPosition);
            System.arraycopy(block, blockPosition, b, off, read);
            blockPosition += read;
            return read;
        }

        private boolean nextBlock() throws IOException
        {
            while (filePosition < fileSize) // an empty block reads as no data
            {
                long start = filePosition;
                String at = ", at byte " + start + " of the file";
                if (fileSize - filePosition < BLOCK_HEADER_SIZE)
                    throw new DamagedBlock("a compressed block cut short" + at);
                int uncompressedSize = file.readInt();
                int compressedSize = file.readInt();
                filePosition += BLOCK_HEADER_SIZE;
                if (uncompressedSize == 0 && compressedSize == 0)
                    throw new DamagedBlock("zeros after its last compressed block" + at);
                if (uncompressedSize < 0 || compressedSize <= 0)
                    throw new DamagedBlock("a compressed block of sizes " + uncompressedSize + " and " +
                                           compressedSize + at);
                if (fileSize - filePosition < compressedSize)
                    throw new DamagedBlock("a compressed block cut short" + at);
                if (uncompressedSize > MAX_ARRAY_SIZE || compressedSize > MAX_ARRAY_SIZE ||
                    (long) uncompressedSize + compressedSize > MAX_BLOCK_SIZE)
                    throw new UnreadableBlock("a compressed block of " + compressedSize + " bytes, " +
                                              uncompressedSize + " uncompressed" + at + ", above what this JVM holds");
                byte[] compressed = new byte[compressedSize];
                byte[] uncompressed = new byte[uncompressedSize];
                file.readFully(compressed);
                filePosition += compressedSize;
                int produced;
                try
                {
                    produced = compressor.uncompress(compressed, 0, compressedSize, uncompressed, 0);
                }
                catch (IOException | RuntimeException e)
                {
                    throw new DamagedBlock("a compressed block that cannot be decompressed" + at + ": " +
                                           e.getMessage());
                }
                catch (LinkageError e)
                {
                    throw new UnreadableBlock("a compressed block this JVM cannot decompress" + at + ": " + e);
                }
                if (produced == 0)
                {
                    // DSE 5.1.51's reader ends the file at an empty block
                    if (filePosition < fileSize)
                        emptyBlockAt = start;
                    return false;
                }
                block = produced == uncompressedSize ? uncompressed : Arrays.copyOf(uncompressed, produced);
                blockPosition = 0;
                return true;
            }
            return false;
        }
    }
}
