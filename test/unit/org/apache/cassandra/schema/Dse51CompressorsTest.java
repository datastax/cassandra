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

package org.apache.cassandra.schema;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.EncryptorTest;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseCompatRefusalsCounters;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * In {@code storage_compatibility_mode: DSE_5_1} the node refuses to start while a table is compressed with a
 * compressor DSE 5.1 does not read, or encrypted, and a schema change making one; LZ4, Snappy, Deflate and no
 * compression are accepted, and the other modes check nothing.
 */
public class Dse51CompressorsTest extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DseCompatRefusalsCounters.clear();
    }

    private List<String> unreadable()
    {
        return Dse51Compressors.unreadable(List.of(Schema.instance.getKeyspaceMetadata(KEYSPACE)));
    }

    /** A table of two int columns compressed as {@code compression} says. */
    private String createTableCompressedWith(String compression)
    {
        return createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = " + compression);
    }

    @Test
    public void theCompressorsDse51ReadsAreAccepted()
    {
        createTableCompressedWith("{'class': 'LZ4Compressor'}");
        createTableCompressedWith("{'class': 'SnappyCompressor'}");
        createTableCompressedWith("{'class': 'DeflateCompressor'}");
        createTableCompressedWith("{'enabled': false}");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertThat(unreadable()).isEmpty();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatCode(Dse51Compressors::verifyAtStartup).doesNotThrowAnyException();
    }

    /** A view has its own compression, which can differ from its base table's. */
    @Test
    public void aViewIsCheckedLikeATable() throws Throwable
    {
        TableMetadata base = TableMetadata.builder(KEYSPACE, "vbase")
                                          .addPartitionKeyColumn("k", Int32Type.instance)
                                          .addRegularColumn("v", Int32Type.instance)
                                          .build();
        TableMetadata view = TableMetadata.builder(KEYSPACE, "vview")
                                          .kind(TableMetadata.Kind.VIEW)
                                          .addPartitionKeyColumn("v", Int32Type.instance)
                                          .addClusteringColumn("k", Int32Type.instance)
                                          .compression(CompressionParams.zstd())
                                          .build();
        ViewMetadata viewMetadata = new ViewMetadata(base.id, base.name, true,
                                                     WhereClause.parse("k IS NOT NULL AND v IS NOT NULL"), view);
        KeyspaceMetadata keyspace = KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of(base),
                                                            Views.builder().put(viewMetadata)
                                                                 .build(), Types.none(), UserFunctions.none());
        assertThat(Dse51Compressors.unreadable(List.of(keyspace)))
            .containsExactly(KEYSPACE + ".vview (ZstdCompressor)");
    }

    /**
     * A table compressed with a compressor DSE 5.1 does not read refuses the start in DSE_5_1 only. The tables are made
     * readable again without the mode: in DSE_5_1 every schema change is refused while a table is unreadable, a state
     * the start refuses, so fixing such a table under allow_ddl in the mode is not tested.
     */
    @Test
    public void anotherCompressorRefusesTheStartInDse51ModeOnly() throws Throwable
    {
        String zstd = createTableCompressedWith("{'class': 'ZstdCompressor'}");
        String noop = createTableCompressedWith("{'class': 'NoopCompressor'}");
        createTableCompressedWith("{'class': 'LZ4Compressor'}");
        List<String> expected = List.of(KEYSPACE + '.' + noop + " (NoopCompressor)",
                                        KEYSPACE + '.' + zstd + " (ZstdCompressor)");
        assertThat(unreadable()).containsExactlyInAnyOrderElementsOf(expected).isSorted();

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                             StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatCode(Dse51Compressors::verifyAtStartup).as(mode.name()).doesNotThrowAnyException();
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatThrownBy(Dse51Compressors::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage("storage_compatibility_mode DSE_5_1 refuses starting with compressors DSE 5.1 does not read: " +
                    "DSE could not read what it writes after a rollback; found: " + unreadable())
        .satisfies(e -> assertThat(((StartupException) e).returnCode).isEqualTo(StartupException.ERR_WRONG_CONFIG));

        // altered to a compressor DSE 5.1 reads, or dropped: the start is accepted
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        execute(String.format("ALTER TABLE %s.%s WITH compression = {'class': 'SnappyCompressor'}", KEYSPACE, zstd));
        execute(String.format("DROP TABLE %s.%s", KEYSPACE, noop));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatCode(Dse51Compressors::verifyAtStartup).doesNotThrowAnyException();
    }

    /**
     * In the DSE 5.1 mode a schema change that compresses a table with a compressor DSE 5.1 does not read is refused,
     * even with {@code allow_ddl}; not in another mode.
     */
    @Test
    public void aSchemaChangeToACompressorDse51DoesNotReadIsRefused() throws Throwable
    {
        String table = createTableCompressedWith("{'class': 'LZ4Compressor'}");
        String refused = "storage_compatibility_mode DSE_5_1 refuses compressors DSE 5.1 does not read: DSE could " +
                         "not read what it writes after a rollback; found: ";
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            assertThatThrownBy(() -> execute("ALTER TABLE %s WITH compression = {'class': 'ZstdCompressor'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(refused + '[' + KEYSPACE + '.' + table + " (ZstdCompressor)]");
            assertThatThrownBy(() -> execute("CREATE TABLE " + KEYSPACE + ".dse51_noop (k int PRIMARY KEY) " +
                                             "WITH compression = {'class': 'NoopCompressor'}"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(refused + '[' + KEYSPACE + ".dse51_noop (NoopCompressor)]");
            String encrypted = "{'class': 'Encryptor', 'cipher_algorithm': 'AES/ECB/PKCS5Padding', " +
                               "'secret_key_strength': 128, 'key_provider': '" +
                               EncryptorTest.KeyProviderFactoryStub.class.getName() + "'}";
            assertThatThrownBy(() -> execute("ALTER TABLE %s WITH compression = " + encrypted))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(refused + '[' + KEYSPACE + '.' + table + " (Encryptor, encrypted)]");
            assertThat(DseCompatRefusals.count("compressors DSE 5.1 does not read")).isEqualTo(3);

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            execute("ALTER TABLE %s WITH compression = {'class': 'ZstdCompressor'}");
        }
        assertThat(unreadable()).hasSize(1);
    }

    /** A compressor class of another package is named in full, so that it is not taken for one DSE 5.1 reads. */
    @Test
    public void aCompressorOfAnotherPackageIsNamedInFull()
    {
        String custom = PassThroughCompressor.class.getName();
        String table = createTableCompressedWith("{'class': '" + custom + "'}");
        assertThat(unreadable()).containsExactly(KEYSPACE + '.' + table + " (" + custom + ')');
    }

    @Test
    public void anEncryptedTableIsNamedAsSuch()
    {
        String encrypted = createTableCompressedWith("{'class': 'Encryptor', " +
                                                     "'cipher_algorithm': 'AES/ECB/PKCS5Padding', " +
                                                     "'secret_key_strength': 128, 'key_provider': '" +
                                                     EncryptorTest.KeyProviderFactoryStub.class.getName() + "'}");
        assertThat(unreadable()).containsExactly(KEYSPACE + '.' + encrypted + " (Encryptor, encrypted)");
    }

    /** A compressor outside {@code org.apache.cassandra.io.compress} that copies its input; no test runs it. */
    public static class PassThroughCompressor implements ICompressor
    {
        public static PassThroughCompressor create(Map<String, String> options)
        {
            return new PassThroughCompressor();
        }

        @Override
        public int initialCompressedBufferLength(int chunkLength)
        {
            return chunkLength;
        }

        @Override
        public int uncompress(byte[] input, int inputOffset, int inputLength, byte[] output, int outputOffset)
        {
            System.arraycopy(input, inputOffset, output, outputOffset, inputLength);
            return inputLength;
        }

        @Override
        public void compress(ByteBuffer input, ByteBuffer output)
        {
            output.put(input);
        }

        @Override
        public void uncompress(ByteBuffer input, ByteBuffer output)
        {
            output.put(input);
        }

        @Override
        public BufferType preferredBufferType()
        {
            return BufferType.ON_HEAP;
        }

        @Override
        public boolean supports(BufferType bufferType)
        {
            return true;
        }

        @Override
        public Set<String> supportedOptions()
        {
            return Set.of();
        }
    }
}
