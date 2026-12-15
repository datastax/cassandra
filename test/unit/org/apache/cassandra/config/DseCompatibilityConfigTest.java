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

package org.apache.cassandra.config;

import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.DefaultCompressionSelector;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The DSE 6 compatibility mode: how it is derived from {@code storage_compatibility_mode} {@code DSE_6_8} or
 * {@code DSE_6_9}, and what it requires and forces. The unit test JVM runs with the default trie index format
 * version, {@code cc}, which {@code BtiFormat} reads once; every test starts with the trie version property absent
 * and restores it.
 */
public class DseCompatibilityConfigTest
{
    private static String trieVersionOfThisJvm;
    private StorageCompatibilityMode storageModeBefore;
    private Config.PaxosVariant paxosVariantBefore;
    private WithProperties trieVersionProperty;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
        trieVersionOfThisJvm = BtiFormat.getInstance().getLatestVersion().version;
    }

    @Before
    public void save()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        paxosVariantBefore = Paxos.getPaxosVariant();
        trieVersionProperty = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        Paxos.setPaxosVariant(paxosVariantBefore);
        trieVersionProperty.close();
    }

    private static Config dse6Config()
    {
        Config config = new Config();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        return config;
    }

    @Test
    public void defaultIsNoneAndChangesNothing()
    {
        Config config = new Config();
        boolean uuidIds = config.uuid_sstable_identifiers_enabled;
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DseCompatibilityConfig.apply(config);
        assertThat(DseCompat.enabled()).isFalse();
        assertThat(DseCompat.writesForDse6()).isFalse();
        assertThat(config.uuid_sstable_identifiers_enabled).isEqualTo(uuidIds);
        assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
        assertThat(DatabaseDescriptor.getStorageCompatibilityMode()).isEqualTo(StorageCompatibilityMode.NONE);
        // the trie version of this JVM is cc, and NONE does not care
        DseCompatibilityConfig.verifySSTableFormat();
    }

    @Test
    public void nullConfigOutsideTheDse6StorageModes()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DseCompatibilityConfig.apply(null);
        assertThat(DseCompat.enabled()).isFalse();
    }

    @Test
    public void modeIsDerivedFromTheStorageMode()
    {
        for (StorageCompatibilityMode storage : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storage);
            Config config = dse6Config();
            config.storage_compatibility_mode = storage;
            // the DSE 5.1 mode requires the big format
            if (storage.isDse51())
                config.sstable.selected_format = "big";
            DseCompatibilityConfig.apply(config);
            assertThat(DseCompat.enabled()).as(storage.name()).isEqualTo(storage.isDse());
            assertThat(DseCompat.isDse6()).as(storage.name()).isEqualTo(storage.isDse6());
            assertThat(DseCompat.writesForDse6()).as(storage.name()).isEqualTo(storage.isDse6());
        }
    }

    @Test
    public void dse6RequiresBtiFormat()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Config config = dse6Config();
        config.sstable.selected_format = "big";
        assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_6_8 requires sstable.selected_format bti, found big: " +
                    "DSE 6 only reads its own trie format");
    }

    /**
     * {@code commitlog_compression} and {@code hints_compression} in the DSE 6 mode: the compressors DSE 6 builds,
     * with the options it supports, are accepted; another class, option or value, and {@code crc_check_chance}, are
     * refused at startup, each key with its own text.
     */
    @Test
    public void dse6RefusesACompressionDse6CannotBuild()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                             StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String key : new String[]{ "commitlog_compression", "hints_compression" })
            {
                for (ParameterizedClass accepted : new ParameterizedClass[]{
                new ParameterizedClass("LZ4Compressor", null),
                new ParameterizedClass("org.apache.cassandra.io.compress.LZ4Compressor",
                                       Map.of("lz4_compressor_type", "high", "lz4_high_compressor_level", "17")),
                new ParameterizedClass("SnappyCompressor", Map.of()),
                new ParameterizedClass("DeflateCompressor", null) })
                    DseCompatibilityConfig.apply(dse6ConfigWith(mode, key, accepted));

                String file = key.startsWith("commitlog") ? "a commit log segment" : "a hints file";
                assertCompressionRefused(mode, key, "ZstdCompressor", Map.of(),
                                         "the class ZstdCompressor is not one DSE 6 builds");
                assertCompressionRefused(mode, key, "NoopCompressor", Map.of(),
                                         "the class NoopCompressor is not one DSE 6 builds");
                assertCompressionRefused(mode, key, "LZ4Compressor", Map.of("chunk_length_in_kb", "64"),
                                         "the option chunk_length_in_kb is not one LZ4Compressor supports in DSE 6");
                assertCompressionRefused(mode, key, "LZ4Compressor", Map.of("lz4_high_compressor_level", "18"),
                                         "the value 18 of lz4_high_compressor_level is not a number from 1 to 17");
                assertCompressionRefused(mode, key, "LZ4Compressor", Map.of("crc_check_chance", "1.0"),
                                         "the option crc_check_chance has no use in " + file);
            }
        }
    }

    /** Outside the DSE modes, and in DSE 5.1's for the commit log, which a rollback to DSE 5.1 does not replay. */
    @Test
    public void theOtherModesKeepAnyCommitLogCompression()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1,
                                                                             StorageCompatibilityMode.UPGRADING,
                                                                             StorageCompatibilityMode.NONE,
                                                                             StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            ParameterizedClass zstd = new ParameterizedClass("ZstdCompressor", Map.of());
            Config config = dse6ConfigWith(mode, "commitlog_compression", zstd);
            if (mode.isDse51())
                config.sstable.selected_format = "big";
            DseCompatibilityConfig.apply(config);
        }
    }

    private static Config dse6ConfigWith(StorageCompatibilityMode mode, String key, ParameterizedClass compression)
    {
        Config config = dse6Config();
        config.storage_compatibility_mode = mode;
        if (key.equals("commitlog_compression"))
            config.commitlog_compression = compression;
        else
            config.hints_compression = compression;
        return config;
    }

    private static void assertCompressionRefused(StorageCompatibilityMode mode, String key, String className,
                                                 Map<String, String> options, String problem)
    {
        String shown = className + (options.isEmpty() ? "" : " " + options);
        Config config = dse6ConfigWith(mode, key, new ParameterizedClass(className, options));
        assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
        .as(key + ": " + problem)
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode " + mode + " refuses " + key + ": DSE could not read what it writes " +
                    "after a rollback; found: " + shown + ": " + problem);
    }

    private static String paxosVariantRefusal(StorageCompatibilityMode mode, Config.PaxosVariant variant)
    {
        String reason = variant == Config.PaxosVariant.v1_without_linearizable_reads_or_rejected_writes
                        ? "with it SERIAL and LOCAL_SERIAL reads propose nothing, which breaks the linearizability of LWTs against the DSE nodes"
                        : "DSE 6 has no Paxos v2";
        return "storage_compatibility_mode " + mode + " requires paxos_variant v1, found " + variant + ": " + reason;
    }

    /**
     * In the DSE modes {@code paxos_state_purging} must be {@code legacy}, at startup and at runtime: the other
     * settings write the Paxos rows without the TTL DSE purges them by. The other modes accept every setting.
     */
    @Test
    public void dseRequiresLegacyPaxosStatePurging()
    {
        Config.PaxosStatePurging purgingBefore = DatabaseDescriptor.paxosStatePurging();
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9,
                                                                                 StorageCompatibilityMode.DSE_5_1 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                for (Config.PaxosStatePurging purging : new Config.PaxosStatePurging[]{
                     Config.PaxosStatePurging.gc_grace, Config.PaxosStatePurging.repaired })
                {
                    Config config = dse6Config();
                    config.storage_compatibility_mode = mode;
                    config.paxos_state_purging = purging;
                    String refusal = "storage_compatibility_mode " + mode + " requires paxos_state_purging legacy, " +
                                     "found " + purging + ": the other settings write the rows of system.paxos " +
                                     "without the TTL by which " + (mode.isDse51() ? "DSE 5.1" : "DSE 6") +
                                     " purges them";
                    assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
                    .isInstanceOf(ConfigurationException.class)
                    .hasMessage(refusal);
                    assertThatThrownBy(() -> StorageService.instance.setPaxosStatePurging(purging.name()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(refusal);
                }
                Config legacy = dse6Config();
                legacy.storage_compatibility_mode = mode;
                legacy.paxos_state_purging = Config.PaxosStatePurging.legacy;
                if (mode.isDse51())
                    legacy.sstable.selected_format = "big";
                DseCompatibilityConfig.apply(legacy);
                StorageService.instance.setPaxosStatePurging("legacy");
            }
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
            {
                if (mode.isDse())
                    continue;
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                for (Config.PaxosStatePurging purging : Config.PaxosStatePurging.values())
                {
                    DseCompatibilityConfig.checkPaxosStatePurgingAllowed(purging);
                    StorageService.instance.setPaxosStatePurging(purging.name());
                    assertThat(DatabaseDescriptor.paxosStatePurging()).isEqualTo(purging);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setPaxosStatePurging(purgingBefore);
        }
    }

    @Test
    public void dse6RequiresPaxosV1()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        int refused = 0;
        for (Config.PaxosVariant variant : Config.PaxosVariant.values())
        {
            if (variant == Config.PaxosVariant.v1)
                continue;
            Config config = dse6Config();
            config.paxos_variant = variant;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(paxosVariantRefusal(StorageCompatibilityMode.DSE_6_8, variant));
            refused++;
        }
        // v1_without_linearizable_reads_or_rejected_writes and the three v2 variants
        assertThat(refused).isEqualTo(Config.PaxosVariant.values().length - 1).isEqualTo(4);

        // the refusal names the storage mode of the node
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        Config dse69 = dse6Config();
        dse69.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_9;
        dse69.paxos_variant = Config.PaxosVariant.v2;
        assertThatThrownBy(() -> DseCompatibilityConfig.apply(dse69))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(paxosVariantRefusal(StorageCompatibilityMode.DSE_6_9, Config.PaxosVariant.v2));
    }

    @Test
    public void dse6AcceptsPaxosV1()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Config config = dse6Config();
        config.paxos_variant = Config.PaxosVariant.v1;
        DseCompatibilityConfig.apply(config);
        assertThat(DseCompat.enabled()).isTrue();
        // and at runtime (the variant is changed before the mode only to make setting v1 an actual change)
        Paxos.setPaxosVariant(Config.PaxosVariant.v1);
        assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
        assertThat(DatabaseDescriptor.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
    }

    @Test
    public void noneAcceptsEveryPaxosVariant()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        for (Config.PaxosVariant variant : Config.PaxosVariant.values())
        {
            Config config = new Config();
            config.paxos_variant = variant;
            DseCompatibilityConfig.apply(config);
            assertThat(DseCompat.enabled()).isFalse();
            // and at runtime
            Paxos.setPaxosVariant(variant);
            assertThat(Paxos.getPaxosVariant()).isEqualTo(variant);
            assertThat(DatabaseDescriptor.getPaxosVariant()).isEqualTo(variant);
        }
    }

    @Test
    public void dse6RefusesAnotherTrieVersionProperty()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "cc"))
        {
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(dse6Config()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_6_8 requires trie index format version bb, but " +
                        "cassandra.trie_index_format_version=cc: DSE 6 cannot read newer trie indexes");
        }
    }

    /**
     * The refusal of a custom compression selector, also asserted for tools by
     * {@link DseCompatibilityConfigToolTest}.
     */
    static String compressionSelectorRefusal(String selectorClass)
    {
        return "storage_compatibility_mode DSE_6_8 requires the default compression selector, but " +
               "cassandra.sstable.compression.selector.class=" + selectorClass + ": that class chooses the compressor of new " +
               "tables, flushes and compactions, which DSE 6 is not known to read; remove " +
               "-Dcassandra.sstable.compression.selector.class from the JVM options (conf/jvm-server.options or " +
               "JVM_EXTRA_OPTS for the node, conf/jvm-clients.options or JVM_OPTS for a tool), then restart the node or " +
               "run the tool again";
    }

    /**
     * The refusal of a flush compression other than fast and table, also asserted for tools by
     * {@link DseCompatibilityConfigToolTest}.
     */
    static String flushCompressionRefusal(Config.FlushCompression flushCompression, String compressor)
    {
        return "storage_compatibility_mode DSE_6_8 requires flush_compression fast or table, found " +
               flushCompression + ": " +
               "flushes would write sstables compressed with " + compressor + ", which DSE 6 is not known to read; " +
               "set flush_compression: fast in conf/cassandra.yaml, then restart the node or run the tool again";
    }

    @Test
    public void dse6RefusesACustomCompressionSelector()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try (WithProperties properties = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, "org.example.CustomSelector"))
        {
            Config config = dse6Config();
            config.uuid_sstable_identifiers_enabled = true;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(compressionSelectorRefusal("org.example.CustomSelector"));
            // refused before anything is set or forced
            assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
            assertThat(config.uuid_sstable_identifiers_enabled).isTrue();

            // NONE does not care
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            DseCompatibilityConfig.apply(new Config());
            assertThat(DseCompat.enabled()).isFalse();
        }
    }

    @Test
    public void dse6AcceptsTheDefaultCompressionSelector()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        for (String selector : new String[]{ "", DefaultCompressionSelector.class.getName() })
        {
            try (WithProperties properties = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, selector))
            {
                DseCompatibilityConfig.apply(dse6Config());
                assertThat(DseCompat.enabled()).isTrue();
            }
        }
    }

    @Test
    public void dse6RefusesAdaptiveAndNoFlushCompression()
    {
        Map<Config.FlushCompression, String> refused = Map.of(Config.FlushCompression.adaptive, "AdaptiveCompressor",
                                                              Config.FlushCompression.none, "NoopCompressor");
        for (Map.Entry<Config.FlushCompression, String> flushCompression : refused.entrySet())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            Config config = dse6Config();
            config.flush_compression = flushCompression.getKey();
            config.uuid_sstable_identifiers_enabled = true;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(flushCompressionRefusal(flushCompression.getKey(), flushCompression.getValue()));
            // refused before anything is set or forced
            assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
            assertThat(config.uuid_sstable_identifiers_enabled).isTrue();

            // NONE does not care
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            config.storage_compatibility_mode = StorageCompatibilityMode.NONE;
            DseCompatibilityConfig.apply(config);
            assertThat(DseCompat.enabled()).isFalse();
        }
    }

    @Test
    public void dse6AcceptsFastAndTableFlushCompression()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Config.FlushCompression[] accepted = { null, Config.FlushCompression.fast, Config.FlushCompression.table };
        for (Config.FlushCompression flushCompression : accepted)
        {
            Config config = dse6Config();
            config.flush_compression = flushCompression;
            DseCompatibilityConfig.apply(config);
            assertThat(DseCompat.enabled()).isTrue();
        }
    }

    @Test
    public void dse6WithMatchingSettings()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Config config = dse6Config();
        config.uuid_sstable_identifiers_enabled = true;
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION,
                                                                  DSE_6_TRIE_INDEX_FORMAT_VERSION))
        {
            DseCompatibilityConfig.apply(config);
            assertThat(DseCompat.enabled()).isTrue();
            assertThat(DseCompat.writesForDse6()).isTrue();
            // forced, not refused
            assertThat(config.uuid_sstable_identifiers_enabled).isFalse();

            // the format of this JVM was initialised with cc before the mode applied: the property came too late and
            // the node must say so (the positive path is DseCompatibilityConfigToolTest and Dse6ModeSmokeTest)
            assertThat(trieVersionOfThisJvm).isEqualTo("cc");
            assertThatThrownBy(DseCompatibilityConfig::verifySSTableFormat)
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_6_8 requires trie index format version bb, but the format " +
                        "was already initialised with cc; start with " +
                        "-Dcassandra.trie_index_format_version=bb");
        }
    }

    @Test
    public void formatVerificationIsSilentInNoneMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DseCompatibilityConfig.verifySSTableFormat();
    }

    @Test
    public void removedYamlKeyIsRefused()
    {
        // the loader refuses a key Config does not have, like any other unknown setting
        Map<String, Object> yaml = Map.of("internode_compatibility_mode", "DSE_6");
        assertThatThrownBy(() -> YamlConfigurationLoader.fromMap(yaml, Config.class))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("Invalid yaml. Please remove properties [internode_compatibility_mode] from your cassandra.yaml");
    }

    @Test
    public void clientPropertyAcceptsTheDseStorageModesOnly()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            try (WithProperties properties = new WithProperties().set(CLIENT_STORAGE_COMPATIBILITY_MODE, mode.name()))
            {
                if (mode.isDse())
                    assertThat(DseCompatibilityConfig.clientStorageCompatibilityMode()).isEqualTo(mode);
                else
                    assertThatThrownBy(DseCompatibilityConfig::clientStorageCompatibilityMode)
                    .isInstanceOf(ConfigurationException.class)
                    .hasMessage("cassandra.client.storage_compatibility_mode: " + mode + " is not accepted, " +
                                "expected DSE_6_8, DSE_6_9 or DSE_5_1");
            }
        }
        try (WithProperties properties = new WithProperties().set(CLIENT_STORAGE_COMPATIBILITY_MODE, "dse6"))
        {
            assertThatThrownBy(DseCompatibilityConfig::clientStorageCompatibilityMode)
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("cassandra.client.storage_compatibility_mode: dse6 is not accepted, expected DSE_6_8, " +
                        "DSE_6_9 or DSE_5_1");
        }
    }

    @Test
    public void dse6SetsTheTrieVersionPropertyWhenAbsent()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        // the property is absent (cleared before every test)
        assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
        Logger logger = (Logger) LoggerFactory.getLogger(DseCompatibilityConfig.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            DseCompatibilityConfig.apply(dse6Config());
            assertThat(DseCompat.enabled()).isTrue();
            assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isTrue();
            assertThat(TRIE_INDEX_FORMAT_VERSION.getString()).isEqualTo("bb");
            assertThat(appender.list)
            .anyMatch(e -> e.getLevel() == Level.INFO &&
                           e.getFormattedMessage().equals(trieVersionSetMessage()));

            // already set: nothing to log
            appender.list.clear();
            DseCompatibilityConfig.apply(dse6Config());
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().contains(TRIE_INDEX_FORMAT_VERSION.getKey()));
        }
        finally
        {
            logger.detachAppender(appender);
        }
    }

    /** The INFO line of the DSE 6 mode ({@code DSE_6_8}) when it sets the trie version property, which was not set. */
    static String trieVersionSetMessage()
    {
        return "storage_compatibility_mode DSE_6_8 sets " + TRIE_INDEX_FORMAT_VERSION.getKey() +
               "=bb, which was not set: DSE 6 cannot read newer trie indexes";
    }

    @Test
    public void dse6WarnsWhenForcingNumericGenerations()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Logger logger = (Logger) LoggerFactory.getLogger(DseCompatibilityConfig.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION,
                                                                  DSE_6_TRIE_INDEX_FORMAT_VERSION))
        {
            Config config = dse6Config();
            config.uuid_sstable_identifiers_enabled = true;
            DseCompatibilityConfig.apply(config);
            assertThat(config.uuid_sstable_identifiers_enabled).isFalse();
            assertThat(appender.list)
            .anyMatch(e -> e.getLevel() == Level.WARN &&
                           e.getFormattedMessage().equals("storage_compatibility_mode DSE_6_8 forces " +
                                                          "uuid_sstable_identifiers_enabled off: DSE 6 only parses " +
                                                          "numeric sstable generations"));

            // already off: nothing to warn about
            appender.list.clear();
            DseCompatibilityConfig.apply(dse6Config());
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().contains("uuid_sstable_identifiers_enabled"));
        }
        finally
        {
            logger.detachAppender(appender);
        }
    }

    @Test
    public void runtimePaxosVariantChangeIsRefusedInDse6()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v1);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        for (Config.PaxosVariant variant : Config.PaxosVariant.values())
        {
            if (variant == Config.PaxosVariant.v1)
                continue;
            String refusal = paxosVariantRefusal(StorageCompatibilityMode.DSE_6_8, variant);
            assertThatThrownBy(() -> Paxos.setPaxosVariant(variant))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage(refusal);
            assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
            assertThat(DatabaseDescriptor.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);

            // the startup refusal says the same: one text for both paths
            Config config = dse6Config();
            config.paxos_variant = variant;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(refusal);
        }
    }
}
