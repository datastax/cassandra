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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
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
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.DefaultCompressionSelector;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What {@code storage_compatibility_mode: DSE_5_1} requires and forces on the node: the big sstable format,
 * {@code paxos_variant: v1} at startup and at run time, the default compression selector,
 * {@code flush_compression} {@code fast} or {@code table}, and numeric sstable generations. The tool and client paths
 * are {@link Dse51ModeToolTest} and {@link Dse51ModeClientTest}.
 */
public class Dse51ModeConfigTest
{
    private StorageCompatibilityMode storageModeBefore;
    private Config.PaxosVariant paxosVariantBefore;
    private WithProperties trieVersionProperty;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void save()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        paxosVariantBefore = Paxos.getPaxosVariant();
        trieVersionProperty = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_5_1);
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        Paxos.setPaxosVariant(paxosVariantBefore);
        trieVersionProperty.close();
    }

    /** A configuration the DSE_5_1 mode accepts as it is. */
    static Config dse51Config()
    {
        Config config = new Config();
        config.storage_compatibility_mode = DSE_5_1;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = "big";
        return config;
    }

    @Test
    public void dse51WithMatchingSettings()
    {
        Config config = dse51Config();
        DseCompatibilityConfig.apply(config);
        assertThat(DSE_5_1.isDse()).isTrue();
        assertThat(DSE_5_1.isDse6()).isFalse();
        // nothing of the DSE 6 mode but the pre-4.0 dialect: no trie version
        assertThat(TRIE_INDEX_FORMAT_VERSION.isPresent()).isFalse();
        assertThat(DseCompat.enabled()).isTrue();
        assertThat(DseCompat.isDse6()).isFalse();
        assertThat(DseCompat.isPre40Layout(MessagingService.VERSION_3014)).isTrue();
        assertThat(DseCompat.writesForDse6()).isFalse();
        // the transaction logs and histograms of DSE_5_1
        assertThat(DseCompat.writesForDse()).isTrue();
        assertThat(DseCompat.writesForDse51()).isTrue();
        assertThat(config.sstable.selected_format).isEqualTo("big");
    }

    /** This JVM loaded the big format outside the mode: the node refuses to start rather than write that version. */
    @Test
    public void aBigFormatLoadedBeforeTheModeIsRefused()
    {
        SSTableFormat<?, ?> formatBefore = DatabaseDescriptor.getSelectedSSTableFormat();
        SSTableFormat<?, ?> big = DatabaseDescriptor.getSSTableFormats().get(BigFormat.NAME);
        String loaded = big.getLatestVersion().version;
        assertThat(loaded).isNotEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
        DatabaseDescriptor.setSelectedSSTableFormat(big);
        try
        {
            assertThatThrownBy(DseCompatibilityConfig::verifySSTableFormat)
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_5_1 requires sstable version me, but the format was already " +
                        "initialised with " + loaded);
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(formatBefore);
        }
    }

    /** The refusal of a checksum type other than CRC32, also asserted for tools by {@link Dse51ModeToolTest}. */
    static String checksumTypeRefusal(String found)
    {
        return "storage_compatibility_mode DSE_5_1 requires the sstable checksum type CRC32, found " + found +
               ": DSE 5.1 only reads the digest Digest.crc32; remove -D" + SSTABLE_CHECKSUM_TYPE.getKey() +
               " from the JVM options (conf/jvm-server.options or JVM_EXTRA_OPTS for the node, " +
               "conf/jvm-clients.options or JVM_OPTS for a tool), then restart the node or run the tool again";
    }

    @Test
    public void dse51RequiresTheChecksumTypeCrc32()
    {
        for (String type : new String[]{ "CRC32C", "ADLER32" })
        {
            try (WithProperties properties = new WithProperties().set(SSTABLE_CHECKSUM_TYPE, type))
            {
                Config config = dse51Config();
                config.uuid_sstable_identifiers_enabled = true;
                assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
                .as(type)
                .isInstanceOf(ConfigurationException.class)
                .hasMessage(checksumTypeRefusal(type));
                // refused before anything of the configuration is changed
                assertThat(config.uuid_sstable_identifiers_enabled).isTrue();
            }
        }
        // the default, and CRC32 spelled in any case, as the writers read it
        for (String type : new String[]{ "CRC32", "crc32" })
        {
            try (WithProperties properties = new WithProperties().set(SSTABLE_CHECKSUM_TYPE, type))
            {
                DseCompatibilityConfig.apply(dse51Config());
            }
        }
    }

    @Test
    public void dse51RefusesTransientReplication()
    {
        Config config = dse51Config();
        config.transient_replication_enabled = true;
        assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_5_1 refuses transient_replication_enabled: DSE could not read " +
                    "what it writes after a rollback");
    }

    @Test
    public void dse51RequiresTheBigFormat()
    {
        // bti, also when it is the default of an sstable section that does not name a format
        for (String format : new String[]{ "bti", null, "" })
        {
            Config config = dse51Config();
            config.sstable.selected_format = format;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
            .as("%s", format)
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(bigFormatRefusal("bti"));
        }
        assertThatThrownBy(() -> DseCompatibilityConfig.apply(null)).hasMessage(bigFormatRefusal("bti"));
    }

    /** The refusal of another format than big, also asserted for tools by {@link Dse51ModeToolTest}. */
    static String bigFormatRefusal(String found)
    {
        return "storage_compatibility_mode DSE_5_1 requires sstable.selected_format big, found " + found +
               ": DSE 5.1 only reads the big format";
    }

    @Test
    public void dse51RequiresPaxosV1AtStartupAndAtRuntime()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v1);
        for (Config.PaxosVariant variant : Config.PaxosVariant.values())
        {
            if (variant == Config.PaxosVariant.v1)
                continue;
            String refusal = paxosVariantRefusal(DSE_5_1, variant);
            Config config = dse51Config();
            config.paxos_variant = variant;
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config)).hasMessage(refusal);
            assertThatThrownBy(() -> Paxos.setPaxosVariant(variant)).hasMessage(refusal);
            // the MBean operation: the guards of the upgrade refuse the Paxos v2 variants first
            String mbeanRefusal = variant.name().startsWith("v2")
                                  ? "storage_compatibility_mode DSE_5_1 refuses changing paxos_variant to " + variant +
                                    ": it is not available while the upgrade from DSE is in progress"
                                  : refusal;
            assertThatThrownBy(() -> StorageProxy.instance.setPaxosVariant(variant.name())).hasMessage(mbeanRefusal);
            assertThat(Paxos.getPaxosVariant()).isEqualTo(Config.PaxosVariant.v1);
        }
        StorageProxy.instance.setPaxosVariant(Config.PaxosVariant.v1.name());

        // the same check names DSE 6 in the DSE 6 mode
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        assertThatThrownBy(() -> Paxos.setPaxosVariant(Config.PaxosVariant.v2))
        .hasMessage(paxosVariantRefusal(DSE_6_8, Config.PaxosVariant.v2));
    }

    private static String paxosVariantRefusal(StorageCompatibilityMode mode, Config.PaxosVariant variant)
    {
        String reason = variant == Config.PaxosVariant.v1_without_linearizable_reads_or_rejected_writes
                        ? "with it SERIAL and LOCAL_SERIAL reads propose nothing, which breaks the linearizability " +
                          "of LWTs against the DSE nodes"
                        : (mode.isDse6() ? "DSE 6" : "DSE 5.1") + " has no Paxos v2";
        return "storage_compatibility_mode " + mode + " requires paxos_variant v1, found " + variant + ": " + reason;
    }

    @Test
    public void dse51RefusesACustomCompressionSelector()
    {
        String custom = "org.example.CustomSelector";
        try (WithProperties properties = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, custom))
        {
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(dse51Config()))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(compressionSelectorRefusal(custom));
        }
        for (String selector : new String[]{ "", DefaultCompressionSelector.class.getName() })
        {
            try (WithProperties properties = new WithProperties().set(SSTABLE_COMPRESSION_SELECTOR_CLASS, selector))
            {
                DseCompatibilityConfig.apply(dse51Config());
            }
        }
    }

    /** The refusal of a custom compression selector, also asserted for tools by {@link Dse51ModeToolTest}. */
    static String compressionSelectorRefusal(String selectorClass)
    {
        return "storage_compatibility_mode DSE_5_1 requires the default compression selector, but " +
               "cassandra.sstable.compression.selector.class=" + selectorClass + ": that class chooses the " +
               "compressor of new tables, flushes and compactions, which DSE 5.1 is not known to read; remove " +
               "-Dcassandra.sstable.compression.selector.class from the JVM options (conf/jvm-server.options or " +
               "JVM_EXTRA_OPTS for the node, conf/jvm-clients.options or JVM_OPTS for a tool), then restart the " +
               "node or run the tool again";
    }

    /** The refusal of a flush compression other than fast and table, also asserted by {@link Dse51ModeToolTest}. */
    static String flushCompressionRefusal(Config.FlushCompression flushCompression, String compressor)
    {
        return "storage_compatibility_mode DSE_5_1 requires flush_compression fast or table, found " +
               flushCompression + ": flushes would write sstables compressed with " + compressor + ", which " +
               "DSE 5.1 is not known to read; set flush_compression: fast in conf/cassandra.yaml, then restart the " +
               "node or run the tool again";
    }

    @Test
    public void dse51RefusesAdaptiveAndNoFlushCompression()
    {
        Map<Config.FlushCompression, String> refused = Map.of(Config.FlushCompression.adaptive, "AdaptiveCompressor",
                                                              Config.FlushCompression.none, "NoopCompressor");
        for (Map.Entry<Config.FlushCompression, String> flushCompression : refused.entrySet())
        {
            Config config = dse51Config();
            config.flush_compression = flushCompression.getKey();
            assertThatThrownBy(() -> DseCompatibilityConfig.apply(config))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage(flushCompressionRefusal(flushCompression.getKey(), flushCompression.getValue()));
        }
        for (Config.FlushCompression accepted : new Config.FlushCompression[]{ null, Config.FlushCompression.fast,
                                                                              Config.FlushCompression.table })
        {
            Config config = dse51Config();
            config.flush_compression = accepted;
            DseCompatibilityConfig.apply(config);
        }
    }

    @Test
    public void dse51ForcesNumericGenerations()
    {
        Config config = dse51Config();
        config.uuid_sstable_identifiers_enabled = true;
        assertThat(logs(() -> DseCompatibilityConfig.apply(config)))
        .containsExactly("WARN storage_compatibility_mode DSE_5_1 forces uuid_sstable_identifiers_enabled off: " +
                         "DSE 5.1 only parses numeric sstable generations");
        assertThat(config.uuid_sstable_identifiers_enabled).isFalse();
        // already off: nothing to warn about
        assertThat(logs(() -> DseCompatibilityConfig.apply(dse51Config()))).isEmpty();
    }

    @Test
    public void anotherStorageModeChecksNothingOfDse51()
    {
        for (StorageCompatibilityMode other : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1,
                                                                              StorageCompatibilityMode.UPGRADING,
                                                                              StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(other);
            Config bti = dse51Config();
            bti.storage_compatibility_mode = other;
            bti.sstable.selected_format = "bti";
            bti.paxos_variant = Config.PaxosVariant.v2;
            bti.uuid_sstable_identifiers_enabled = true;
            DseCompatibilityConfig.apply(bti);
            assertThat(DseCompat.isDse51()).isFalse();
            assertThat(bti.sstable.selected_format).isEqualTo("bti");
            assertThat(bti.uuid_sstable_identifiers_enabled).isTrue();
        }
    }

    /** The WARN and INFO lines of {@link DseCompatibilityConfig} while {@code action} runs, as "LEVEL message". */
    private static List<String> logs(Runnable action)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(DseCompatibilityConfig.class);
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
        List<String> lines = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
            if (event.getLevel().isGreaterOrEqual(Level.INFO))
                lines.add(event.getLevel() + " " + event.getFormattedMessage());
        return lines;
    }

    private static Config dse51ConfigWithHintsCompression(String className, Map<String, String> options)
    {
        Config config = dse51Config();
        config.hints_compression = new ParameterizedClass(className, options);
        return config;
    }

    private static String hintsCompressionRefusal(String shown, String problem)
    {
        return "storage_compatibility_mode DSE_5_1 refuses hints_compression: DSE could not read what it writes " +
               "after a rollback; found: " + shown + ": " + problem;
    }

    private static void assertHintsCompressionRefused(String className, Map<String, String> options, String problem)
    {
        String shown = className + (options == null || options.isEmpty() ? "" : " " + options);
        assertThatThrownBy(() -> DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression(className, options)))
        .as(problem)
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(hintsCompressionRefusal(shown, problem));
    }

    /**
     * {@code hints_compression} in the mode: the compressors DSE 5.1 builds, by the short name or under
     * {@code org.apache.cassandra.io.compress}, with the options it supports, are accepted; any other class, option or
     * value, an option without a name or a value, and {@code crc_check_chance} are refused.
     */
    @Test
    public void dse51RefusesAHintsCompressionDse51CannotBuild()
    {
        DseCompatibilityConfig.apply(dse51Config());
        DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression("LZ4Compressor", null));
        DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression("LZ4Compressor", Map.of()));
        DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression("org.apache.cassandra.io.compress.LZ4Compressor",
                                                                     Map.of("lz4_compressor_type", "high",
                                                                            "lz4_high_compressor_level", "17")));
        DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression("LZ4Compressor",
                                                                     Map.of("lz4_compressor_type", "fast",
                                                                            "lz4_high_compressor_level", "1")));
        DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression("SnappyCompressor", Map.of()));
        String deflate = "org.apache.cassandra.io.compress.DeflateCompressor";
        DseCompatibilityConfig.apply(dse51ConfigWithHintsCompression(deflate, null));

        Map<String, String[]> refused = new LinkedHashMap<>();
        refused.put("the class ZstdCompressor is not one DSE 5.1 builds", new String[]{ "ZstdCompressor" });
        refused.put("the class com.example.LZ4Compressor is not one DSE 5.1 builds",
                    new String[]{ "com.example.LZ4Compressor" });
        refused.put("the class org.apache.cassandra.io.compress.sub.LZ4Compressor is not one DSE 5.1 builds",
                    new String[]{ "org.apache.cassandra.io.compress.sub.LZ4Compressor" });
        refused.put("the class lz4compressor is not one DSE 5.1 builds", new String[]{ "lz4compressor" });
        refused.put("it names no class", new String[]{ "" });
        refused.put("the option chunk_length_in_kb is not one LZ4Compressor supports in DSE 5.1",
                    new String[]{ "LZ4Compressor", "chunk_length_in_kb", "64" });
        refused.put("the option lz4_compressor_type is not one SnappyCompressor supports in DSE 5.1",
                    new String[]{ "SnappyCompressor", "lz4_compressor_type", "fast" });
        refused.put("the option chunk_length_in_kb is not one DeflateCompressor supports in DSE 5.1",
                    new String[]{ "DeflateCompressor", "chunk_length_in_kb", "16" });
        refused.put("the value HIGH of lz4_compressor_type is not fast or high",
                    new String[]{ "LZ4Compressor", "lz4_compressor_type", "HIGH" });
        refused.put("the value 0 of lz4_high_compressor_level is not a number from 1 to 17",
                    new String[]{ "LZ4Compressor", "lz4_high_compressor_level", "0" });
        refused.put("the value 18 of lz4_high_compressor_level is not a number from 1 to 17",
                    new String[]{ "LZ4Compressor", "lz4_high_compressor_level", "18" });
        refused.put("the value nine of lz4_high_compressor_level is not a number from 1 to 17",
                    new String[]{ "LZ4Compressor", "lz4_high_compressor_level", "nine" });
        refused.put("the option crc_check_chance has no use in a hints file",
                    new String[]{ "LZ4Compressor", "crc_check_chance", "1.0" });
        for (Map.Entry<String, String[]> e : refused.entrySet())
        {
            String[] setting = e.getValue();
            Map<String, String> options = setting.length == 1 ? Map.of() : Map.of(setting[1], setting[2]);
            assertHintsCompressionRefused(setting[0], options, e.getKey());
        }

        // an option of the class without a value: its default in DSE 5.1, but the node cannot build the compressor
        Map<String, String> noValue = new HashMap<>();
        noValue.put("lz4_compressor_type", null);
        assertHintsCompressionRefused("LZ4Compressor", noValue, "the option lz4_compressor_type has no value");
        noValue.put("crc_check_chance", "1.0");
        assertHintsCompressionRefused("LZ4Compressor", noValue,
                                      "the option crc_check_chance has no use in a hints file");
        Map<String, String> unsupportedWithoutValue = new HashMap<>();
        unsupportedWithoutValue.put("chunk_length_in_kb", null);
        assertHintsCompressionRefused("SnappyCompressor", unsupportedWithoutValue,
                                      "the option chunk_length_in_kb is not one SnappyCompressor supports in DSE 5.1");
        Map<String, String> noName = new HashMap<>();
        noName.put(null, "x");
        assertHintsCompressionRefused("LZ4Compressor", noName, "an option has no name");
    }

    /** The modes outside DSE's keep {@code hints_compression} as they had it. */
    @Test
    public void theOtherModesStartWithAnyHintsCompression()
    {
        for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.HCD_1,
                                                     StorageCompatibilityMode.UPGRADING))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            Config config = new Config();
            config.storage_compatibility_mode = mode;
            config.paxos_variant = Config.PaxosVariant.v1;
            config.uuid_sstable_identifiers_enabled = false;
            config.hints_compression = new ParameterizedClass("ZstdCompressor", Map.of("chunk_length_in_kb", "64"));
            DseCompatibilityConfig.apply(config);
        }
    }
}
