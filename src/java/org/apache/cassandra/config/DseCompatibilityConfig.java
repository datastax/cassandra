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

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.hints.Dse51HintsCompression;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE;
import static org.apache.cassandra.config.DatabaseDescriptor.getOnDiskStorageCompatibilityMode;
import static org.apache.cassandra.config.DatabaseDescriptor.getSelectedSSTableFormat;
import static org.apache.cassandra.config.DatabaseDescriptor.getStorageCompatibilityMode;
import static org.apache.cassandra.config.DatabaseDescriptor.isClientInitialized;
import static org.apache.cassandra.config.DatabaseDescriptor.isClientOrToolInitialized;
import static org.apache.cassandra.config.DatabaseDescriptor.isToolInitialized;
import static org.apache.cassandra.net.DseCompatRefusals.Reason.ROLLBACK_UNREADABLE;

/**
 * The configuration of the DSE compatibility modes ({@code storage_compatibility_mode} {@code DSE_6_8},
 * {@code DSE_6_9} or {@code DSE_5_1}): what {@link DatabaseDescriptor} applies and verifies at initialisation, and the
 * checks of the Paxos variant and of the sstable output of tools and clients, which also apply the other modes' rules
 * on the sstable format and version.
 */
public final class DseCompatibilityConfig
{
    private static final Logger logger = LoggerFactory.getLogger(DseCompatibilityConfig.class);

    /** The trie index format version written in the DSE 6 modes: DSE's own, which a rollback must read. */
    public static final String DSE_6_TRIE_INDEX_FORMAT_VERSION = "bb";

    /** The big sstable version written in the DSE 5.1 mode: DSE 5.1's own, the newest it reads. */
    public static final String DSE_51_BIG_VERSION = "me";

    private DseCompatibilityConfig()
    {
    }

    @VisibleForTesting
    static StorageCompatibilityMode clientStorageCompatibilityMode()
    {
        String value = CLIENT_STORAGE_COMPATIBILITY_MODE.getString();
        StorageCompatibilityMode mode;
        try
        {
            mode = CLIENT_STORAGE_COMPATIBILITY_MODE.getEnum(true, StorageCompatibilityMode.class);
        }
        catch (IllegalArgumentException e)
        {
            mode = null;
        }
        if (mode == null)
        {
            String message = String.format("%s: %s is not accepted, expected one of %s",
                                           CLIENT_STORAGE_COMPATIBILITY_MODE.getKey(), value,
                                           Arrays.toString(StorageCompatibilityMode.values()));
            throw new ConfigurationException(message, false);
        }
        return mode;
    }

    /**
     * In the DSE modes, checks (and for the sstable settings forces) what DSE needs to read this node's output after a
     * rollback; for a client in {@code CASSANDRA_4}, selects the big format, the only one the node writes. Must run
     * before {@code BtiFormat} and {@code BigFormat} initialise: they read their version once. Tools and clients
     * inherit the on-disk half from their configured mode: a tool from its {@code cassandra.yaml}, or the mode of a
     * node without the key there; a client, which reads no {@code cassandra.yaml}, from
     * {@code cassandra.client.storage_compatibility_mode}, in any mode.
     */
    static void apply(Config conf)
    {
        // a client reads no cassandra.yaml: the storage mode whose on-disk output it writes comes from a property
        if (isClientInitialized() && conf != null && CLIENT_STORAGE_COMPATIBILITY_MODE.isPresent())
            conf.storage_compatibility_mode = clientStorageCompatibilityMode();
        // a tool reads the node's cassandra.yaml: without the key it writes as a node with that file runs
        if (isToolInitialized() && conf != null && conf.storage_compatibility_mode == null)
            conf.storage_compatibility_mode = DatabaseDescriptor.getDefaultStorageCompatibilityMode();

        // as DatabaseDescriptor.getOnDiskStorageCompatibilityMode(), but from the conf being applied
        StorageCompatibilityMode storageMode = isClientOrToolInitialized()
                                               ? (conf == null ? null : conf.storage_compatibility_mode)
                                               : getStorageCompatibilityMode();
        // the node refuses bti in CASSANDRA_4: a client, which reads no cassandra.yaml, writes big
        if (storageMode == StorageCompatibilityMode.CASSANDRA_4 && isClientInitialized()
            && BtiFormat.NAME.equals(selectedFormat(conf)))
        {
            logger.info("storage_compatibility_mode {} selects sstable.selected_format {}: Cassandra 4 only reads " +
                        "the big format", storageMode, BigFormat.NAME);
            conf.sstable.selected_format = BigFormat.NAME;
        }
        if (storageMode == null || !storageMode.isDse())
            return;

        if (!isClientOrToolInitialized())
        {
            Config.PaxosVariant paxosVariant = conf == null ? Config.PaxosVariant.v1 : conf.paxos_variant;
            if (!isDsePaxosVariant(paxosVariant))
                throw new ConfigurationException(dsePaxosVariantRefusal(storageMode, paxosVariant), false);
            if (conf != null && conf.paxos_state_purging != null
                && conf.paxos_state_purging != Config.PaxosStatePurging.legacy)
                throw new ConfigurationException(dsePaxosStatePurgingRefusal(storageMode, conf.paxos_state_purging),
                                                 false);
            // a big me sstable cannot mark an sstable transient
            if (storageMode.isDse51() && conf != null && conf.transient_replication_enabled)
                throw new ConfigurationException(DseCompatRefusals.refuse("transient_replication_enabled",
                                                                          ROLLBACK_UNREADABLE), false);
            if (conf != null)
            {
                checkDseCompression("hints_compression", conf.hints_compression, storageMode);
                // DSE 5.1 does not replay the commit log segments this node writes in its mode
                if (storageMode.isDse6())
                    checkDseCompression("commitlog_compression", conf.commitlog_compression, storageMode);
            }
        }
        if (storageMode.isDse6())
            applyDse6SSTableOutput(conf, storageMode);
        else
            applyDse51SSTableOutput(conf, storageMode);
    }

    /**
     * Refuses a {@code hints_compression} or {@code commitlog_compression} ({@code key}) whose compressor the DSE
     * release of the mode cannot build: after a rollback it would never deliver the hints files, or replay the commit
     * log segments, written with it.
     */
    private static void checkDseCompression(String key, ParameterizedClass compression,
                                            StorageCompatibilityMode storageMode)
    {
        if (compression == null)
            return;
        Map<String, String> options = new HashMap<>();
        if (compression.parameters != null)
            options.putAll(compression.parameters);
        boolean crcCheckChance = options.containsKey(Dse51HintsCompression.CRC_CHECK_CHANCE);
        options.remove(Dse51HintsCompression.CRC_CHECK_CHANCE);
        String problem = Dse51HintsCompression.refusal(compression.class_name, options, dseRelease(storageMode));
        if (problem == null && crcCheckChance)
            problem = "the option " + Dse51HintsCompression.CRC_CHECK_CHANCE + " has no use in " +
                      ("commitlog_compression".equals(key) ? "a commit log segment" : "a hints file");
        // DSE takes an option without a value as its default; this node cannot build the compressor with it
        if (problem == null)
        {
            for (Map.Entry<String, String> option : new TreeMap<>(options).entrySet())
            {
                if (option.getValue() == null)
                {
                    problem = "the option " + option.getKey() + " has no value";
                    break;
                }
            }
        }
        if (problem != null)
        {
            boolean noOption = compression.parameters == null || compression.parameters.isEmpty();
            String shown = compression.class_name + (noOption ? "" : " " + compression.parameters);
            throw new ConfigurationException(DseCompatRefusals.refuse(key, ROLLBACK_UNREADABLE, shown + ": " + problem),
                                             false);
        }
    }

    /** The sstable format {@code conf} selects, {@code bti} when it selects none. */
    private static String selectedFormat(Config conf)
    {
        return conf == null || StringUtils.isBlank(conf.sstable.selected_format) ? BtiFormat.NAME
                                                                                : conf.sstable.selected_format;
    }

    /** The DSE release whose nodes a DSE mode must stay readable by, as the texts name it. */
    public static String dseRelease(StorageCompatibilityMode storageMode)
    {
        return storageMode.isDse51() ? "DSE 5.1" : "DSE 6";
    }

    /** Exactly v1: DSE has no Paxos v2, and the v1 variant without linearizable reads breaks LWTs against DSE. */
    private static boolean isDsePaxosVariant(Config.PaxosVariant variant)
    {
        return variant == Config.PaxosVariant.v1;
    }

    /** The refusal of a Paxos variant other than v1 in a DSE mode, at startup and at runtime alike. */
    private static String dsePaxosVariantRefusal(StorageCompatibilityMode storageMode, Config.PaxosVariant variant)
    {
        String reason = variant == Config.PaxosVariant.v1_without_linearizable_reads_or_rejected_writes
                        ? "with it SERIAL and LOCAL_SERIAL reads propose nothing, which breaks the linearizability " +
                          "of LWTs against the DSE nodes"
                        : dseRelease(storageMode) + " has no Paxos v2";
        return String.format("storage_compatibility_mode %s requires paxos_variant v1, found %s: %s",
                             storageMode, variant, reason);
    }

    /**
     * Refuses a runtime change of the Paxos variant ({@code Paxos.setPaxosVariant}) to anything but v1 while in a
     * DSE mode, with the text of the startup refusal.
     */
    public static void checkPaxosVariantAllowed(Config.PaxosVariant variant)
    {
        if (getStorageCompatibilityMode().isDse() && !isDsePaxosVariant(variant))
            throw new IllegalArgumentException(dsePaxosVariantRefusal(getStorageCompatibilityMode(), variant));
    }

    /**
     * The refusal of a {@code paxos_state_purging} other than {@code legacy} in a DSE mode, at startup and at runtime
     * alike: the others write the Paxos rows without the TTL by which DSE purges them after a rollback.
     */
    private static String dsePaxosStatePurgingRefusal(StorageCompatibilityMode storageMode,
                                                      Config.PaxosStatePurging purging)
    {
        return String.format("storage_compatibility_mode %s requires paxos_state_purging legacy, found %s: the " +
                             "other settings write the rows of system.paxos without the TTL by which %s purges " +
                             "them", storageMode, purging, dseRelease(storageMode));
    }

    /**
     * Refuses a runtime change of {@code paxos_state_purging} to anything but {@code legacy} while in a DSE mode, with
     * the text of the startup refusal.
     */
    public static void checkPaxosStatePurgingAllowed(Config.PaxosStatePurging purging)
    {
        StorageCompatibilityMode storageMode = getStorageCompatibilityMode();
        if (storageMode.isDse() && purging != Config.PaxosStatePurging.legacy)
            throw new IllegalArgumentException(dsePaxosStatePurgingRefusal(storageMode, purging));
    }

    /**
     * The on-disk half of the mode: bti at trie version bb, numeric generations and, for flushes and compactions,
     * compressors DSE 6 reads (default selector, {@code flush_compression} {@code fast} or {@code table}).
     */
    private static void applyDse6SSTableOutput(Config conf, StorageCompatibilityMode storageMode)
    {
        String selectedFormat = selectedFormat(conf);
        if (!BtiFormat.NAME.equals(selectedFormat))
        {
            String message = String.format("storage_compatibility_mode %s requires sstable.selected_format %s, " +
                                           "found %s: DSE 6 only reads its own trie format",
                                           storageMode, BtiFormat.NAME, selectedFormat);
            throw new ConfigurationException(message, false);
        }

        applyDseFlushAndGenerations(conf, storageMode);

        if (!CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.isPresent())
        {
            // the expected case, with nothing for the operator to change: INFO for the node as well (on the node the
            // mode itself is announced with a WARN once the version is verified)
            String trieVersion = DSE_6_TRIE_INDEX_FORMAT_VERSION;
            logger.info("storage_compatibility_mode {} sets {}={}, which was not set: " +
                        "DSE 6 cannot read newer trie indexes",
                        storageMode, CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getKey(), trieVersion);
            CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.setString(trieVersion);
        }
        else if (!isClientOrToolInitialized())
        {
            checkDse6TrieVersionProperty(storageMode);
        }
    }

    /**
     * The on-disk half of the DSE 5.1 mode: big format (selected for a client), the checksum type CRC32 of the
     * digest DSE 5.1 reads, generations, compressors.
     */
    private static void applyDse51SSTableOutput(Config conf, StorageCompatibilityMode storageMode)
    {
        // a tool or client checks it where it writes (checkToolSSTableOutput)
        if (!isClientOrToolInitialized())
            checkDse51ChecksumType(storageMode);
        String selectedFormat = selectedFormat(conf);
        if (!BigFormat.NAME.equals(selectedFormat))
        {
            if (conf == null || !isClientInitialized())
            {
                String message = String.format("storage_compatibility_mode %s requires sstable.selected_format %s, " +
                                               "found %s: DSE 5.1 only reads the big format",
                                               storageMode, BigFormat.NAME, selectedFormat);
                throw new ConfigurationException(message, false);
            }
            logger.info("storage_compatibility_mode {} selects sstable.selected_format {}: DSE 5.1 only reads the " +
                        "big format", storageMode, BigFormat.NAME);
            conf.sstable.selected_format = BigFormat.NAME;
        }
        applyDseFlushAndGenerations(conf, storageMode);
    }

    private static void checkDse51ChecksumType(StorageCompatibilityMode storageMode)
    {
        String checksumType = SSTABLE_CHECKSUM_TYPE.getString();
        if (!ChecksumType.CRC32.name().equalsIgnoreCase(checksumType))
            throw new ConfigurationException(String.format("storage_compatibility_mode %s requires the sstable " +
                                                           "checksum type CRC32, found %s: DSE 5.1 only reads the " +
                                                           "digest Digest.crc32; remove -D%s from the JVM options " +
                                                           "(conf/jvm-server.options or JVM_EXTRA_OPTS for the " +
                                                           "node, conf/jvm-clients.options or JVM_OPTS for a tool), " +
                                                           "then restart the node or run the tool again",
                                                           storageMode, checksumType, SSTABLE_CHECKSUM_TYPE.getKey()),
                                             false);
    }

    /** Refuses the flush compressors DSE cannot read, checks the node's selector and forces numeric generations. */
    private static void applyDseFlushAndGenerations(Config conf, StorageCompatibilityMode storageMode)
    {
        if (!isClientOrToolInitialized())
            checkDseCompressionSelector(storageMode);
        Config.FlushCompression flushCompression = conf == null ? null : conf.flush_compression;
        if (flushCompression == Config.FlushCompression.adaptive || flushCompression == Config.FlushCompression.none)
        {
            String compressor = flushCompression == Config.FlushCompression.adaptive ? "AdaptiveCompressor"
                                                                                     : "NoopCompressor";
            String message = String.format("storage_compatibility_mode %s requires flush_compression fast or table, " +
                                           "found %s: flushes would write sstables compressed with %s, which %s " +
                                           "is not known to read; set flush_compression: fast in " +
                                           "conf/cassandra.yaml, then restart the node or run the tool again",
                                           storageMode, flushCompression, compressor, dseRelease(storageMode));
            throw new ConfigurationException(message, false);
        }

        if (conf != null && conf.uuid_sstable_identifiers_enabled)
        {
            String message = "storage_compatibility_mode " + storageMode + " forces uuid_sstable_identifiers_enabled " +
                             "off: " + dseRelease(storageMode) + " only parses numeric sstable generations";
            // clients do not read cassandra.yaml, so they cannot turn the setting off themselves: not worth a warning
            if (isClientInitialized())
                logger.info(message);
            else
                logger.warn(message);
            conf.uuid_sstable_identifiers_enabled = false;
        }
    }

    private static void checkDse6TrieVersionProperty(StorageCompatibilityMode storageMode)
    {
        String trieVersion = DSE_6_TRIE_INDEX_FORMAT_VERSION;
        String requested = CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getString(null);
        if (requested != null && !trieVersion.equals(requested))
        {
            String message = String.format("storage_compatibility_mode %s requires trie index format version %s, " +
                                           "but %s=%s: DSE 6 cannot read newer trie indexes",
                                           storageMode, trieVersion,
                                           CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getKey(), requested);
            throw new ConfigurationException(message, false);
        }
    }

    /**
     * The checks of the on-disk storage mode of a tool or client on the sstable version its format was initialised
     * with when a mode is configured, and in a DSE mode on its JVM options (the compression selector, the trie version
     * property of DSE 6, the checksum type of DSE 5.1), made where it builds the writer of a data file rather than at
     * its initialization: {@code nodetool} and the tools that only read sstables initialise as tools too, with JVM
     * options of their own. The node makes them at startup.
     */
    public static void checkToolSSTableOutput()
    {
        if (!isClientOrToolInitialized())
            return;
        StorageCompatibilityMode storageMode = getOnDiskStorageCompatibilityMode();
        if (storageMode.isDse())
        {
            checkDseCompressionSelector(storageMode);
            if (storageMode.isDse6())
                checkDse6TrieVersionProperty(storageMode);
            else
                checkDse51ChecksumType(storageMode);
        }
        if (checksTheVersion())
            checkLatestVersion(storageMode, getSelectedSSTableFormat());
    }

    /**
     * Whether the version of a tool or client is checked: a tool always has a mode ({@link #apply(Config)}). A client
     * without {@code cassandra.client.storage_compatibility_mode} writes as in {@code NONE} and keeps writing what it
     * wrote before the modes applied to clients, unchecked.
     */
    private static boolean checksTheVersion()
    {
        Config conf = DatabaseDescriptor.getRawConfig();
        return conf != null && conf.storage_compatibility_mode != null;
    }

    /**
     * Refuses a format a client selects for its writer ({@code CQLSSTableWriter.Builder#withFormat}) that the node
     * does not write in the client's on-disk storage mode, and checks the version it was initialised with when a mode
     * is configured.
     */
    public static void checkToolSSTableFormat(SSTableFormat<?, ?> format)
    {
        if (!isClientOrToolInitialized())
            return;
        StorageCompatibilityMode storageMode = getOnDiskStorageCompatibilityMode();
        storageMode.validateSstableFormat(format);
        String required = storageMode.isDse6() ? BtiFormat.NAME : storageMode.isDse51() ? BigFormat.NAME : null;
        if (required != null && !required.equals(format.name()))
        {
            String message = String.format("storage_compatibility_mode %s requires the sstable format %s, found %s: " +
                                           "%s only reads %s", storageMode, required, format.name(),
                                           dseRelease(storageMode),
                                           storageMode.isDse6() ? "its own trie format" : "the big format");
            throw new ConfigurationException(message, false);
        }
        if (checksTheVersion())
            checkLatestVersion(storageMode, format);
    }

    /** The compressor of what is flushed and compacted must stay one DSE reads, as the tables' own are. */
    private static void checkDseCompressionSelector(StorageCompatibilityMode storageMode)
    {
        String selectorKey = CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey();
        String compressionSelector = CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS.getString();
        String defaultSelector = CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS.getDefaultValue();
        if (!compressionSelector.isEmpty() && !defaultSelector.equals(compressionSelector))
        {
            String message = String.format("storage_compatibility_mode %s requires the default compression selector, " +
                                           "but %s=%s: that class chooses the compressor of new tables, flushes and " +
                                           "compactions, which %s is not known to read; remove -D%s from the JVM " +
                                           "options (conf/jvm-server.options or JVM_EXTRA_OPTS for the node, " +
                                           "conf/jvm-clients.options or JVM_OPTS for a tool), then restart the node " +
                                           "or run the tool again",
                                           storageMode, selectorKey, compressionSelector, dseRelease(storageMode),
                                           selectorKey);
            throw new ConfigurationException(message, false);
        }
    }

    /**
     * Runs once the sstable formats are loaded: {@code BtiFormat} and {@code BigFormat} fix their version when their
     * class initialises, so if that happened before {@link #apply(Config)}, the node would write a version DSE cannot
     * read. Refuse rather than write it. Once the version is verified, this is also where a DSE mode is
     * announced with a WARN. Tools and clients make the check when they write ({@link #checkToolSSTableOutput()}).
     */
    static void verifySSTableFormat()
    {
        if (isClientOrToolInitialized() || !getStorageCompatibilityMode().isDse())
            return;
        StorageCompatibilityMode storageMode = getStorageCompatibilityMode();
        checkLatestVersion(storageMode, getSelectedSSTableFormat());
        // logged once the version is known to be the one written
        String written = storageMode.isDse6() ? "trie " + DSE_6_TRIE_INDEX_FORMAT_VERSION
                                              : BigFormat.NAME + ' ' + DSE_51_BIG_VERSION;
        logger.warn("Running in storage_compatibility_mode {}: the node writes {} sstables with numeric generations " +
                    "and speaks the pre-4.0 dialect with {} peers", storageMode, written, dseRelease(storageMode));
    }

    /**
     * The version {@code format} writes must be the one of the mode: a format initialised too early is not. Only the
     * trie version of the DSE 6 modes and the big version depend on the mode.
     */
    private static void checkLatestVersion(StorageCompatibilityMode storageMode, SSTableFormat<?, ?> format)
    {
        boolean dse6 = storageMode.isDse6();
        String expected = dse6 ? DSE_6_TRIE_INDEX_FORMAT_VERSION
                               : BigFormat.is(format) ? BigFormat.versionWrittenIn(storageMode) : null;
        if (expected == null)
            return;
        String effective = format.getLatestVersion().version;
        if (!expected.equals(effective))
        {
            String remedy = dse6 ? "; start with -D" + CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getKey() +
                                   '=' + expected
                                 : "";
            String message = String.format("storage_compatibility_mode %s requires %s %s, but the format was already " +
                                           "initialised with %s%s", storageMode,
                                           dse6 ? "trie index format version" : "sstable version", expected,
                                           effective, remedy);
            throw new ConfigurationException(message, false);
        }
    }
}
