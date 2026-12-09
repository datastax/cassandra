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

import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.DatabaseDescriptor.getConfiguredStorageCompatibilityMode;
import static org.apache.cassandra.config.DatabaseDescriptor.getSelectedSSTableFormat;
import static org.apache.cassandra.config.DatabaseDescriptor.getStorageCompatibilityMode;
import static org.apache.cassandra.config.DatabaseDescriptor.isClientInitialized;
import static org.apache.cassandra.config.DatabaseDescriptor.isClientOrToolInitialized;

/**
 * The configuration of the DSE 6 compatibility mode ({@code storage_compatibility_mode} {@code DSE_6_8} or
 * {@code DSE_6_9}): what {@link DatabaseDescriptor} applies and verifies at initialisation, and the checks of the
 * Paxos variant and of the sstable output of tools and clients.
 */
public final class DseCompatibilityConfig
{
    private static final Logger logger = LoggerFactory.getLogger(DseCompatibilityConfig.class);

    /**
     * The trie index format version written in the DSE 6 modes: DSE's own current version.
     * DSE decodes every trie index with its own byte-comparable encoding, so a file written in a
     * newer version would be unreadable after a rollback, however compatible its metadata is.
     */
    public static final String DSE_6_TRIE_INDEX_FORMAT_VERSION = "bb";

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
        if (mode == null || !mode.isDse6())
        {
            String message = String.format("%s: %s is not accepted, expected DSE_6_8 or DSE_6_9",
                                           CLIENT_STORAGE_COMPATIBILITY_MODE.getKey(), value);
            throw new ConfigurationException(message, false);
        }
        return mode;
    }

    /**
     * With {@code storage_compatibility_mode} {@code DSE_6_8} or {@code DSE_6_9}, checks (and for the sstable settings
     * forces) the settings DSE 6 needs to read, after a rollback, what this node writes: the {@code bti} sstable format
     * at trie version {@code bb}, numeric sstable generations, the default compression selector,
     * {@code flush_compression} {@code fast} or {@code table} and {@code paxos_variant: v1}; the storage mode also
     * selects the SAI on-disk version. Must run before the sstable formats are loaded, because the trie version is read
     * once when {@code BtiFormat} initialises.
     * <p>
     * On the node the storage mode is the one {@code DatabaseDescriptor} applied, not the one of {@code conf}. Tools
     * and clients do not speak the internode protocol, so for them the mode stays {@code NONE}; they still inherit its
     * on-disk half from their configured storage mode
     * ({@link DatabaseDescriptor#getConfiguredStorageCompatibilityMode}: trie version {@code bb}, numeric generations,
     * the compressor checks, the SAI version), because what an offline tool such as {@code sstablescrub} writes during
     * the upgrade must stay readable by DSE like what the node writes. A client, which reads no {@code cassandra.yaml},
     * takes its storage mode from {@code cassandra.client.storage_compatibility_mode}.
     */
    static void apply(Config conf)
    {
        // a client reads no cassandra.yaml: the storage mode whose on-disk output it writes comes from a property
        if (isClientInitialized() && conf != null && CLIENT_STORAGE_COMPATIBILITY_MODE.isPresent())
            conf.storage_compatibility_mode = clientStorageCompatibilityMode();

        // tools and clients run with the storage mode NONE: their configured one is what counts
        StorageCompatibilityMode storageMode = isClientOrToolInitialized()
                                               ? (conf == null ? null : conf.storage_compatibility_mode)
                                               : getStorageCompatibilityMode();
        boolean dse6 = storageMode != null && storageMode.isDse6();

        if (isClientOrToolInitialized())
        {
            if (dse6)
                applyDse6SSTableOutput(conf, storageMode);
            return;
        }

        if (dse6)
        {
            Config.PaxosVariant paxosVariant = conf == null ? Config.PaxosVariant.v1 : conf.paxos_variant;
            if (!isDse6PaxosVariant(paxosVariant))
                throw new ConfigurationException(dse6PaxosVariantRefusal(storageMode, paxosVariant), false);
            applyDse6SSTableOutput(conf, storageMode);
        }
    }

    /**
     * Whether {@code variant} is the Paxos variant the DSE 6 mode accepts: exactly {@code v1}. DSE 6 has no
     * Paxos v2, and with {@code v1_without_linearizable_reads_or_rejected_writes} a SERIAL or LOCAL_SERIAL read
     * proposes nothing: it still completes the in-progress round its quorum sees, but does not fence a proposal
     * accepted only by replicas it did not hear from, which can reappear later, so the LWTs are not linearizable
     * against the DSE nodes.
     */
    private static boolean isDse6PaxosVariant(Config.PaxosVariant variant)
    {
        return variant == Config.PaxosVariant.v1;
    }

    /**
     * The refusal of a Paxos variant other than v1 in the DSE 6 mode, at startup and at runtime alike, with the reason
     * that applies to the variant.
     */
    private static String dse6PaxosVariantRefusal(StorageCompatibilityMode storageMode, Config.PaxosVariant variant)
    {
        String reason = variant == Config.PaxosVariant.v1_without_linearizable_reads_or_rejected_writes
                        ? "with it SERIAL and LOCAL_SERIAL reads propose nothing, which breaks the linearizability " +
                          "of LWTs against the DSE nodes"
                        : "DSE 6 has no Paxos v2";
        return String.format("storage_compatibility_mode %s requires paxos_variant v1, found %s: %s",
                             storageMode, variant, reason);
    }

    /**
     * Refuses a runtime change of the Paxos variant ({@code Paxos.setPaxosVariant}) to anything but v1 while in the
     * DSE 6 mode, with the text of the startup refusal.
     */
    public static void checkPaxosVariantAllowed(Config.PaxosVariant variant)
    {
        if (getStorageCompatibilityMode().isDse6() && !isDse6PaxosVariant(variant))
            throw new IllegalArgumentException(dse6PaxosVariantRefusal(getStorageCompatibilityMode(), variant));
    }

    /**
     * The on-disk half of the mode: the bti format at trie version bb, numeric sstable generations, and, for what is
     * flushed and compacted, compressors DSE 6 is known to read (the default compression selector, and
     * {@code flush_compression} {@code fast} or {@code table}: {@code adaptive} would flush with
     * {@code AdaptiveCompressor}, {@code none} with {@code NoopCompressor}). Tools and clients check the selector and
     * the trie version when they write ({@link #checkToolSSTableOutput()}).
     */
    private static void applyDse6SSTableOutput(Config conf, StorageCompatibilityMode storageMode)
    {
        String selectedFormat = conf == null || conf.sstable == null
                                || StringUtils.isBlank(conf.sstable.selected_format)
                                ? BtiFormat.NAME : conf.sstable.selected_format;
        if (!BtiFormat.NAME.equals(selectedFormat))
        {
            String message = String.format("storage_compatibility_mode %s requires sstable.selected_format %s, " +
                                           "found %s: DSE 6 only reads its own trie format",
                                           storageMode, BtiFormat.NAME, selectedFormat);
            throw new ConfigurationException(message, false);
        }

        if (!isClientOrToolInitialized())
            checkDseCompressionSelector(storageMode);
        Config.FlushCompression flushCompression = conf == null ? null : conf.flush_compression;
        if (flushCompression == Config.FlushCompression.adaptive || flushCompression == Config.FlushCompression.none)
        {
            String compressor = flushCompression == Config.FlushCompression.adaptive ? "AdaptiveCompressor"
                                                                                     : "NoopCompressor";
            String message = String.format("storage_compatibility_mode %s requires flush_compression fast or table, " +
                                           "found %s: flushes would write sstables compressed with %s, which DSE 6 " +
                                           "is not known to read; set flush_compression: fast in " +
                                           "conf/cassandra.yaml, then restart the node or run the tool again",
                                           storageMode, flushCompression, compressor);
            throw new ConfigurationException(message, false);
        }

        if (conf != null && conf.uuid_sstable_identifiers_enabled)
        {
            String message = "storage_compatibility_mode " + storageMode + " forces uuid_sstable_identifiers_enabled " +
                             "off: DSE 6 only parses numeric sstable generations";
            // clients do not read cassandra.yaml, so they cannot turn the setting off themselves: not worth a warning
            if (isClientInitialized())
                logger.info(message);
            else
                logger.warn(message);
            conf.uuid_sstable_identifiers_enabled = false;
        }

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
     * The checks of a DSE storage mode on the JVM options of a tool or client (the compression selector and the trie
     * version property) and on the trie version its format was initialised with, made where it builds the writer of
     * a data file rather than at its initialization: {@code nodetool} and the tools that only read sstables initialise
     * as tools too, with JVM options of their own. The node makes them at startup.
     */
    public static void checkToolSSTableOutput()
    {
        if (isClientOrToolInitialized() && getConfiguredStorageCompatibilityMode().isDse6())
        {
            checkDseCompressionSelector(getConfiguredStorageCompatibilityMode());
            checkDse6TrieVersionProperty(getConfiguredStorageCompatibilityMode());
            checkDse6TrieVersion();
        }
    }

    /** The compressor of what is flushed and compacted must stay one DSE 6 reads, as the tables' own are. */
    private static void checkDseCompressionSelector(StorageCompatibilityMode storageMode)
    {
        String selectorKey = CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS.getKey();
        String compressionSelector = CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS.getString();
        String defaultSelector = CassandraRelevantProperties.SSTABLE_COMPRESSION_SELECTOR_CLASS.getDefaultValue();
        if (!compressionSelector.isEmpty() && !defaultSelector.equals(compressionSelector))
        {
            String message = String.format("storage_compatibility_mode %s requires the default compression selector, " +
                                           "but %s=%s: that class chooses the compressor of new tables, flushes and " +
                                           "compactions, which DSE 6 is not known to read; remove -D%s from the JVM " +
                                           "options (conf/jvm-server.options or JVM_EXTRA_OPTS for the node, " +
                                           "conf/jvm-clients.options or JVM_OPTS for a tool), then restart the node " +
                                           "or run the tool again",
                                           storageMode, selectorKey, compressionSelector, selectorKey);
            throw new ConfigurationException(message, false);
        }
    }

    /**
     * Runs once the sstable formats are loaded: {@code BtiFormat} reads the trie version property when its class
     * initialises, so if that happened before {@link #apply(Config)} set the property, the node would write a version
     * DSE cannot read. Refuse rather than write it. Once the version is verified, this is also where the DSE 6 mode
     * is announced with a WARN. Tools and clients make the check when they write ({@link #checkToolSSTableOutput()}).
     */
    static void verifySSTableFormat()
    {
        if (isClientOrToolInitialized() || !getStorageCompatibilityMode().isDse6())
            return;
        checkDse6TrieVersion();
        // logged once the version is known to be the one written
        logger.warn("Running in storage_compatibility_mode {}: the node writes trie {} sstables with numeric " +
                    "generations and requires paxos_variant v1; it speaks with DSE 6 peers the pre-4.0 internode " +
                    "dialect DSE uses with non-DSE peers, until storage_compatibility_mode is changed",
                    getStorageCompatibilityMode(), DSE_6_TRIE_INDEX_FORMAT_VERSION);
    }

    private static void checkDse6TrieVersion()
    {
        String trieVersion = DSE_6_TRIE_INDEX_FORMAT_VERSION;
        String effective = getSelectedSSTableFormat().getLatestVersion().version;
        if (!trieVersion.equals(effective))
        {
            String message = String.format("storage_compatibility_mode %s requires trie index format version %s, " +
                                           "but the format was already initialised with %s; start with -D%s=%s",
                                           getConfiguredStorageCompatibilityMode(), trieVersion, effective,
                                           CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getKey(), trieVersion);
            throw new ConfigurationException(message, false);
        }
    }
}
