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

package org.apache.cassandra.utils;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.net.MessagingService;

/**
 * The mode of compatibility with older Cassandra versions.
 */
public enum StorageCompatibilityMode
{
    /**
     * Stay compatible with Cassandra 4.x, opting out from any new features that will prevent a rollback to 4.x.
     * At the moment, this means:
     *  - Deletion times will be limited to 2038, instead of the year 2106 limit introduced by 5.0.
     */
    CASSANDRA_4(4),

    /**
     * Same major version as {@link #CASSANDRA_4}, but with additional CC_4-specific behaviors:
     * <ul>
     *   <li>Schema storage: The memtable column in system_schema.tables and system_schema.views is stored
     *       as {@code frozen<map<text, text>>} (CC4 format) instead of {@code text} (CC5 format).
     *       This ensures safe downgrades to CC4.</li>
     *   <li>SSTable format: Allows BTI format in {@link #validateSstableFormat}.</li>
     * </ul>
     */
    HCD_1(4),

    /**
     * As {@link #HCD_1}, for a node upgraded in place from DSE 6.8: the DSE 6 compatibility mode
     * ({@link org.apache.cassandra.config.InternodeCompatibilityMode#DSE_6}), with SAI indexes written in the on-disk
     * version DSE 6.8 writes, {@code aa} (the default SAI version selector).
     */
    DSE_6_8(4),

    /**
     * As {@link #HCD_1}, for a node upgraded in place from DSE 6.9: the DSE 6 compatibility mode
     * ({@link org.apache.cassandra.config.InternodeCompatibilityMode#DSE_6}), with SAI indexes written in the on-disk
     * version DSE 6.9 writes, {@code ca} (the default SAI version selector).
     */
    DSE_6_9(4),

    /**
     * The storage formats DSE 5.1 reads back, for a node upgraded in place from DSE 5.1.51: the DSE 5.1 compatibility
     * mode ({@link org.apache.cassandra.config.InternodeCompatibilityMode#DSE_5_1}). Sstables are written in the big
     * format at version {@code me}, the version DSE 5.1 writes, while the code reads every big version up to {@code oa}
     * (a start in the mode refuses those newer than {@code me}, an entire-sstable stream of any version but the big 3.x
     * ones is refused, and the guards of the mode refuse every import, refresh and bulk load); the hints files are
     * written at hints version 1, their mutations at messaging version 11, the files DSE 5.1 reads
     * ({@code HintsDescriptor.currentWriteMessagingVersion()}); the other on-disk formats written at a messaging
     * version ({@link #storageMessagingVersion()}: the commit log, the batch log) take that of {@link #HCD_1}, which
     * DSE 5.1 does not read back. Of major 3, so every rule of a storage mode before 5.0 applies as it does for
     * {@link #HCD_1}, and a rule of a mode before 4.0, which no other mode is, applies to it alone; the {@code bti}
     * format is refused, as for {@link #CASSANDRA_4} ({@link #validateSstableFormat}).
     */
    DSE_5_1(3),

    /**
     * Use the storage formats of the current version, but disabling features that are not compatible with any
     * not-upgraded nodes in the cluster. Use this during rolling upgrades to a new major Cassandra version. Once all
     * nodes have been upgraded, you can set the compatibility to {@link #NONE}.
     */
    UPGRADING(Integer.MAX_VALUE - 1),

    /**
     * Don't try to be compatible with older versions. Data will be written with the most recent format, which might
     * prevent a rollback to previous Cassandra versions. Features that are not compatible with older nodes will be
     * enabled, assuming that all nodes in the cluster are in the same major version as this node.
     */
    NONE(Integer.MAX_VALUE);

    public final int major;

    StorageCompatibilityMode(int major)
    {
        this.major = major;
    }

    public static StorageCompatibilityMode current()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode();
    }

    public boolean disabled()
    {
        return this == NONE;
    }

    public boolean isBefore(int major)
    {
        return this.major < major;
    }

    /**
     * Whether this is the mode of a node upgraded in place from DSE 6: {@link #DSE_6_8} or {@link #DSE_6_9}.
     */
    public boolean isDse6()
    {
        return this == DSE_6_8 || this == DSE_6_9;
    }

    /**
     * Whether this is the mode of a node upgraded in place from DSE 5.1: {@link #DSE_5_1}.
     */
    public boolean isDse51()
    {
        return this == DSE_5_1;
    }

    public void validateSstableFormat(SSTableFormat<?, ?> selectedFormat)
    {
        if (selectedFormat.name().equals(BtiFormat.NAME) && (this == CASSANDRA_4 || this == DSE_5_1))
            throw new ConfigurationException(String.format("Selected sstable format '%s' is not available when in storage compatibility mode '%s'.",
                                                           selectedFormat.name(),
                                                           this));
    }

    /**
     * Returns the messaging version to use for on-disk storage formats (commit log, hints, batch logs).
     * When a compatibility mode is set (e.g., HCD_1), this ensures that on-disk formats are written
     * in a way that older versions can read. With {@link #DSE_5_1} the hints are written at messaging version 11
     * instead ({@code HintsDescriptor.currentWriteMessagingVersion()}).
     *
     * @return the messaging version appropriate for storage serialization
     */
    public int storageMessagingVersion()
    {
        switch (this)
        {
            case CASSANDRA_4:
            case HCD_1:
            case DSE_6_8:
            case DSE_6_9:
            case DSE_5_1:
                return MessagingService.VERSION_40;
            case UPGRADING:
            case NONE:
            default:
                return MessagingService.current_version;
        }
    }
}
