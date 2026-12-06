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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.compress.SnappyCompressor;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.ROLLBACK_UNREADABLE;

/**
 * In {@code storage_compatibility_mode: DSE_5_1}, refuses the start while a table is compressed with a compressor
 * DSE 5.1 does not read, or encrypted: the node flushes and compacts with each table's compressor, and a
 * DSE 5.1 node reports such an sstable as corrupt. Runs once the schema is loaded, before the keyspaces are opened;
 * a schema statement is checked when it runs.
 */
public final class Dse51Compressors
{
    /** The compressors DSE 5.1 reads. */
    private static final Set<Class<? extends ICompressor>> READ_BY_DSE51 = Set.of(LZ4Compressor.class,
                                                                                  SnappyCompressor.class,
                                                                                  DeflateCompressor.class);

    private Dse51Compressors()
    {
    }

    /** @throws StartupException naming every table found, in the DSE 5.1 mode only */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DseCompat.isDse51())
            return;
        // this software's own local keyspaces use the default compressor
        List<String> unreadable = unreadable(Schema.instance.distributedKeyspacesWithLocalStrategy());
        if (!unreadable.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       DseCompatRefusals.refuse("starting with compressors DSE 5.1 does not read",
                                                                ROLLBACK_UNREADABLE, unreadable));
    }

    /**
     * In the DSE 5.1 mode, refuses a schema change that makes a table DSE 5.1 could read unreadable to it, with a
     * compressor it does not read or encrypted, even under {@code allow_ddl}.
     * @throws InvalidRequestException naming those tables
     */
    public static void checkSchemaChange(Keyspaces before, Keyspaces after)
    {
        if (!DseCompat.isDse51())
            return;
        Set<String> unreadableBefore = new HashSet<>();
        for (String table : unreadable(before))
            unreadableBefore.add(table.substring(0, table.indexOf(' ')));
        List<String> refused = new ArrayList<>();
        for (String table : unreadable(after))
            if (!unreadableBefore.contains(table.substring(0, table.indexOf(' '))))
                refused.add(table);
        if (!refused.isEmpty())
            throw new InvalidRequestException(DseCompatRefusals.refuse("compressors DSE 5.1 does not read",
                                                                       ROLLBACK_UNREADABLE, refused));
    }

    /**
     * Every table of {@code keyspaces} DSE 5.1 could not read, as {@code keyspace.table (class)}, sorted;
     * a compressor of another package than DSE 5.1's is named in full.
     */
    @VisibleForTesting
    static List<String> unreadable(Iterable<KeyspaceMetadata> keyspaces)
    {
        List<String> tables = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (TableMetadata table : keyspace.tables)
            {
                CompressionParams compression = table.params.compression;
                if (!compression.isEnabled())
                    continue;
                Class<?> klass = compression.klass();
                boolean encrypted = compression.getSstableCompressor().encryptionOnly() != null;
                if (!encrypted && READ_BY_DSE51.contains(klass))
                    continue;
                String compressor = LZ4Compressor.class.getPackage().equals(klass.getPackage())
                                    ? klass.getSimpleName() : klass.getName();
                tables.add(table.keyspace + '.' + table.name + " (" + compressor + (encrypted ? ", encrypted)" : ")"));
            }
        }
        tables.sort(null);
        return tables;
    }
}
