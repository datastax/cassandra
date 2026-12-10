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
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.net.DseCompat;

/**
 * The replicated system keyspaces ({@code system_auth}, {@code system_distributed}, {@code system_traces}) in the DSE 6
 * mode: they keep the definitions DSE 6 wrote, since DSE merges the schema it pulls from a peer and a table it does
 * not know stays in its schema after a rollback. This software's additions are made at the first start with
 * storage_compatibility_mode UPGRADING. Meanwhile what needs them is off: the network and CIDR authorizers and the
 * mutual TLS authenticators are refused ({@code AuthConfig}), the reverse permissions index is maintained only where
 * it exists, the partition denylist is off, trace rows leave out the port columns, repair's history insert fails.
 */
public final class DseSystemKeyspaces
{
    private static final Logger logger = LoggerFactory.getLogger(DseSystemKeyspaces.class);
    // the keyspaces whose deferred additions were logged
    private static final Set<String> LOGGED = ConcurrentHashMap.newKeySet();

    private DseSystemKeyspaces()
    {
    }

    /**
     * In the DSE 6 mode, true for a keyspace already loaded (DSE's definition on an upgraded node): it keeps that
     * definition, and what this software would add is logged once per keyspace.
     */
    public static boolean keepsLoadedDefinition(KeyspaceMetadata keyspace)
    {
        if (!DseCompat.enabled())
            return false;
        KeyspaceMetadata loaded = Schema.instance.getKeyspaceMetadata(keyspace.name);
        if (loaded == null)
            return false;
        if (LOGGED.add(keyspace.name))
            logger.info("storage_compatibility_mode {}: {} keeps its loaded definition until " +
                        "storage_compatibility_mode is UPGRADING; tables and columns added then include: {}",
                        DatabaseDescriptor.getStorageCompatibilityMode(), keyspace.name,
                        deferredAdditions(keyspace, loaded));
        return true;
    }

    /** What updating the loaded keyspace would add: missing tables ({@code ks.t}) and columns ({@code ks.t.col}). */
    @VisibleForTesting
    static List<String> deferredAdditions(KeyspaceMetadata desired, KeyspaceMetadata loaded)
    {
        List<String> additions = new ArrayList<>();
        for (TableMetadata table : desired.tables)
        {
            TableMetadata existing = loaded.tables.getNullable(table.name);
            if (existing == null)
            {
                additions.add(desired.name + '.' + table.name);
                continue;
            }
            for (ColumnMetadata column : table.columns())
                if (existing.getColumn(column.name) == null)
                    additions.add(desired.name + '.' + table.name + '.' + column.name);
        }
        return additions;
    }
}
