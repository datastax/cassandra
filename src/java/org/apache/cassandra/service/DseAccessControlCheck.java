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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.NOT_ENFORCED;

/**
 * Refuses the start of a node in a DSE compatibility mode while it holds DSE access controls this software does not
 * enforce, which would widen access if dropped: a {@code RESTRICT} or a row-level grant ({@code rows/} resource) in
 * this node's replica of {@code system_auth.role_permissions}, or a table with DSE's row-level access control
 * extension. The other replicas are covered by the preflight report of each DSE node.
 */
public final class DseAccessControlCheck
{
    private static final Logger logger = LoggerFactory.getLogger(DseAccessControlCheck.class);

    /** DSE's per-role deny list ({@code RESTRICT}) in {@code role_permissions}. */
    public static final String RESTRICTED_COLUMN = "restricted";
    /** DSE's {@code AUTHORIZE FOR} delegations in {@code role_permissions}. */
    public static final String GRANTABLES_COLUMN = "grantables";
    /** The resources of DSE's row-level access grants. */
    public static final String ROWS_RESOURCE_PREFIX = "rows/";
    /** The table extension key DSE's {@code RESTRICT ROWS} writes. */
    public static final String RLAC_EXTENSION_KEY = "DSE_RLACA";

    private static final int PAGE_SIZE = 1000;
    private static final int MAX_LISTED = 100;

    private DseAccessControlCheck()
    {
    }

    /**
     * Refuses the start in a DSE compatibility mode when the controls are found, unless
     * {@code ignore_dse_restrictions} is set; a no-op otherwise.
     *
     * @throws StartupException listing what was found
     */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DatabaseDescriptor.getStorageCompatibilityMode().isDse())
            return;
        List<String> found = new ArrayList<>();
        List<String> delegations = new ArrayList<>();
        scanPermissions(found, delegations);
        for (String keyspace : Schema.instance.getUserKeyspaces())
        {
            KeyspaceMetadata metadata = Schema.instance.getKeyspaceMetadata(keyspace);
            if (metadata == null)
                continue;
            for (TableMetadata table : metadata.tablesAndViews())
                if (table.params.extensions.containsKey(RLAC_EXTENSION_KEY))
                    found.add((table.isView() ? "view " : "table ") + table + " restricted to rows");
        }
        if (!delegations.isEmpty())
            logger.warn("Dropping DSE AUTHORIZE FOR delegations this software does not have: {}", listed(delegations));
        if (found.isEmpty())
            return;
        CassandraRelevantProperties override =
            CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_RESTRICTIONS;
        if (override.getBoolean())
        {
            logger.warn("Dropping DSE access controls this software does not enforce ({}=true): {}",
                        override.getKey(), listed(found));
            return;
        }
        throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                   DseCompatRefusals.refuse("starting with DSE access controls", NOT_ENFORCED,
                                                            listed(found)));
    }

    private static void scanPermissions(List<String> found, List<String> delegations)
    {
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                               AuthKeyspace.ROLE_PERMISSIONS);
        if (table == null)
        {
            logger.warn("No system_auth.role_permissions in the schema: no DSE grant to check");
            return;
        }
        boolean hasRestricted = table.getColumn(new ColumnIdentifier(RESTRICTED_COLUMN, true)) != null;
        boolean hasGrantables = table.getColumn(new ColumnIdentifier(GRANTABLES_COLUMN, true)) != null;
        String query = "SELECT role, resource, permissions" + (hasRestricted ? ", " + RESTRICTED_COLUMN : "") +
                       (hasGrantables ? ", " + GRANTABLES_COLUMN : "") + " FROM " +
                       SchemaConstants.AUTH_KEYSPACE_NAME + '.' + AuthKeyspace.ROLE_PERMISSIONS;
        UntypedResultSet rows = QueryProcessor.executeInternalWithPaging(query, PageSize.inRows(PAGE_SIZE));
        for (UntypedResultSet.Row row : rows)
        {
            String role = row.getString("role");
            String resource = row.getString("resource");
            Set<String> restricted = set(row, RESTRICTED_COLUMN);
            if (!restricted.isEmpty())
                found.add("RESTRICT " + entry(role, resource, restricted));
            // a rows/ row without permissions grants nothing
            Set<String> permissions = set(row, "permissions");
            if (resource.startsWith(ROWS_RESOURCE_PREFIX) && !permissions.isEmpty())
                found.add("row-level grant " + entry(role, resource, permissions));
            Set<String> grantables = set(row, GRANTABLES_COLUMN);
            if (!grantables.isEmpty())
                delegations.add(entry(role, resource, grantables));
        }
    }

    private static String listed(List<String> entries)
    {
        if (entries.size() <= MAX_LISTED)
            return entries.toString();
        return entries.subList(0, MAX_LISTED) + " and " + (entries.size() - MAX_LISTED) + " more";
    }

    private static Set<String> set(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? new TreeSet<>(row.getSet(column, UTF8Type.instance)) : Set.of();
    }

    private static String entry(String role, String resource, Set<String> names)
    {
        return "role '" + role + "' on " + resource + ": " + names;
    }
}
