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
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Relation;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.view.ViewColumns;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.NOT_BUILT;
import static org.apache.cassandra.net.DseCompatRefusals.Reason.NOT_SUPPORTED;

/**
 * Refuses the start of a node in a DSE compatibility mode with a materialized view it doesn't maintain as DSE did, or
 * that this node hasn't finished building on DSE; the node starts the builds of its views in that mode too, which then
 * have nothing left to build. The node maintains DSE's legacy views ({@code system_schema.views.version} 0 or null) as
 * Apache Cassandra does, and views of DSE 6.7's format as DSE does when their stored hidden and required columns are
 * those DSE derives. It runs at the start only, once the schema is loaded and before the keyspaces are opened.
 */
public final class DseViews
{
    private DseViews()
    {
    }

    /**
     * Refuses the start in a DSE compatibility mode when such a view is found; a no-op otherwise.
     *
     * @throws StartupException listing the views found
     */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DseCompat.enabled())
            return;
        List<String> unsupported = new ArrayList<>();
        List<String> unbuilt = new ArrayList<>();
        for (String name : Schema.instance.getKeyspaces())
        {
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(name);
            if (keyspace == null)
                continue;
            for (ViewMetadata view : keyspace.views)
            {
                String problem = unsupported(keyspace, view);
                if (problem != null)
                    unsupported.add("materialized view " + view.keyspace() + '.' + view.name() + ' ' + problem);
                // DSE 5.1, 6.8 and 6.9 write built_views when a build ends; a leftover in-progress row beside it means
                // a build that ended
                else if (!SystemKeyspace.isViewBuilt(view.keyspace(), view.name()))
                    unbuilt.add("materialized view " + view.keyspace() + '.' + view.name());
            }
        }
        if (!unsupported.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       DseCompatRefusals.refuse("starting with materialized views",
                                                                NOT_SUPPORTED,
                                                                unsupported));
        if (!unbuilt.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       DseCompatRefusals.refuse("starting with materialized views",
                                                                NOT_BUILT,
                                                                unbuilt));
    }

    /**
     * Why this node can't keep maintaining a view as DSE did, or null if it can: a legacy view DSE created with more
     * than one regular base column in its primary key, which DSE 6.8 and 6.9 can't maintain either, a view whose filter
     * names a column its base table doesn't have, which a drop on DSE can leave, a view that filters with LIKE, which
     * DSE takes with a SASI index and this software can't evaluate in a view, or with OR, which DSE evaluates as AND,
     * and a view of DSE's format whose stored columns differ from those DSE derives.
     */
    @Nullable
    private static String unsupported(KeyspaceMetadata keyspace, ViewMetadata view)
    {
        TableMetadata base = keyspace.tables.getNullable(view.baseTableName);
        if (base == null || !base.id.equals(view.baseTableId))
            return "has no base table of id " + view.baseTableId;
        return unsupported(base, view);
    }

    /**
     * As {@link #unsupported(KeyspaceMetadata, ViewMetadata)}, for a view of {@code base}; the preflight inspection
     * gives the same verdict with it.
     */
    @Nullable
    public static String unsupported(TableMetadata base, ViewMetadata view)
    {
        for (ColumnIdentifier name : ViewColumns.namedInFilter(view.whereClause))
        {
            if (base.getColumn(name) == null)
                return "filters on column " + name + ", which its base table doesn't have";
        }
        String filter = unsupportedFilter(view.whereClause);
        if (filter != null)
            return filter;
        ViewColumns columns = ViewColumns.create(base, view);
        if (view.isDseFormat())
        {
            Set<ColumnIdentifier> differing = columns.differingColumns();
            return differing.isEmpty() ? null : "doesn't have the columns DSE derives for it: " + differing;
        }
        if (columns.regularBaseColumnsInViewPrimaryKey().size() > 1)
            return "has more than one regular base column in its primary key";
        return null;
    }

    /**
     * Why this software can't evaluate a view's filter as DSE did, anywhere in it, or null if it can: LIKE, which DSE
     * takes with a SASI index and this software can't evaluate in a view, and OR, which DSE evaluates as AND.
     */
    @Nullable
    private static String unsupportedFilter(WhereClause whereClause)
    {
        if (anyElement(whereClause.root(), DseViews::hasLike))
            return "filters with LIKE";
        if (anyElement(whereClause.root(), WhereClause.ExpressionElement::isDisjunction))
            return "filters with OR";
        return null;
    }

    private static boolean anyElement(WhereClause.ExpressionElement element,
                                      Predicate<WhereClause.ExpressionElement> predicate)
    {
        if (predicate.test(element))
            return true;
        for (WhereClause.ExpressionElement child : element.operations())
        {
            if (anyElement(child, predicate))
                return true;
        }
        return false;
    }

    private static boolean hasLike(WhereClause.ExpressionElement element)
    {
        for (Relation relation : element.relations())
        {
            if (relation.operator().isLike())
                return true;
        }
        return false;
    }
}
