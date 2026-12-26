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
package org.apache.cassandra.db.view;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.selection.RawSelector;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.cql3.statements.SelectOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;

/**
 * A View copies data from a base table into a view table which can be queried independently from the
 * base. Every update which targets the base table must be fed through the {@link ViewManager} to ensure
 * that if a view needs to be updated, the updates are properly created and fed into the view.
 */
public class View
{
    public final static String USAGE_WARNING = "Materialized views are experimental and are not recommended for production use.";

    private static final Logger logger = LoggerFactory.getLogger(View.class);

    public final String name;
    // the definition and the base table it was given with
    private volatile Definition definition;

    private final ColumnFamilyStore baseCfs;

    public volatile List<ColumnMetadata> baseNonPKColumnsInViewPK;
    // the roles of the base columns of a view in DSE's format, null for other views
    private volatile ViewColumns columns;
    private ViewBuilder builder;

    // the view's internal SELECT and its query, prepared from the definition and base table they hold
    private volatile Statements statements;

    public View(ViewMetadata definition, ColumnFamilyStore baseCfs)
    {
        this.baseCfs = baseCfs;
        this.name = definition.name();

        updateDefinition(definition);
    }

    public ViewMetadata getDefinition()
    {
        return definition.view;
    }

    /**
     * This updates the columns stored which are dependent on the base TableMetadata.
     */
    public void updateDefinition(ViewMetadata definition)
    {
        TableMetadata base = baseCfs.metadata.get();
        this.definition = new Definition(definition, base);
        // the definition of a view in DSE's format changes with that of its base, as when the base gets a column
        if (definition.isDseFormat())
        {
            this.columns = ViewColumns.create(base, definition);
            this.baseNonPKColumnsInViewPK = columns.regularBaseColumnsInViewPrimaryKey();
        }
        else
        {
            this.baseNonPKColumnsInViewPK = ViewColumns.regularBaseColumnsInPrimaryKey(base, definition);
        }
    }

    /**
     * The roles of the base columns of this view, which must be in DSE's format.
     */
    ViewColumns columns()
    {
        assert getDefinition().isDseFormat() : this.name + " isn't a view in DSE's format";
        return columns;
    }

    /**
     * The column of a view in DSE's format, of the given metadata, that a cell of the base column goes to: its hidden
     * column if it has one, otherwise the column of the same name if it selects the base column, otherwise null.
     */
    @Nullable
    public static ColumnMetadata getPhysicalColumn(TableMetadata metadata, ColumnMetadata baseColumn)
    {
        ColumnMetadata hidden = metadata.getColumn(ViewColumns.hiddenColumnName(baseColumn.name));
        if (hidden != null && hidden.isHidden())
            return hidden;
        ColumnMetadata column = metadata.getColumn(baseColumn.name);
        return column == null || column.isHidden() ? null : column;
    }

    /**
     * The view column corresponding to the provided base column. This <b>can</b>
     * return {@code null} if the column is denormalized in the view.
     */
    public ColumnMetadata getViewColumn(ColumnMetadata baseColumn)
    {
        return getDefinition().metadata.getColumn(baseColumn.name);
    }

    /**
     * The base column corresponding to the provided view column. This should
     * never return {@code null} since a view can't have its "own" columns.
     */
    public ColumnMetadata getBaseColumn(ColumnMetadata viewColumn)
    {
        ColumnMetadata baseColumn = baseCfs.metadata().getColumn(viewColumn.name);
        assert baseColumn != null;
        return baseColumn;
    }

    /**
     * Whether the view might be affected by the provided update.
     * <p>
     * Note that having this method return {@code true} is not an absolute guarantee that the view will be
     * updated, just that it most likely will, but a {@code false} return guarantees it won't be affected).
     *
     * @param partitionKey the partition key that is updated.
     * @param update the update being applied.
     * @return {@code false} if we can guarantee that inserting {@code update} for key {@code partitionKey}
     * won't affect the view in any way, {@code true} otherwise.
     */
    public boolean mayBeAffectedBy(DecoratedKey partitionKey, Row update)
    {
        // We can guarantee that the view won't be affected if:
        //  - the clustering is excluded by the view filter (note that this isn't true of the filter on regular columns:
        //    even if an update don't match a view condition on a regular column, that update can still invalidate an pre-existing
        //    entry).
        //  - or the update don't modify any of the columns impacting the view (where "impacting" the view means that column is
        //    neither included in the view, nor used by the view filter).
        if (!getReadQuery().selectsClustering(partitionKey, update.clustering()))
            return false;
        return true;
    }

    /**
     * Whether a given base row matches the view filter (and thus if is should have a corresponding entry).
     * <p>
     * Note that this differs from {@link #mayBeAffectedBy} in that the provide row <b>must</b> be the current
     * state of the base row, not just some updates to it. This method also has no false positive: a base
     * row either do or don't match the view filter.
     *
     * @param partitionKey the partition key that is updated.
     * @param baseRow the current state of a particular base row.
     * @param statements the view's statements the operation uses ({@link #statements()}).
     * @param filter the row filter of the view's SELECT.
     * @param nowInSec the current time in seconds (to decide what is live and what isn't).
     * @return {@code true} if {@code baseRow} matches the view filters, {@code false} otherwise.
     */
    boolean matchesViewFilter(DecoratedKey partitionKey, Row baseRow, Statements statements, RowFilter filter,
                              long nowInSec)
    {
        return statements.query.selectsClustering(partitionKey, baseRow.clustering())
            && filter.isSatisfiedBy(baseCfs.metadata(), partitionKey, baseRow, nowInSec);
    }

    /**
     * Returns the SelectStatement used to populate and filter this view.  Internal users should access the select
     * statement this way to ensure it has been prepared.
     */
    SelectStatement getSelectStatement()
    {
        return statements().select;
    }

    /**
     * Returns the ReadQuery used to filter this view.  Internal users should access the query this way to ensure it
     * has been prepared.
     */
    ReadQuery getReadQuery()
    {
        return statements().query;
    }

    /**
     * The view's internal SELECT and its query, for an operation to use throughout. They are prepared again each time
     * the view is given a definition, against the base table it was given with: the schema can already hold the next
     * base table, which the definition doesn't match.
     */
    Statements statements()
    {
        Definition definition = this.definition;
        Statements statements = this.statements;
        if (statements == null || statements.definition != definition)
        {
            SelectStatement select = prepare(definition);
            statements = new Statements(definition, select, select.queryForView(FBUtilities.nowInSeconds()));
            this.statements = statements;
        }
        return statements;
    }

    private SelectStatement prepare(Definition definition)
    {
        SelectStatement.Parameters parameters =
            new SelectStatement.Parameters(Collections.emptyList(),
                                           Collections.emptyList(),
                                           false,
                                           true,
                                           false);

        SelectStatement.RawStatement rawSelect =
            new SelectStatement.RawStatement(new QualifiedName(baseCfs.getKeyspaceName(), baseCfs.name),
                                             parameters,
                                             selectClause(definition.view),
                                             definition.view.whereClause,
                                             null,
                                             null,
                                             null,
                                             SelectOptions.EMPTY);

        rawSelect.setBindVariables(Collections.emptyList());

        return rawSelect.prepare(ClientState.forInternalCalls(), definition.base, true);
    }

    private static List<RawSelector> selectClause(ViewMetadata definition)
    {
        List<RawSelector> selectors = new ArrayList<>(definition.metadata.columns().size());
        for (ColumnMetadata column : definition.metadata.columns())
        {
            if (!column.isHidden())
                selectors.add(new RawSelector(Selectable.RawIdentifier.forQuoted(column.name.toString()), null));
        }
        return selectors;
    }

    public synchronized void build()
    {
        stopBuild();
        builder = new ViewBuilder(baseCfs, this);
        builder.start();
    }

    /**
     * Builds this view again from this node's base data, without removing its rows: stops a running build, then clears
     * this node's build state of the view so that the build covers every local range again.
     */
    public synchronized void forceRebuild()
    {
        if (baseCfs.keyspace.viewManager.getByName(name) != this)
            throw new IllegalStateException(String.format("Materialized view %s.%s was dropped",
                                                          baseCfs.keyspace.getName(), name));
        stopBuild();
        SystemKeyspace.setViewRemoved(baseCfs.keyspace.getName(), name);
        build();
    }

    /**
     * Stops the building of this view, no-op if it isn't building.
     */
    synchronized void stopBuild()
    {
        if (builder != null)
        {
            logger.debug("Stopping current view builder due to schema change or truncate");
            builder.stop();
            builder = null;
        }
    }

    @Nullable
    public static TableMetadataRef findBaseTable(String keyspace, String viewName)
    {
        ViewMetadata view = Schema.instance.getView(keyspace, viewName);
        return (view == null) ? null : Schema.instance.getTableMetadataRef(view.baseTableId);
    }

    // TODO: REMOVE
    public static Iterable<ViewMetadata> findAll(String keyspace, String baseTable)
    {
        KeyspaceMetadata ksm = Schema.instance.getKeyspaceMetadata(keyspace);
        return Iterables.filter(ksm.views, view -> view.baseTableName.equals(baseTable));
    }

    public boolean hasSamePrimaryKeyColumnsAsBaseTable()
    {
        return baseNonPKColumnsInViewPK.isEmpty();
    }

    /**
     * When views contains a primary key column that is not part
     * of the base table primary key, we use that column liveness
     * info as the view PK, to ensure that whenever that column
     * is not live in the base, the row is not live in the view.
     *
     * This is done to prevent cells other than the view PK from
     * making the view row alive when the view PK column is not
     * live in the base. So in this case we tie the row liveness,
     * to the primary key liveness.
     *
     * See CASSANDRA-11500 for context.
     */
    public boolean enforceStrictLiveness()
    {
        return !baseNonPKColumnsInViewPK.isEmpty();
    }

    static final class Definition
    {
        final ViewMetadata view;
        final TableMetadata base;

        Definition(ViewMetadata view, TableMetadata base)
        {
            this.view = view;
            this.base = base;
        }
    }

    static final class Statements
    {
        final Definition definition;
        final SelectStatement select;
        final ReadQuery query;

        Statements(Definition definition, SelectStatement select, ReadQuery query)
        {
            this.definition = definition;
            this.select = select;
            this.query = query;
        }
    }
}
