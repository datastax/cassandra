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

import java.util.List;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.SystemKeyspacesFiltering;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.filter.OptimizerOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;

/**
 * DSE modes: refuses at the coordinator, before any replica is chosen, and counts a read a DSE replica cannot read
 * at the pre-4.0 dialect: operators above 3.0.14's, newer expression kinds, disjunctions, index hints, SAI optimizer
 * options, user-defined expressions and GROUP BY with a selector function. It also refuses what a DSE replica reads
 * but evaluates differently or fails on: LIKE patterns other than a prefix, suffix or substring match, and, in DSE 5.1
 * mode, IN in the row filter. Multi-range reads are never built in the mode. Kept apart from {@link DseCompat} so that
 * messaging does not load the CQL and read classes.
 */
public final class DseReadGuard
{
    /** The highest {@link Operator} code Cassandra 3.0.14 defines ({@code LIKE}); DSE refuses anything above it at the dialect. */
    public static final int MAX_PRE40_OPERATOR_CODE = Operator.LIKE.getValue();

    /** The first row-filter expression kind that Cassandra 3.0 does not define: the DS-only kinds start at 100. */
    public static final int FIRST_DS_ONLY_EXPRESSION_KIND = 100;

    /** The row-filter expression kind of a map-entry comparison: an equality only in Cassandra 3.0 and DSE. */
    public static final int MAP_ENTRY_KIND = 1;

    /** The refused LIKE patterns: all but a prefix, a suffix or a substring match ({@link Operator#LIKE_MATCHES}). */
    @VisibleForTesting
    static final String LIKE_PATTERN = "a LIKE pattern other than '<term>%', '%<term>' or '%<term>%'";

    /** An {@link Operator#IN} in the row filter, refused in DSE 5.1 mode only; IN resolved by key selection is not. */
    @VisibleForTesting
    static final String FILTERED_IN = "an IN restriction on a filtered column";

    private DseReadGuard()
    {
    }

    /**
     * Refuses, in the DSE modes, a read that a DSE replica cannot read, or reads differently; a no-op otherwise.
     *
     * @throws InvalidRequestException when the mode is on and the command uses a feature the dialect cannot carry
     */
    public static void checkReadCommand(ReadCommand command)
    {
        if (DseCompat.enabled())
            checkSupportedRead(command);
    }

    private static void checkSupportedRead(ReadCommand command)
    {
        String feature = unsupportedReadFeature(command);
        if (feature != null)
        {
            throw new InvalidRequestException(DseCompatRefusals.refuse("read with " + feature,
                                                                       DseCompatRefusals.Reason.UPGRADE_IN_PROGRESS));
        }
    }

    /** {@link #checkReadCommand} for each command of a read; a no-op, with no iteration, when the mode is off. */
    public static void checkReadCommands(List<? extends ReadCommand> commands)
    {
        if (!DseCompat.enabled())
            return;
        for (ReadCommand command : commands)
            checkSupportedRead(command);
    }

    /** The first DS-only read feature the command uses, or null when the dialect can carry it. */
    @VisibleForTesting
    static String unsupportedReadFeature(ReadCommand command)
    {
        // a filter that needs reconciliation is served: the dialect drops the flag (see ReadCommand.Serializer)
        RowFilter filter = command.rowFilter();
        if (filter.indexHints != null && !(filter.indexHints.included.isEmpty() && filter.indexHints.excluded.isEmpty()))
            return "an index hint";
        if (filter.optimizerOptions != null && filter.optimizerOptions != OptimizerOptions.NONE)
            return "an SAI optimizer option";
        if (filter.containsDisjunctions())
            return "a disjunction (OR) in the WHERE clause";
        // the 3.0 layout has a flat list of expressions only
        if (!filter.root().children().isEmpty())
            return "a nested group of conditions in the WHERE clause";
        for (RowFilter.Expression expression : filter.root().expressions())
        {
            if (expression.kindCode() >= FIRST_DS_ONLY_EXPRESSION_KIND)
                return "a row-filter expression of kind " + expression.kindCode();
            // system_keyspaces_filtering's expression filters local system tables, never read from a DSE replica
            if (expression.isUserDefined() && !SystemKeyspacesFiltering.isFilterExpression(expression))
                return "a user-defined row-filter expression";
            // kind 1 is MAP_EQUALITY in Cassandra 3.0 and DSE: a map entry compared with anything but = is not
            if (expression.kindCode() == MAP_ENTRY_KIND && expression.operator() != Operator.EQ)
                return "a map entry compared with " + expression.operator();
            if (expression.operator() != null && expression.operator().getValue() > MAX_PRE40_OPERATOR_CODE)
                return "the " + expression.operator() + " operator";
            // a pattern with an inner wildcard ('a_b', 'a%b', '%a_b%') or none ('ab'): a DSE replica's row filter
            // matches its internal form as a substring, so the replica returns wrong rows
            if (expression.operator() == Operator.LIKE_MATCHES)
                return LIKE_PATTERN;
            // DSE 5.1 has no IN in its row filter: the read fails on the replica (DSE 6 evaluates it)
            if (expression.operator() == Operator.IN && DseCompat.isDse51())
                return FILTERED_IN;
        }

        AggregationSpecification groupBy = command.limits().groupBySpecification();
        if (groupBy != null && groupBy.kind() == AggregationSpecification.Kind.AGGREGATE_BY_PK_PREFIX_WITH_SELECTOR)
            return "GROUP BY with a selector function";
        return null;
    }
}
