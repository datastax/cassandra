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

package org.apache.cassandra.db.filter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.filter.RowFilter.CellBounds;
import org.apache.cassandra.db.filter.RowFilter.Expression;
import org.apache.cassandra.db.filter.RowFilter.FilterElement;
import org.apache.cassandra.db.filter.RowFilter.SimpleExpression;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.schema.TableMetadata;

/// Simplifies a [FilterElement] by comparing its expressions with the expressions of its direct child elements of the
/// opposite type (an AND with its OR children, or an OR with its AND children), and the branches of an OR between them.
///
/// All the simplifications here return exactly the same rows as the original element, including the rows where the
/// compared columns are null. Note that [Expression#isSatisfiedBy] returns `false` for null values, for all the
/// operators including `!=`, so `a != 0` is not the negation of `a = 0`. This is why `a = 0 OR (a != 0 AND b = 1)` is
/// not simplified to `a = 0 OR b = 1` for columns that can be null.
///
/// The supported simplifications are:
/// * Absorption: `x OR (x AND y)` is replaced by `x`, and `x AND (x OR y)` is replaced by `x`.
/// * Contradiction: in `x AND (e OR y)`, `e` is removed if `x` and `e` can never be satisfied by the same value.
///   For example, `a = 0 AND (a != 0 OR b = 1)` is replaced by `a = 0 AND b = 1`. This is valid for any column,
///   because if `x` is satisfied the value is not null, so `e` can't be satisfied either.
/// * Tautology: in `x OR (e AND y)`, `e` is removed if every non-null value satisfies `x OR e`. For example,
///   `a = 0 OR (a != 0 AND b = 1)` is replaced by `a = 0 OR b = 1`. This is only valid for columns that are never null,
///   because a null value satisfies neither `x` nor `e`. Only clustering columns are considered.
/// * Implied branch: in an OR, a branch is removed if another branch matches all its rows, because it has a subset of
///   its expressions. For example, `(x AND y) OR (x AND y AND z)` is replaced by `x AND y`, and `x OR x` by `x`.
///   A query that relaxes its criteria in each branch, such as `(x AND y AND z) OR (x AND y) OR x`, is reduced to `x`.
///
/// The simplifications only look at the expressions of the element and at the expressions of its direct children.
final class RowFilterSimplifier
{
    private RowFilterSimplifier()
    {
    }

    /// Simplifies the specified element.
    ///
    /// @param element the element to simplify
    /// @param table the table of the queried data
    /// @param hints the index hints of the query
    /// @return the specified element if there is nothing to simplify, [FilterElement#REJECT_ALL] if the element is
    /// found to be unsatisfiable, or a simplified copy of the element otherwise
    static FilterElement simplify(FilterElement element, TableMetadata table, IndexHints hints)
    {
        FilterElement simplified = simplifyChildren(element, table, hints);

        // a removed branch could have the only expression that an included index can serve
        if (!simplified.isDisjunction() || !hints.included.isEmpty())
            return simplified;

        return removeImpliedBranches(simplified);
    }

    /// Simplifies the specified element against its direct children of the opposite type (absorption, contradiction
    /// and tautology).
    private static FilterElement simplifyChildren(FilterElement element, TableMetadata table, IndexHints hints)
    {
        List<Expression> parentExpressions = element.expressions();
        if (parentExpressions.isEmpty() || element.children().isEmpty())
            return element;

        // The expressions of the new element. It starts with the original ones, but it can get more expressions
        // moved from the simplified children.
        List<Expression> expressions = new ArrayList<>(parentExpressions);
        List<FilterElement> children = new ArrayList<>(element.children().size());
        boolean changed = false;

        for (FilterElement child : element.children())
        {
            // only the children of the opposite type can be simplified
            if (child.isDisjunction() == element.isDisjunction())
            {
                children.add(child);
                continue;
            }

            if (isAbsorbed(parentExpressions, child))
            {
                changed = true;
                continue;
            }

            List<Expression> remaining = new ArrayList<>(child.expressions().size());
            for (Expression expression : child.expressions())
            {
                if (!isRedundant(element.isDisjunction(), parentExpressions, expression, table, hints))
                    remaining.add(expression);
            }

            if (remaining.size() == child.expressions().size())
            {
                children.add(child);
                continue;
            }

            // An empty disjunction is always false, and so is the conjunction that contains it.
            if (remaining.isEmpty() && child.children().isEmpty())
            {
                if (!element.isDisjunction())
                    return FilterElement.REJECT_ALL;

                // An empty conjunction is always true, but an empty filter would also stop filtering out the
                // partitions that only have a static row, so the child is kept.
                children.add(child);
                continue;
            }

            changed = true;

            // If there is a single expression left it is moved to the parent, unless the parent already has an
            // expression on the same column. That would produce combinations of restrictions on the same column
            // that CQL doesn't allow, such as `a > 5 AND a > 7`.
            // Static expressions are not moved to disjunctions, because RowFilter#filter splits the filter in a
            // partition-level tree and a row-level tree that are applied as a conjunction. That is not equivalent
            // to the original filter if a disjunction mixes static and non-static expressions at the same level.
            if (remaining.size() == 1
                && child.children().isEmpty()
                && !hasExpressionOnColumn(expressions, remaining.get(0))
                && !(element.isDisjunction() && isPartitionLevel(remaining.get(0))))
                expressions.add(remaining.get(0));
            else
                children.add(new FilterElement(child.isDisjunction(), remaining, child.children()));
        }

        return changed ? new FilterElement(element.isDisjunction(), expressions, children) : element;
    }

    /// Returns whether the specified child can be removed because it contains any of the expressions of its parent.
    /// In `x OR (x AND y)` and `x AND (x OR y)` the child is redundant, because it can't change the result of its parent.
    private static boolean isAbsorbed(List<Expression> parentExpressions, FilterElement child)
    {
        for (Expression expression : child.expressions())
        {
            if (isComparable(expression) && parentExpressions.contains(expression))
                return true;
        }
        return false;
    }

    /// Removes the branches of the specified disjunction that are implied by another of its branches: if a branch has all
    /// the expressions of a branch made only of expressions, all its rows match that branch too, so it adds no rows.
    /// Of two equivalent branches, the first one is kept. Branches are compared in pairs, which is fine for the size
    /// of the disjunctions of a query.
    ///
    /// @return the specified disjunction if no branch is removed, the only branch left if it's a child element,
    /// or a disjunction with the remaining branches otherwise
    private static FilterElement removeImpliedBranches(FilterElement disjunction)
    {
        List<Expression> expressions = disjunction.expressions();
        List<FilterElement> children = disjunction.children();
        int size = expressions.size() + children.size();
        if (size < 2)
            return disjunction;

        List<Branch> branches = new ArrayList<>(size);
        for (Expression expression : expressions)
            branches.add(Branch.of(expression));
        for (FilterElement child : children)
            branches.add(Branch.of(child));

        List<Expression> keptExpressions = new ArrayList<>(expressions.size());
        List<FilterElement> keptChildren = new ArrayList<>(children.size());
        for (int i = 0; i < size; i++)
        {
            if (isImplied(i, branches))
                continue;

            if (i < expressions.size())
                keptExpressions.add(expressions.get(i));
            else
                keptChildren.add(children.get(i - expressions.size()));
        }

        if (keptExpressions.size() + keptChildren.size() == size)
            return disjunction;

        // a disjunction with a single child is that child, as in RowFilter.Builder#flattenOrBuild
        if (keptExpressions.isEmpty() && keptChildren.size() == 1)
            return keptChildren.get(0);

        return new FilterElement(true, keptExpressions, keptChildren);
    }

    /// Returns whether another branch matches all the rows of the branch at the specified position.
    private static boolean isImplied(int index, List<Branch> branches)
    {
        Branch branch = branches.get(index);
        for (int i = 0; i < branches.size(); i++)
        {
            Branch other = branches.get(i);
            if (i != index && other.implies(branch) && (i < index || !branch.implies(other)))
                return true;
        }
        return false;
    }

    /// The expressions that all the rows matching a branch of a disjunction satisfy.
    private static final class Branch
    {
        /// The comparable expressions that all the rows of the branch satisfy.
        private final Set<Expression> required;
        /// Whether the branch has no other condition than the [#required] expressions.
        private final boolean isExact;

        private Branch(Set<Expression> required, boolean isExact)
        {
            this.required = required;
            this.isExact = isExact;
        }

        static Branch of(Expression expression)
        {
            return isComparable(expression)
                   ? new Branch(Set.of(expression), true)
                   : new Branch(Collections.emptySet(), false);
        }

        static Branch of(FilterElement element)
        {
            if (element.isDisjunction())
                return new Branch(Collections.emptySet(), false);

            Set<Expression> required = new HashSet<>();
            boolean isExact = element.children().isEmpty();
            for (Expression expression : element.expressions())
            {
                if (isComparable(expression))
                    required.add(expression);
                else
                    isExact = false;
            }
            return new Branch(required, isExact);
        }

        /// Returns whether all the rows matching the other branch match this branch too. An empty conjunction matches
        /// all the rows, but it's not used to remove branches, as it also keeps the partitions with only a static row.
        boolean implies(Branch other)
        {
            return isExact && !required.isEmpty() && other.required.containsAll(required);
        }
    }

    /// Returns whether the specified expression can be compared to other expressions.
    /// The ordering and the custom expressions are not predicates on the values of a column.
    private static boolean isComparable(Expression expression)
    {
        return !expression.isOrderingExpression() && !expression.isCustom() && !expression.isUserDefined();
    }

    /// Returns whether the specified expression of a child element can be removed because of the specified expressions
    /// of its parent element.
    ///
    /// @param parentIsDisjunction whether the parent is a disjunction, so the child is a conjunction (tautology),
    /// or the parent is a conjunction, so the child is a disjunction (contradiction)
    private static boolean isRedundant(boolean parentIsDisjunction,
                                       List<Expression> parentExpressions,
                                       Expression expression,
                                       TableMetadata table,
                                       IndexHints hints)
    {
        for (Expression parentExpression : parentExpressions)
        {
            if (parentIsDisjunction
                ? isTautology(parentExpression, expression, table, hints)
                : areMutuallyExclusive(parentExpression, expression, table, hints))
                return true;
        }
        return false;
    }

    private static boolean isPartitionLevel(Expression expression)
    {
        return expression.column().isStatic() || expression.column().isPartitionKey();
    }

    private static boolean hasExpressionOnColumn(List<Expression> expressions, Expression expression)
    {
        for (Expression other : expressions)
        {
            if (other.column().equals(expression.column()))
                return true;
        }
        return false;
    }

    /// Returns the type used to compare the values of the specified expressions, or `null` if the expressions can't be
    /// compared. Only simple expressions on the same column with an `=`, `!=` or slice operator can be compared.
    @Nullable
    private static AbstractType<?> comparableType(Expression left, Expression right, TableMetadata table, IndexHints hints)
    {
        if (!(left instanceof SimpleExpression) || !(right instanceof SimpleExpression))
            return null;

        if (!left.column().equals(right.column()) || left.analyzer() != null || right.analyzer() != null)
            return null;

        AbstractType<?> type = CellBounds.boundValueType(left, table, hints);
        if (type == null || CellBounds.boundValueType(right, table, hints) == null)
            return null;

        return type;
    }

    /// Returns whether every non-null value satisfies at least one of the specified expressions.
    /// This is only considered for clustering columns, because they are never null. A null value satisfies no
    /// expression, not even `!=`, so for other columns `x OR e` can reject rows even if `x` and `e` are complementary.
    /// For example, `x = 1` and `x != 1`, `x != 1` and `x != 2`, or `x < 2` and `x >= 2` form a tautology.
    static boolean isTautology(Expression left, Expression right, TableMetadata table, IndexHints hints)
    {
        if (!left.column().isClusteringColumn())
            return false;

        AbstractType<?> type = comparableType(left, right, table, hints);
        if (type == null)
            return false;

        Operator leftOperator = left.operator();
        Operator rightOperator = right.operator();

        // `x != a` accepts every value but `a`, so it only needs the other expression to accept `a`
        if (leftOperator == Operator.NEQ)
            return rightOperator.isSatisfiedBy(type, left.value, right.value);

        if (rightOperator == Operator.NEQ)
            return leftOperator.isSatisfiedBy(type, right.value, left.value);

        // a lower bound and an upper bound cover all the values if they overlap, such as `x < 2 OR x > 1`,
        // or if they touch at an included value, such as `x < 1 OR x >= 1`
        if (leftOperator.isSlice() && rightOperator.isSlice() && isLowerBound(leftOperator) != isLowerBound(rightOperator))
        {
            boolean leftIsLower = isLowerBound(leftOperator);
            Operator lowerOperator = leftIsLower ? leftOperator : rightOperator;
            Operator upperOperator = leftIsLower ? rightOperator : leftOperator;
            int comparison = type.compareForCQL(leftIsLower ? left.value : right.value,
                                                leftIsLower ? right.value : left.value);
            return comparison < 0 || (comparison == 0 && (lowerOperator == Operator.GTE || upperOperator == Operator.LTE));
        }

        return false;
    }

    /// Returns whether it's impossible for the same value to satisfy both specified expressions.
    /// Only simple expressions on the same column with an `=`, `!=` or slice operator are considered.
    /// For example, `x = 1` and `x != 1`, `x = 1` and `x = 2`, or `x < 1` and `x > 2` are mutually exclusive.
    static boolean areMutuallyExclusive(Expression left, Expression right, TableMetadata table, IndexHints hints)
    {
        AbstractType<?> type = comparableType(left, right, table, hints);
        if (type == null)
            return false;

        Operator leftOperator = left.operator();
        Operator rightOperator = right.operator();

        if (leftOperator == Operator.EQ)
            return !rightOperator.isSatisfiedBy(type, left.value, right.value);

        if (rightOperator == Operator.EQ)
            return !leftOperator.isSatisfiedBy(type, right.value, left.value);

        // a lower bound and an upper bound can define an empty range, such as `x < 1 AND x > 2`
        if (leftOperator.isSlice() && rightOperator.isSlice() && isLowerBound(leftOperator) != isLowerBound(rightOperator))
        {
            CellBounds bounds = new CellBounds(type);
            bounds.add(leftOperator, left.value);
            bounds.add(rightOperator, right.value);
            return bounds.isUnsatisfiable();
        }

        return false;
    }

    private static boolean isLowerBound(Operator operator)
    {
        return operator == Operator.GT || operator == Operator.GTE;
    }
}
