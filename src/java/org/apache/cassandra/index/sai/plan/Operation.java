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

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;

import org.apache.cassandra.cql3.FieldPath;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.utils.TreeFormatter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.serializers.ListSerializer;

public class Operation
{
    public enum OperationType
    {
        AND, OR;

        public boolean apply(boolean a, boolean b)
        {
            switch (this)
            {
                case OR:
                    return a | b;

                case AND:
                    return a & b;

                default:
                    throw new AssertionError();
            }
        }
    }

    @VisibleForTesting
    protected static ListMultimap<ColumnMetadata, Expression> analyzeGroup(QueryController controller,
                                                                           OperationType op,
                                                                           List<RowFilter.Expression> expressions)
    {
        // The expressions are grouped by target: a column, or a field of a column (the expressions on different
        // fields of a column, or on a column and on its fields, are independent: e.g. the bounds of 'addr.city >= x'
        // and 'addr.zip <= y' must not be combined into one range). The result is keyed by column, with the
        // expressions of each target next to each other.
        ListMultimap<List<Object>, Expression> analyzedByTarget = ArrayListMultimap.create();
        Map<List<Object>, Boolean> targetIsMultiExpression = new HashMap<>();

        // sort all of the expressions in the operation by name, field and priority of the logical operator
        // this gives us an efficient way to handle inequality and combining into ranges without extra processing
        // and converting expressions from one type to another.
        expressions.sort((a, b) -> {
            int cmp = a.column().compareTo(b.column());
            if (cmp == 0)
                cmp = compareFieldPaths(a.fieldPath(), b.fieldPath());
            return cmp == 0 ? -Integer.compare(getPriority(a.operator()), getPriority(b.operator())) : cmp;
        });

        for (final RowFilter.Expression e : expressions)
        {
            IndexContext indexContext = controller.getContext(e);
            List<Object> target = Arrays.asList(e.column(), e.fieldPath());
            List<Expression> perColumn = analyzedByTarget.get(target);

            AbstractAnalyzer.AnalyzerFactory analyzerFactory = indexContext.getQueryAnalyzerFactory();
            AbstractAnalyzer analyzer = analyzerFactory.create();
            try
            {
                analyzer.reset(e.getIndexValue());

                // EQ/LIKE_*/NOT_EQ can have multiple expressions e.g. text = "Hello World",
                // becomes text = "Hello" AND text = "World" because "space" is always interpreted as a split point (by analyzer),
                // CONTAINS/CONTAINS_KEY are always treated as multiple expressions since they currently only targetting
                // collections, NOT_EQ is made an independent expression only in case of pre-existing multiple EQ expressions, or
                // if there is no EQ operations and NOT_EQ is met or a single NOT_EQ expression present,
                // in such case we know exactly that there would be no more EQ/RANGE expressions for given column
                // since NOT_EQ has the lowest priority.
                boolean isMultiExpression = targetIsMultiExpression.getOrDefault(target, Boolean.FALSE);
                switch (e.operator())
                {
                    // case BM25: leave it at the default of `false`
                    case EQ:
                        // EQ operator will always be a multiple expression because it is being used by map entries
                        isMultiExpression = indexContext.isNonFrozenCollection();

                        // EQ wil behave like ANALYZER_MATCHES for analyzed columns if the analyzer supports EQ queries
                        isMultiExpression |= indexContext.isAnalyzed() && analyzerFactory.supportsEquals();
                        break;
                    case CONTAINS:
                    case CONTAINS_KEY:
                    case NOT_CONTAINS:
                    case NOT_CONTAINS_KEY:
                    // LIKE is only served by indexes without analyzer, so the no-op analyzer below yields exactly
                    // one token for the pattern: the pattern itself.
                    case LIKE_PREFIX:
                    case LIKE_SUFFIX:
                    case LIKE_CONTAINS:
                    case LIKE_MATCHES:
                    case ANALYZER_MATCHES:
                        isMultiExpression = true;
                        break;
                    case NEQ:
                        // NEQ operator will always be a multiple expression if it is the only operator
                        // (e.g. multiple NEQ expressions)
                        isMultiExpression = isMultiExpression || perColumn.isEmpty();
                        // but the NEQs on a field inside collection elements are combined into one NOT_EQ with
                        // exclusions (see below)
                        if (isOnMultiValuedPath(e))
                            isMultiExpression = false;
                        break;
                }
                targetIsMultiExpression.put(target, isMultiExpression);

                if (e.operator() == Operator.IS_NOT)
                {
                    // IS NOT NULL on a field has no operand to analyze: all the terms of the index; combined with the
                    // previous expression on the same single-valued target, which implies it
                    if (perColumn.isEmpty() || op != OperationType.AND || isOnMultiValuedPath(e) || !Iterables.getLast(perColumn).context.equals(indexContext))
                        perColumn.add(new Expression(indexContext).add(Operator.IS_NOT, ByteBuffer.allocate(0)));
                    else
                        Iterables.getLast(perColumn).add(Operator.IS_NOT, ByteBuffer.allocate(0));
                }
                else if (isMultiExpression)
                {
                    if (!analyzer.hasNext())
                    {
                        perColumn.add(new Expression(indexContext).add(e.operator(), ByteBuffer.allocate(0)));
                    }
                    else
                    {
                        // The hasNext implementation has a side effect, so we need to call next before calling hasNext
                        do
                        {
                            final ByteBuffer token = analyzer.next();
                            perColumn.add(new Expression(indexContext).add(e.operator(), token.duplicate()));
                        }
                        while (analyzer.hasNext());
                    }
                }
                else if (e instanceof RowFilter.GeoDistanceExpression)
                {
                    RowFilter.GeoDistanceExpression distance = ((RowFilter.GeoDistanceExpression) e);
                    Expression expression = new Expression(indexContext)
                                     .add(distance.getDistanceOperator(), distance.getDistance().duplicate())
                                     .add(Operator.BOUNDED_ANN, e.getIndexValue().duplicate());
                    perColumn.add(expression);
                }
                else
                // "range" or not-equals operator, combines both bounds together into the single expression,
                // if operation of the group is AND, otherwise we are forced to create separate expressions,
                // not-equals is combined with the range iff operator is AND.
                {
                    Expression range;
                    // An expression is combined with the previous one only if both have the same context. An
                    // index may serve NEQ but not the ranges (see IndexContext#supports), e.g. on a frozen tuple:
                    // for x != (1, 2) AND x > (0, 0) the NEQ has the context of the index and the range the context
                    // of the column without index, so they stay two expressions, the first one searched in the
                    // index and the second one applied as a filter.
                    // The expressions on a field inside collection elements are never combined: each of them is
                    // satisfied by some element (by no element for a NEQ), possibly a different one for each
                    // expression, as RowFilter.FieldExpression evaluates them, while a combined range (or a range with
                    // exclusions) would be evaluated on each element, requiring a single element to satisfy all of
                    // them (e.g. the candidates of 'addrs CONTAINS (zip >= 150 AND zip < 300)' select the rows with an
                    // element whose zip is >= 150, and an element whose zip is < 300). The only exception is the AND of NEQs (a NOT IN):
                    // "no element is equal to a" and "no element is equal to b" is "no element is equal to a or b",
                    // one NOT_EQ with exclusions, served by a single anti-join (all the keys minus the keys matching
                    // any of the values, see Expression#negations) and evaluated as "no value excluded" on each element.
                    if (perColumn.size() == 0
                        || op != OperationType.AND
                        || e instanceof RowFilter.MapComparisonExpression
                        || isOnMultiValuedPath(e) && !(e.operator() == Operator.NEQ && Iterables.getLast(perColumn).getOp() == Expression.Op.NOT_EQ)
                        || !Iterables.getLast(perColumn).context.equals(indexContext))
                    {
                        range = new Expression(indexContext);
                        perColumn.add(range);
                    }
                    else
                    {
                        range = Iterables.getLast(perColumn);
                    }

                    if (!TypeUtil.isLiteral(indexContext.getValidator()))
                    {
                        range.add(e.operator(), e.getIndexValue().duplicate());
                    }
                    else if (e instanceof RowFilter.MapComparisonExpression)
                    {
                        var map = (RowFilter.MapComparisonExpression) e;
                        var operator = map.operator();
                        switch (operator) {
                            case EQ:
                            case NEQ:
                                range.add(operator, map.getIndexValue().duplicate());
                                break;
                            case GT:
                            case GTE:
                                range.add(operator, map.getLowerBound().duplicate());
                                range.add(Operator.LTE, map.getUpperBound().duplicate());
                                break;
                            case LT:
                            case LTE:
                                range.add(Operator.GTE, map.getLowerBound().duplicate());
                                range.add(operator, map.getUpperBound().duplicate());
                                break;
                            default:
                                throw new InvalidRequestException("Unexpected operator: " + operator);
                        }
                    }
                    else
                    {
                        while (analyzer.hasNext())
                        {
                            ByteBuffer term = analyzer.next();
                            range.add(e.operator(), term.duplicate());
                        }
                    }
                }
            }
            finally
            {
                analyzer.end();
            }
        }

        ListMultimap<ColumnMetadata, Expression> analyzed = ArrayListMultimap.create();
        for (List<Object> target : analyzedByTarget.keySet())
            analyzed.putAll((ColumnMetadata) target.get(0), analyzedByTarget.get(target));
        return analyzed;
    }

    /**
     * @return whether the expression is on a field inside the elements of a collection
     */
    private static boolean isOnMultiValuedPath(RowFilter.Expression expression)
    {
        return expression.fieldPath() != null && expression.fieldPath().hasElements();
    }

    /**
     * Orders the field paths of the expressions on a column: the expressions on the whole column first.
     */
    private static int compareFieldPaths(@Nullable FieldPath a, @Nullable FieldPath b)
    {
        if (Objects.equals(a, b))
            return 0;
        if (a == null)
            return -1;
        if (b == null)
            return 1;
        List<FieldPath.Step> stepsA = a.steps();
        List<FieldPath.Step> stepsB = b.steps();
        for (int i = 0; i < Math.min(stepsA.size(), stepsB.size()); i++)
        {
            FieldPath.Step stepA = stepsA.get(i);
            FieldPath.Step stepB = stepsB.get(i);
            int cmp = stepA.kind.compareTo(stepB.kind);
            if (cmp == 0)
                cmp = Integer.compare(stepA.position, stepB.position);
            if (cmp != 0)
                return cmp;
        }
        return Integer.compare(stepsA.size(), stepsB.size());
    }

    private static int getPriority(org.apache.cassandra.cql3.Operator op)
    {
        switch (op)
        {
            case EQ:
                return 7;

            case CONTAINS:
            case CONTAINS_KEY:
                return 6;

            case LIKE_PREFIX:
            case LIKE_SUFFIX:
            case LIKE_CONTAINS:
            case LIKE_MATCHES:
                return 5;

            case GTE:
            case GT:
                return 4;

            case LTE:
            case LT:
                return 3;

            case NOT_CONTAINS:
            case NOT_CONTAINS_KEY:
                return 2;

            case NEQ:
                return 1;

            // IS NOT NULL on a field is strictly last (below the other operators, also those of the default case):
            // it's combined with the previous expression on the same single-valued field, whatever its operator
            // (see analyzeGroup and Expression#add), which keeps its operation and bounds
            case IS_NOT:
                return -1;

            default:
                return 0;
        }
    }

    public static abstract class Node
    {
        ListMultimap<ColumnMetadata, Expression> expressionMap;

        boolean canFilter()
        {
            return (expressionMap != null && !expressionMap.isEmpty()) || !children().isEmpty() ;
        }

        List<Node> children()
        {
            return Collections.emptyList();
        }

        void add(Node child)
        {
            throw new UnsupportedOperationException();
        }

        RowFilter.Expression expression()
        {
            throw new UnsupportedOperationException();
        }

        /**
         * Analyze the tree, potentially flattening it and storing the result in expressionMap.
         */
        abstract void analyze(QueryController controller);

        abstract FilterTree filterTree();

        abstract Plan.KeysIteration plan(QueryController controller);

        static Node buildTree(QueryController controller, List<RowFilter.Expression> expressions, List<RowFilter.FilterElement> children, boolean isDisjunction)
        {
            return buildTree(controller, expressions, children, isDisjunction, false);
        }

        /**
         * @param underDisjunction whether an ancestor of the node is an OR: the keys of the node are then not
         * necessarily those the query reads (they're united with other keys)
         */
        private static Node buildTree(QueryController controller,
                                      List<RowFilter.Expression> expressions,
                                      List<RowFilter.FilterElement> children,
                                      boolean isDisjunction,
                                      boolean underDisjunction)
        {
            boolean inDisjunction = underDisjunction || isDisjunction;
            OperatorNode node = isDisjunction ? new OrNode() : new AndNode();
            for (RowFilter.Expression expression : expressions)
            {
                if (expression instanceof RowFilter.ElementMatchExpression)
                    node.add(new ElementNode(controller, (RowFilter.ElementMatchExpression) expression, !inDisjunction));
                else
                    node.add(buildExpression(controller, expression, isDisjunction));
            }
            for (RowFilter.FilterElement child : children)
                node.add(buildTree(controller, child.expressions(), child.children(), child.isDisjunction(), inDisjunction));
            return node;
        }

        static Node buildTree(QueryController controller, RowFilter.FilterElement filterOperation)
        {
            return buildTree(controller, filterOperation.expressions(), filterOperation.children(), filterOperation.isDisjunction());
        }

        static Node buildExpression(QueryController controller, RowFilter.Expression expression, boolean isDisjunction)
        {
            // the groups are built by buildTree, which knows whether an OR is above them
            assert !(expression instanceof RowFilter.ElementMatchExpression) : "CONTAINS (...) groups are built by buildTree: " + expression;

            // a restriction on a field that no index serves only filters the rows
            if (expression.fieldPath() != null && !controller.getContext(expression).isIndexed())
                return new RowFilterNode(controller, expression);

            if (expression.operator() == Operator.IN)
            {
                OperatorNode node = new OrNode();
                int size = ListSerializer.readCollectionSize(expression.getIndexValue(), ByteBufferAccessor.instance);
                int offset = ListSerializer.sizeOfCollectionSize();
                for (int index = 0; index < size; index++)
                {
                    ByteBuffer value = CollectionSerializer.readValue(expression.getIndexValue(), ByteBufferAccessor.instance, offset);
                    // an IN on a field is an OR of EQs on the same field
                    RowFilter.Expression eq = expression.fieldPath() == null
                                              ? new RowFilter.SimpleExpression(expression.column(), Operator.EQ, value, expression.analyzer(), expression.annOptions())
                                              : new RowFilter.FieldExpression(expression.column(), expression.fieldPath(), Operator.EQ, value, expression.analyzer());
                    node.add(new ExpressionNode(eq));
                    offset += TypeSizes.INT_SIZE + ByteBufferAccessor.instance.getInt(expression.getIndexValue(), offset);
                }
                if (node.children().size() == 1)
                    return node.children().get(0);
                if (node.children().isEmpty())
                    return new EmptyNode();
                return node;
            }
            else if (isDisjunction && (expression.operator() == Operator.ANALYZER_MATCHES ||
                                       expression.operator() == Operator.EQ && controller.getContext(expression).isAnalyzed()))
            {
                // In case of having a tokenizing query_analyzer (such as NGram) with OR, we need to split the
                // expression into multiple expressions and intersect them.
                // The additional node in case of no tokenization will be taken care of in Plan.Factory#intersection()
                OperatorNode node = new AndNode();
                node.add(new ExpressionNode(expression));
                return node;
            }
            else
                return new ExpressionNode(expression);
        }

        Node analyzeTree(QueryController controller)
        {
            analyze(controller);
            return this;
        }

        @VisibleForTesting
        FilterTree buildFilter(QueryController controller)
        {
            analyze(controller);
            return filterTree();
        }

        /**
         * Formats the whole operation tree as a pretty tree.
         */
        public final String toStringRecursive()
        {
            TreeFormatter<Node> formatter = new TreeFormatter<>(Node::toString, Node::children);
            return formatter.format(this);
        }
    }

    static abstract class OperatorNode extends Node
    {
        List<Node> children = new ArrayList<>();

        @Override
        public List<Node> children()
        {
            return children;
        }

        @Override
        public void add(Node child)
        {
            children.add(child);
        }

        abstract protected OperationType operationType();
        abstract protected Plan.Builder planBuilder(QueryController controller);

        // expression list is the children that are leaf nodes... we could figure that out here...
        @Override
        public void analyze(QueryController controller)
        {
            // This operation flattens the tree where possible and stores the result in expressionMap
            List<RowFilter.Expression> expressionList = new ArrayList<>();
            for (Node child : children)
            {
                if (child instanceof ExpressionNode)
                    expressionList.add(child.expression());
                else
                    child.analyze(controller);
            }
            expressionMap = analyzeGroup(controller, operationType(), expressionList);
        }

        @Override
        FilterTree filterTree()
        {
            assert expressionMap != null;
            var tree = new FilterTree(operationType(), expressionMap);
            for (Node child : children())
                if (child.canFilter())
                    tree.addChild(child.filterTree());
            return tree;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            var builder = planBuilder(controller);
            if (!expressionMap.isEmpty())
                controller.buildPlanForExpressions(builder, expressionMap.values());
            for (Node child : children)
                if (child.canFilter())
                    builder.add(child.plan(controller));
            return builder.build();
        }
    }

    public static class AndNode extends OperatorNode
    {
        @Override
        protected OperationType operationType()
        {
            return OperationType.AND;
        }

        @Override
        protected Plan.Builder planBuilder(QueryController controller)
        {
            return controller.planFactory.intersectionBuilder();
        }

        @Override
        public String toString()
        {
            return "AndNode";
        }
    }

    public static class OrNode extends OperatorNode
    {
        @Override
        protected OperationType operationType()
        {
            return OperationType.OR;
        }

        @Override
        protected Plan.Builder planBuilder(QueryController controller)
        {
            return controller.planFactory.unionBuilder();
        }

        @Override
        public String toString()
        {
            return "OrNode";
        }
    }

    public static class ExpressionNode extends Node
    {
        RowFilter.Expression expression;

        @Override
        public void analyze(QueryController controller)
        {
            expressionMap = analyzeGroup(controller, OperationType.AND, Collections.singletonList(expression));
        }

        @Override
        FilterTree filterTree()
        {
            assert expressionMap != null;
            return new FilterTree(OperationType.AND, expressionMap);
        }

        public ExpressionNode(RowFilter.Expression expression)
        {
            this.expression = expression;
        }

        @Override
        public RowFilter.Expression expression()
        {
            return expression;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            assert canFilter() : "Cannot process query with no expressions";
            Plan.Builder builder = controller.planFactory.intersectionBuilder();
            controller.buildPlanForExpressions(builder, expressionMap.values());
            return builder.build();
        }

        @Override
        public String toString()
        {
            return "ExpressionNode{expression=" + expression + '}';
        }
    }

    /**
     * An expression that no index serves and that is evaluated as the queries without index do, as a restriction on
     * a field of a UDT or tuple column without an index serving it (see {@link RowFilter.FieldExpression}): it
     * doesn't restrict the keys to read, and it filters the rows (see {@link FilterTree.RowFilterExpressionFilter}).
     */
    public static class RowFilterNode extends Node
    {
        private final RowFilter.Expression expression;
        private final QueryController controller;

        RowFilterNode(QueryController controller, RowFilter.Expression expression)
        {
            this.expression = expression;
            this.controller = controller;
        }

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        RowFilter.Expression expression()
        {
            return expression;
        }

        @Override
        void analyze(QueryController controller)
        {
            // nothing to analyze: the expression is evaluated by the row filter
        }

        @Override
        FilterTree filterTree()
        {
            return new FilterTree.RowFilterExpressionFilter(expression, controller.metadata(), controller.command().nowInSec());
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            return controller.planFactory.everything;
        }

        @Override
        public String toString()
        {
            return "RowFilterNode{expression=" + expression + '}';
        }
    }

    /**
     * A {@code CONTAINS (...)} group (see {@link RowFilter.ElementMatchExpression}): its keys are those of its
     * candidates, the AND / OR of the expressions on the absolute paths of its positive conditions, a superset of
     * the rows satisfying it (the whole table if there are no candidates, e.g. for {@code NOT CONTAINS (...)}, which
     * is never subtracted); its filter evaluates the group on each element (see {@link FilterTree.ElementFilter}).
     */
    public static class ElementNode extends Node
    {
        private final RowFilter.ElementMatchExpression expression;
        // the plan of the candidates, null if they don't restrict the rows
        @Nullable
        private final Node candidates;
        private final QueryController controller;
        // whether the keys of the candidates are those the query reads: no OR above the group
        private final boolean candidatesAreKeySource;

        ElementNode(QueryController controller, RowFilter.ElementMatchExpression expression, boolean candidatesAreKeySource)
        {
            this.expression = expression;
            this.controller = controller;
            this.candidatesAreKeySource = candidatesAreKeySource;
            RowFilter.FilterElement candidateElement = expression.candidates();
            this.candidates = candidateElement == null ? null : buildTree(controller, candidateElement);
        }

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        List<Node> children()
        {
            return candidates == null ? Collections.emptyList() : Collections.singletonList(candidates);
        }

        @Override
        RowFilter.Expression expression()
        {
            return expression;
        }

        @Override
        void analyze(QueryController controller)
        {
            if (candidates != null)
                candidates.analyze(controller);
        }

        @Override
        FilterTree filterTree()
        {
            // the candidates' filter tree is kept for the indexes it references (the guardrail on the SSTable
            // indexes per query), not evaluated: the element filter implies it
            return new FilterTree.ElementFilter(expression,
                                                controller.metadata(),
                                                controller.queryContext(),
                                                candidates != null && candidatesAreKeySource,
                                                candidates == null ? null : candidates.filterTree());
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            return candidates == null ? controller.planFactory.everything : candidates.plan(controller);
        }

        @Override
        public String toString()
        {
            return "ElementNode{expression=" + expression + '}';
        }
    }

    public static class EmptyNode extends Node
    {
        // A FilterTree that filters out all rows
        private static final FilterTree EMPTY_TREE = new FilterTree(OperationType.OR, ArrayListMultimap.create());

        @Override
        boolean canFilter()
        {
            return true;
        }

        @Override
        void analyze(QueryController controller)
        {
        }

        @Override
        FilterTree filterTree()
        {
            return EMPTY_TREE;
        }

        @Override
        Plan.KeysIteration plan(QueryController controller)
        {
            return controller.planFactory.nothing;
        }

        @Override
        public String toString()
        {
            return "EmptyNode";
        }
    }

}
