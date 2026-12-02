/*
 * All changes to the original code are Copyright DataStax, Inc.
 *
 * Please see the included license file for details.
 */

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
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterators;
import org.apache.commons.lang3.builder.HashCodeBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.GeoUtil;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.lucene.util.SloppyMath;
import org.apache.lucene.util.automaton.CompiledAutomaton;

public class Expression
{
    private static final Logger logger = LoggerFactory.getLogger(Expression.class);

    /** The largest boolean value byte, which is true like any non-zero byte. */
    private static final ByteBuffer LARGEST_BOOLEAN = ByteBuffer.wrap(new byte[]{ (byte) 0xFF });

    public enum Op
    {
        EQ, MATCH, PREFIX, NOT_EQ, RANGE,
        CONTAINS_KEY, CONTAINS_VALUE,
        NOT_CONTAINS_VALUE, NOT_CONTAINS_KEY,
        IN, ORDER_BY, BOUNDED_ANN, AUTOMATON;

        public static Op valueOf(Operator operator)
        {
            switch (operator)
            {
                case EQ:
                    return EQ;

                case NEQ:
                    return NOT_EQ;

                case CONTAINS:
                    return CONTAINS_VALUE; // non-frozen map: value contains term;

                case CONTAINS_KEY:
                    return CONTAINS_KEY; // non-frozen map: value contains key term;

                case NOT_CONTAINS:
                    return NOT_CONTAINS_VALUE;

                case NOT_CONTAINS_KEY:
                    return NOT_CONTAINS_KEY;

                case LT:
                case GT:
                case LTE:
                case GTE:
                    return RANGE;

                case LIKE_PREFIX:
                    return PREFIX;

                // Automaton-served pattern matching: the expression carries the raw pattern (see Expression#add)
                // and lazily compiles it into a Lucene CompiledAutomaton (see Expression#getAutomaton)
                // intersected with the terms dictionaries. LIKE_PREFIX stays on its dedicated bounded-range
                // PREFIX path above.
                case LIKE_SUFFIX:
                case LIKE_CONTAINS:
                case LIKE_MATCHES:
                    return AUTOMATON;

                case ANALYZER_MATCHES:
                    return MATCH;

                case IN:
                    return IN;

                case ANN:
                case BM25:
                case ORDER_BY_ASC:
                case ORDER_BY_DESC:
                    return ORDER_BY;

                case BOUNDED_ANN:
                    return BOUNDED_ANN;

                default:
                    return null;
            }
        }

        public boolean isEquality()
        {
            return this == EQ || this == CONTAINS_KEY || this == CONTAINS_VALUE;
        }

        public boolean isEqualityOrRange()
        {
            return isEquality() || this == RANGE;
        }

        public boolean isNonEquality()
        {
            return this == NOT_EQ || this == NOT_CONTAINS_KEY || this == NOT_CONTAINS_VALUE;
        }

        public boolean isContains()
        {
            return this == CONTAINS_KEY
                   || this == CONTAINS_VALUE
                   || this == NOT_CONTAINS_KEY
                   || this == NOT_CONTAINS_VALUE;
        }
    }

    public final AbstractAnalyzer.AnalyzerFactory analyzerFactory;

    public final IndexContext context;
    public final AbstractType<?> validator;

    @VisibleForTesting
    protected Op operation;

    public Bound lower, upper;

    /**
     * For {@link Op#AUTOMATON} expressions, the pattern operator ({@link Operator#LIKE_SUFFIX},
     * {@link Operator#LIKE_CONTAINS} or {@link Operator#LIKE_MATCHES} with wildcards) the pattern in {@link #lower}
     * came from; it defines the pattern syntax. {@code null} for all other operations.
     */
    private Operator patternOperator;

    /**
     * The lazily compiled automaton of an {@link Op#AUTOMATON} expression. Plan expressions are not serialized
     * (only the {@code RowFilter} expression carrying the raw pattern is), so the automaton is compiled here,
     * at most once per query per index, and shared by all the segments/memtable shards the expression is
     * intersected with. The searches of a query run on the thread owning its query context, so no synchronization
     * is needed; the field is volatile only for safe publication, and compilation is idempotent, so a race would
     * only cost a recompile.
     */
    private volatile CompiledAutomaton automaton;

    /**
     * The byte prefix shared by all the terms accepted by {@link #automaton}, computed together with it (see
     * {@link #getAutomatonCommonPrefix()}) so that it isn't recomputed for every segment, memtable shard and estimate.
     */
    private volatile byte[] automatonCommonPrefix;

    private float boundedAnnEuclideanDistanceThreshold = 0;
    private float searchRadiusMeters = 0;
    private float searchRadiusDegreesSquared = 0;
    public int topK;
    // These variables are only meant to be used for final validation of the range search. They are not
    // meant to be used when searching the index. See the 'add' method below for additional explanation.
    private boolean upperInclusive, lowerInclusive;

    final List<ByteBuffer> exclusions = new ArrayList<>();

    /**
     * Whether this is an {@code IS NOT NULL} on a field (see {@code Operator#IS_NOT}): a {@link Op#RANGE} without
     * bounds, matching every term of the index (it has a term exactly when the field is set), satisfied by the
     * values that are set.
     */
    private boolean isNotNull;

    public Expression(IndexContext indexContext)
    {
        this.context = indexContext;
        this.analyzerFactory = indexContext.getAnalyzerFactory();
        this.validator = indexContext.getValidator();
    }

    public boolean isLiteral()
    {
        return context.isLiteral();
    }

    /**
     * @return whether this expression requires the value of its field to be set (see {@link #isNotNull})
     */
    boolean isNotNull()
    {
        return isNotNull;
    }

    /**
     * Whether the index orders its terms in the reverse order of the column values, so that the lower bound of a
     * range of values is the upper bound of the range of terms, and vice versa.
     * <p>
     * That is the case for the non-literal types of the reversed (DESC clustering) columns, whose terms are encoded
     * by {@code ReversedType}. It is not for the literal types: their terms are the raw bytes of the values at any
     * clustering order, so the bounds of a range of values are the bounds of the range of terms.
     */
    private boolean isReversedTerms()
    {
        // the values of a field of a reversed column are not reversed
        return context.getDefinition().isReversedType() && !context.hasFieldPath() && !TypeUtil.isLiteral(validator);
    }

    /**
     * Whether this is a range over the terms of a non-composite literal index, which are the raw value bytes at
     * every index version: the raw bounds delimit exactly the terms of the range.
     */
    public boolean isLiteralTermRange()
    {
        return operation == Op.RANGE && TypeUtil.isLiteral(validator) && !TypeUtil.isComposite(validator);
    }

    private static boolean isTrue(ByteBuffer value)
    {
        return value.hasRemaining() && value.get(value.position()) != 0;
    }

    /**
     * Returns the lower bound of a {@link #isLiteralTermRange() literal term range} as the inclusive start of a scan
     * of the on-disk terms, or {@code null} if the range has no lower bound.
     * <p>
     * The bounds of the composite terms select whether the term equal to the bound is part of the range with the
     * terminator of their byte-comparable encoding (see {@link #getEncodedLowerBoundByteComparable}). The literal
     * terms are raw bytes without a terminator, so an exclusive lower bound is encoded as the term that immediately
     * follows it in the unsigned byte order: the bound with a zero byte appended.
     */
    @Nullable
    public ByteComparable getLiteralRangeScanStart(Version version)
    {
        assert isLiteralTermRange() : "Not a literal term range: " + this;
        if (lower == null)
            return null;

        ByteBuffer bound = lower.value.encoded;
        if (!lower.inclusive)
        {
            ByteBuffer next = ByteBuffer.allocate(bound.remaining() + 1);
            next.put(bound.duplicate()).put((byte) 0).flip();
            bound = next;
        }
        return version.onDiskFormat().encodeForTrie(bound, validator);
    }

    public Expression add(Operator op, ByteBuffer value)
    {
        // A boolean is true for any non-zero byte, which the index stores as it is: an inclusive upper bound true
        // covers all the non-zero bytes, and = true is the range of the non-zero bytes.
        if (TypeUtil.isBoolean(validator) && (op == Operator.EQ || op == Operator.LTE) && isTrue(value))
        {
            if (op == Operator.EQ)
                return add(Operator.GTE, value).add(Operator.LTE, value);
            value = LARGEST_BOOLEAN.duplicate();
        }

        boolean lowerInclusive, upperInclusive;
        // If the type supports rounding then we need to make sure that index
        // range search is always inclusive, otherwise we run the risk of
        // missing values that are within the exclusive range but are rejected
        // because their rounded value is the same as the value being queried.
        lowerInclusive = upperInclusive = TypeUtil.supportsRounding(validator);
        switch (op)
        {
            case LIKE_PREFIX:
            case LIKE_SUFFIX:
            case LIKE_CONTAINS:
            case LIKE_MATCHES:
            case ANALYZER_MATCHES:
            case EQ:
            case CONTAINS:
            case CONTAINS_KEY:
            case NOT_CONTAINS:
            case NOT_CONTAINS_KEY:
                // A wildcard-free LIKE '<term>' (LIKE_MATCHES without any wildcard) matches the single term equal
                // to its unescaped literal, so the index serves it exactly like an equality (term lookup, no
                // ordering scan): the automaton path is for the patterns with wildcards. The CQL operator stays
                // LIKE_MATCHES, which is what index selection and post-filtering are about.
                if (op == Operator.LIKE_MATCHES && !LikePatterns.hasWildcard(value))
                {
                    operation = Op.EQ;
                    value = LikePatterns.unescape(value);
                }
                else
                {
                    operation = Op.valueOf(op);
                }
                lower = new Bound(value, validator, true);
                upper = lower;
                // Automaton-served pattern expressions remember which operator the pattern came from, because
                // it defines the pattern syntax (see #getAutomaton()).
                if (operation == Op.AUTOMATON)
                    patternOperator = op;
                break;

            case NEQ:
                // index expressions are priority sorted
                // and NOT_EQ is the lowest priority, which means that operation type
                // is always going to be set before reaching it in case of RANGE or EQ.
                if (operation == null)
                {
                    operation = Op.NOT_EQ;
                    lower = new Bound(value, validator, true);
                    upper = lower;
                }
                else
                    exclusions.add(value);
                break;

            case LTE:
                if (isReversedTerms())
                {
                    this.lowerInclusive = true;
                    lowerInclusive = true;
                }
                else
                {
                    this.upperInclusive = true;
                    upperInclusive = true;
                }
            case LT:
                operation = Op.RANGE;
                if (isReversedTerms())
                    lower = new Bound(value, validator, lowerInclusive);
                else
                    upper = new Bound(value, validator, upperInclusive);
                break;

            case GTE:
                if (isReversedTerms())
                {
                    this.upperInclusive = true;
                    upperInclusive = true;
                }
                else
                {
                    this.lowerInclusive = true;
                    lowerInclusive = true;
                }
            case GT:
                operation = Op.RANGE;
                if (isReversedTerms())
                    upper = new Bound(value, validator,  upperInclusive);
                else
                    lower = new Bound(value, validator, lowerInclusive);
                break;
            case BOUNDED_ANN:
                operation = Op.BOUNDED_ANN;
                lower = new Bound(value, validator, true);
                assert upper != null;
                searchRadiusMeters = FloatType.instance.compose(upper.value.raw);
                boundedAnnEuclideanDistanceThreshold = GeoUtil.amplifiedEuclideanSimilarityThreshold(lower.value.vector, searchRadiusMeters);
                break;
            case IS_NOT:
                // IS NOT NULL on a field: all the terms. Combined with another expression on the same field (the
                // expressions of a target are sorted by the priority of their operators, IS_NOT strictly last), it
                // keeps that expression's operation and bounds, which select a subset of the terms, but it still
                // requires the value to be set: e.g. an empty int satisfies 'i != 5' and the bounds of the index
                // scans that another index drives, but it isn't set (see #isSatisfiedBy)
                if (operation == null)
                    operation = Op.RANGE;
                isNotNull = true;
                break;
            case ANN:
            case BM25:
            case ORDER_BY_ASC:
            case ORDER_BY_DESC:
                // If we alread have an operation on the column, we don't need to set the ORDER_BY op because
                // it is only used to force validation on a column, and the presence of another operation will do that.
                if (operation == null)
                    operation = Op.ORDER_BY;
                break;
            default:
                throw new UnsupportedOperationException("Unsupported operator: " + op);
        }

        assert operation != null;

        return this;
    }

    // VSTODO seems like we could optimize for CompositeType here since we know we have a key match
    public boolean isSatisfiedBy(ByteBuffer columnValue)
    {
        if (columnValue == null)
            return false;

        // IS NOT NULL: only the values the index indexes (see RowFilter.FieldExpression#isSet), then the other
        // conditions of the expression it was combined with, if any (an unbounded RANGE without exclusions is
        // satisfied by any value)
        if (isNotNull && !columnValue.hasRemaining() && TypeUtil.skipsEmptyValue(validator))
            return false;

        // ORDER_BY is not indepently verifiable, so we always return true
        if (operation == Op.ORDER_BY)
            return true;

        if (!TypeUtil.isValid(columnValue, validator))
        {
            logger.error(context.logMessage("Value is not valid for indexed column {} with {}"), context.getColumnName(), validator);
            return false;
        }

        Value value = new Value(columnValue, validator);

        if (operation == Op.BOUNDED_ANN)
        {
            double haversineDistance = SloppyMath.haversinMeters(lower.value.vector[0], lower.value.vector[1], value.vector[0], value.vector[1]);
            return upperInclusive ? haversineDistance <= searchRadiusMeters : haversineDistance < searchRadiusMeters;
        }

        if (lower != null)
        {
            // suffix check
            if (TypeUtil.isLiteral(validator))
            {
                if (!validateStringValue(value.raw, lower.value.raw))
                    return false;
            }
            else
            {
                // range or (not-)equals - (mainly) for numeric values
                int cmp = TypeUtil.comparePostFilter(lower.value, value, validator);

                // in case of (NOT_)EQ lower == upper
                if (operation == Op.EQ || operation == Op.CONTAINS_KEY || operation == Op.CONTAINS_VALUE)
                    return cmp == 0;

                if (operation == Op.NOT_EQ || operation == Op.NOT_CONTAINS_KEY || operation == Op.NOT_CONTAINS_VALUE)
                {
                    // the NEQ that follow the first one are exclusions (also the other excluded values of a NOT_EQ on
                    // a multi-valued field, see #negations), checked below
                    if (cmp == 0)
                        return false;
                }
                else if (cmp > 0 || (cmp == 0 && !lowerInclusive))
                {
                    return false;
                }
            }
        }

        if (upper != null && lower != upper)
        {
            // string (prefix or suffix) check
            if (TypeUtil.isLiteral(validator))
            {
                // for a range, the check of the lower bound above already tested both bounds
                if (!(operation == Op.RANGE && lower != null) && !validateStringValue(value.raw, upper.value.raw))
                    return false;
            }
            else
            {
                // range - mainly for numeric values
                int cmp = TypeUtil.comparePostFilter(upper.value, value, validator);
                if (cmp < 0 || (cmp == 0 && !upperInclusive))
                    return false;
            }
        }

        // as a last step let's check exclusions for the given field,
        // this covers EQ/RANGE with exclusions.
        // The excluded values are compared with the value itself, never with the terms of an analyzer.
        for (ByteBuffer term : exclusions)
        {
            if (TypeUtil.comparePostFilter(new Value(term, validator), value, validator) == 0)
                return false;
        }

        return true;
    }

    /**
     * Returns the lower bound of the expression as a ByteComparable with an encoding based on the version and the
     * validator.
     * @param version the version of the index
     * @return
     */
    public ByteComparable getEncodedLowerBoundByteComparable(Version version)
    {
        // Note: this value was encoded using the TypeUtil.encode method, but it wasn't
        var bound = getPartiallyEncodedLowerBound(version);
        if (bound == null)
            return null;
        // If the lower bound is inclusive, we use the LT_NEXT_COMPONENT terminator to make sure the bound is not a
        // prefix of some other key. This ensures reverse iteration works correctly too.
        var terminator = lower.inclusive ? ByteSource.LT_NEXT_COMPONENT : ByteSource.GT_NEXT_COMPONENT;
        return getBoundByteComparable(bound, version, terminator);
    }

    /**
     * Returns the upper bound of the expression as a ByteComparable with an encoding based on the version and the
     * validator.
     * @param version the version of the index
     * @return
     */
    public ByteComparable getEncodedUpperBoundByteComparable(Version version)
    {
        var bound = getPartiallyEncodedUpperBound(version);
        if (bound == null)
            return null;
        // If the upper bound is inclusive, we use the LT_NEXT_COMPONENT terminator to make sure the bound is not a
        // prefix of some other key. This ensures reverse iteration works correctly too.
        var terminator = upper.inclusive ? ByteSource.GT_NEXT_COMPONENT : ByteSource.LT_NEXT_COMPONENT;
        return getBoundByteComparable(bound, version, terminator);
    }

    /**
     * For a {@link Op#PREFIX} expression, returns the smallest {@link ByteComparable} that sorts after every term
     * starting with the prefix, encoded for the trie of the given version, or {@code null} if no such bound exists
     * (i.e. the prefix is empty or consists solely of {@code 0xFF} bytes). Together with the prefix itself as an
     * inclusive lower bound, {@code [prefix, nextOf(prefix))} delimits exactly the terms starting with the prefix.
     * <p>
     * This is only valid for non-composite literal types, for which
     * {@link org.apache.cassandra.index.sai.disk.format.OnDiskFormat#encodeForTrie} preserves the raw byte order
     * of the terms.
     *
     * @param version the version of the index
     * @return the exclusive upper bound of the prefix range, or {@code null} if it is unbounded
     */
    public ByteComparable getPrefixUpperBoundByteComparable(Version version)
    {
        assert operation == Op.PREFIX : "Prefix upper bound requested for operation " + operation;
        byte[] upperBytes = AutomatonQueries.prefixUpperBound(ByteBufferUtil.getArray(lower.value.encoded));
        return upperBytes == null ? null : version.onDiskFormat().encodeForTrie(ByteBuffer.wrap(upperBytes), validator);
    }

    /**
     * For {@link Op#AUTOMATON} expressions, returns the pattern operator the expression was built from.
     */
    public Operator getPatternOperator()
    {
        assert operation == Op.AUTOMATON : "Pattern operator requested for operation " + operation;
        return patternOperator;
    }

    /**
     * For {@link Op#AUTOMATON} expressions, returns the compiled byte-level automaton of the pattern carried by
     * this expression, compiling it on first use.
     *
     * @throws org.apache.cassandra.exceptions.InvalidPatternException if the pattern is invalid or too complex
     */
    public CompiledAutomaton getAutomaton()
    {
        assert operation == Op.AUTOMATON : "Automaton requested for operation " + operation;
        CompiledAutomaton compiled = automaton;
        if (compiled == null)
            automaton = compiled = LikePatterns.forPatternOperator(patternOperator, lower.value.raw, context.getColumnName());
        return compiled;
    }

    /**
     * For {@link Op#AUTOMATON} expressions, returns the byte prefix shared by all the terms accepted by
     * {@link #getAutomaton()} (see {@link AutomatonQueries#commonPrefixBytes}), computed on first use. The returned
     * array is shared and must not be modified.
     */
    public byte[] getAutomatonCommonPrefix()
    {
        byte[] prefix = automatonCommonPrefix;
        if (prefix == null)
            automatonCommonPrefix = prefix = AutomatonQueries.commonPrefixBytes(getAutomaton());
        return prefix;
    }

    // This call encodes the byte buffer into a ByteComparable object based on the version of the index, the validator,
    // and whether the expression is in memory or on disk.
    private ByteComparable getBoundByteComparable(ByteBuffer unencodedBound, Version version, int terminator)
    {
        if (TypeUtil.isComposite(validator) && version.onOrAfter(Version.DB))
            // Note that for ranges that have one unrestricted bound, we technically do not need the terminator
            // because we use the 0 or the 1 at the end of the first component as the bound. However, it works
            // with the terminator, so we use it for simplicity.
            return TypeUtil.asComparableBytes(unencodedBound, terminator, (CompositeType) validator);
        else
            return version.onDiskFormat().encodeForTrie(unencodedBound, validator);
    }

    /**
     * This is partially encoded because it uses the {@link TypeUtil#encode(ByteBuffer, AbstractType)} method on the
     * {@link ByteBuffer}, but it does not apply the validator's encoding. We do this because we apply
     * {@link TypeUtil#encode(ByteBuffer, AbstractType)} before we find the min/max on an index and this method is
     * exposed publicly for determining if a bound is within an index's min/max.
     * @param version
     * @return
     */
    public ByteBuffer getPartiallyEncodedLowerBound(Version version)
    {
        return getBound(lower, true, version);
    }

    /**
     * This is partially encoded because it uses the {@link TypeUtil#encode(ByteBuffer, AbstractType)} method on the
     * {@link ByteBuffer}, but it does not apply the validator's encoding. We do this because we apply
     * {@link TypeUtil#encode(ByteBuffer, AbstractType)} before we find the min/max on an index and this method is
     * exposed publicly for determining if a bound is within an index's min/max.
     * @param version
     * @return
     */
    public ByteBuffer getPartiallyEncodedUpperBound(Version version)
    {
        return getBound(upper, false, version);
    }

    private ByteBuffer getBound(Bound bound, boolean isLowerBound, Version version)
    {
        if (bound == null)
            return null;
        // Composite types are currently only used in maps.
        // Before DB, we need to extract the first component of the composite type to use as the trie search prefix.
        // After DB, we can use the encoded value directly because the trie is encoded in order so the range
        // correctly gets all relevant values.
        if (!version.onOrAfter(Version.DB) && validator instanceof CompositeType)
            return CompositeType.extractFirstComponentAsTrieSearchPrefix(bound.value.encoded, isLowerBound);
        return bound.value.encoded;
    }

    public boolean isSatisfiedBy(Iterator<ByteBuffer> values)
    {
        if (values == null)
            values = Collections.emptyIterator();

        boolean success = operation.isNonEquality();
        while (values.hasNext())
        {
            ByteBuffer v = values.next();
            if (isSatisfiedBy(v) ^ success)
                return !success;
        }
        return success;
    }

    private boolean validateStringValue(ByteBuffer columnValue, ByteBuffer requestedValue)
    {
        AbstractAnalyzer analyzer = analyzerFactory.create();
        analyzer.reset(columnValue);
        try
        {
            while (analyzer.hasNext())
            {
                final ByteBuffer term = analyzer.next();

                boolean isMatch = false;
                switch (operation)
                {
                    case EQ:
                    case MATCH:
                        // Operation.isSatisfiedBy handles conclusion on !=,
                        // here we just need to make sure that term matched it
                    case CONTAINS_KEY:
                    case CONTAINS_VALUE:
                        isMatch = validator.compare(term, requestedValue) == 0;
                        break;
                    case NOT_EQ:
                    case NOT_CONTAINS_KEY:
                    case NOT_CONTAINS_VALUE:
                        isMatch = validator.compare(term, requestedValue) != 0;
                        break;
                    case RANGE:
                        isMatch = isLowerSatisfiedBy(term) && isUpperSatisfiedBy(term);
                        break;

                    case PREFIX:
                        isMatch = ByteBufferUtil.startsWith(term, requestedValue);
                        break;

                    case AUTOMATON:
                        // pattern matching over the term, with the exact same automaton
                        // used by the index searchers
                        isMatch = LikePatterns.accepts(getAutomaton(), term);
                        break;
                }

                if (isMatch)
                    return true;
            }
            return false;
        }
        finally
        {
            analyzer.end();
        }
    }

    public Op getOp()
    {
        return operation;
    }

    private boolean hasLower()
    {
        return lower != null;
    }

    private boolean hasUpper()
    {
        return upper != null;
    }

    private boolean isLowerSatisfiedBy(ByteBuffer value)
    {
        if (!hasLower())
            return true;

        int cmp = compareLiteral(value, lower.value.raw);
        return cmp > 0 || cmp == 0 && lower.inclusive;
    }

    private boolean isUpperSatisfiedBy(ByteBuffer value)
    {
        if (!hasUpper())
            return true;

        int cmp = compareLiteral(value, upper.value.raw);
        return cmp < 0 || cmp == 0 && upper.inclusive;
    }

    /**
     * Compares two literal terms in the order of the index. The validator of a reversed (DESC clustering) column is
     * a {@code ReversedType}, which compares in the reverse order, while the terms of the index are in the order of
     * the base type at any clustering order.
     */
    private int compareLiteral(ByteBuffer left, ByteBuffer right)
    {
        return validator.unwrap().compare(left, right);
    }

    public float getEuclideanSearchThreshold()
    {
        return boundedAnnEuclideanDistanceThreshold;
    }

    @Override
    public String toString()
    {
        return toString(false);
    }

    public String toString(boolean redact)
    {
        return String.format("Expression{name: %s, op: %s%s, lower: (%s, %s), upper: (%s, %s), exclusions: %s}",
                             context.hasFieldPath() ? context.getTargetName() : context.getColumnName(),
                             patternOperator == null ? operation : operation + " " + patternOperator,
                             isNotNull ? " IS NOT NULL" : "",
                             lower == null ? "null" : validator.getString(lower.value.raw, redact ? Redaction.REDACT : Redaction.NONE),
                             lower != null && lower.inclusive,
                             upper == null ? "null" : validator.getString(upper.value.raw, redact ? Redaction.REDACT : Redaction.NONE),
                             upper != null && upper.inclusive,
                             Iterators.toString(Iterators.transform(exclusions.iterator(), x -> validator.getString(x, redact ? Redaction.REDACT : Redaction.NONE))));
    }

    public String getIndexName()
    {
        return context.getIndexName();
    }

    public int hashCode()
    {
        return new HashCodeBuilder().append(context.getColumnName())
                                    .append(context.getFieldPath())
                                    .append(operation)
                                    .append(patternOperator)
                                    .append(validator)
                                    .append(lower).append(upper)
                                    .append(exclusions).build();
    }

    public boolean equals(Object other)
    {
        if (!(other instanceof Expression))
            return false;

        if (this == other)
            return true;

        Expression o = (Expression) other;

        return Objects.equals(context.getColumnName(), o.context.getColumnName())
                && Objects.equals(context.getFieldPath(), o.context.getFieldPath())
                && validator.equals(o.validator)
                && operation == o.operation
                && patternOperator == o.patternOperator
                && Objects.equals(lower, o.lower)
                && Objects.equals(upper, o.upper)
                && exclusions.equals(o.exclusions)
                && isNotNull == o.isNotNull;
    }

    /**
     * Returns the expressions matching the keys that a non-equality excludes, whose union is the complement of this
     * expression: the {@link #negated() negated} expression, followed, for a {@link Op#NOT_EQ} with exclusions (a
     * {@code NOT IN} on a multi-valued field, see {@code Operation#analyzeGroup}), by an equality on each excluded
     * value.
     */
    public List<Expression> negations()
    {
        if (exclusions.isEmpty())
            return Collections.singletonList(negated());

        assert operation == Op.NOT_EQ : "Exclusions on a " + operation + " non-equality";
        List<Expression> negations = new ArrayList<>(1 + exclusions.size());
        negations.add(negated());
        for (ByteBuffer exclusion : exclusions)
        {
            Expression equality = new Expression(context);
            equality.operation = Op.EQ;
            equality.lower = new Bound(exclusion, validator, true);
            equality.upper = equality.lower;
            negations.add(equality);
        }
        return negations;
    }

    /**
     * Returns an expression that matches keys not matched by this expression.
     */
    public Expression negated()
    {
        Expression result = new Expression(context);
        result.lower = lower;
        result.upper = upper;

        switch (operation)
        {
            case NOT_EQ:
                result.operation = Op.EQ;
                break;
            case NOT_CONTAINS_KEY:
                result.operation = Op.CONTAINS_KEY;
                break;
            case NOT_CONTAINS_VALUE:
                result.operation = Op.CONTAINS_VALUE;
                break;
            default:
                throw new UnsupportedOperationException(String.format("Negation of operator %s not supported", operation));
        }
        return result;
    }

    /**
     * A representation of a column value in its raw and encoded form.
     */
    public static class Value
    {
        public final ByteBuffer raw;
        public final ByteBuffer encoded;

        /**
         * The native representation of our vector indexes is float[], so we cache that here as well
         * to avoid repeated expensive conversions.  Always null for non-vector types.
         */
        public final float[] vector;

        public Value(ByteBuffer value, AbstractType<?> type)
        {
            this.raw = value;
            this.encoded = TypeUtil.asIndexBytes(value, type);
            this.vector = type.isVector() ? TypeUtil.decomposeVector(type, raw) : null;
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Value))
                return false;

            Value o = (Value) other;
            return raw.equals(o.raw) && encoded.equals(o.encoded);
        }

        @Override
        public int hashCode()
        {
            HashCodeBuilder builder = new HashCodeBuilder();
            builder.append(raw);
            builder.append(encoded);
            return builder.toHashCode();
        }
    }

    public static class Bound
    {
        public final Value value;
        public final boolean inclusive;

        public Bound(ByteBuffer value, AbstractType<?> type, boolean inclusive)
        {
            this.value = new Value(value, type);
            this.inclusive = inclusive;
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Bound))
                return false;

            Bound o = (Bound) other;
            return value.equals(o.value) && inclusive == o.inclusive;
        }

        @Override
        public int hashCode()
        {
            HashCodeBuilder builder = new HashCodeBuilder();
            builder.append(value);
            builder.append(inclusive);
            return builder.toHashCode();
        }
    }
}
