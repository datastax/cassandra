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
package org.apache.cassandra.cql3;

import java.util.Collections;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import javax.annotation.Nullable;

import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.cql3.Term.Raw;
import org.apache.cassandra.cql3.restrictions.Restriction;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.statements.Bound;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.service.ClientWarn;

import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Relations encapsulate the relationship between an entity of some kind, and
 * a value (term). For example, {@code <key> > "start" or "colname1" = "somevalue"}.
 *
 */
public final class SingleColumnRelation extends Relation
{
    private final ColumnIdentifier entity;
    public static final String FIELD_OF_ELEMENTS_MESSAGE =
    "Invalid restriction on %s: the fields of the elements of the collection %s are restricted with %s CONTAINS (%s ...)";

    /**
     * The names of the fields of the path to the restricted field of a UDT or tuple column (see {@link FieldPath}),
     * {@code null} for a relation on the whole column: {@code city} for {@code addr.city = 'Rome'}.
     */
    @Nullable
    private final List<FieldIdentifier> fieldNames;
    private final Term.Raw mapKey;
    private final Term.Raw value;
    private final List<Term.Raw> inValues;
    /** The escape character of a LIKE pattern ({@code LIKE <value> ESCAPE <escape>}), {@code null} if none. */
    private final Term.Raw escape;
    /**
     * Whether this is a relation of a {@code CONTAINS (...)} group, on the absolute path (see
     * {@link #withColumnPrefix}): only those may have a path through the elements of a collection.
     */
    private final boolean inElementGroup;

    private SingleColumnRelation(ColumnIdentifier entity, Term.Raw mapKey, Operator type, Term.Raw value, List<Term.Raw> inValues)
    {
        this(entity, null, mapKey, type, value, inValues, null);
    }

    private SingleColumnRelation(ColumnIdentifier entity,
                                 @Nullable List<FieldIdentifier> fieldNames,
                                 Term.Raw mapKey,
                                 Operator type,
                                 Term.Raw value,
                                 List<Term.Raw> inValues,
                                 Term.Raw escape)
    {
        this(entity, fieldNames, mapKey, type, value, inValues, escape, false);
    }

    private SingleColumnRelation(ColumnIdentifier entity,
                                 @Nullable List<FieldIdentifier> fieldNames,
                                 Term.Raw mapKey,
                                 Operator type,
                                 Term.Raw value,
                                 List<Term.Raw> inValues,
                                 Term.Raw escape,
                                 boolean inElementGroup)
    {
        assert fieldNames == null || (!fieldNames.isEmpty() && mapKey == null);
        this.inElementGroup = inElementGroup;
        this.entity = entity;
        this.fieldNames = fieldNames == null ? null : List.copyOf(fieldNames);
        this.mapKey = mapKey;
        this.relationType = type;
        this.value = value;
        this.inValues = inValues;
        this.escape = escape;

        if (type == Operator.IS_NOT)
            assert value == Constants.NULL_LITERAL;
    }

    /**
     * Creates a new relation.
     *
     * @param entity the kind of relation this is; what the term is being compared to.
     * @param mapKey the key into the entity identifying the value the term is being compared to.
     * @param type the type that describes how this entity relates to the value.
     * @param value the value being compared.
     */
    public SingleColumnRelation(ColumnIdentifier entity, Term.Raw mapKey, Operator type, Term.Raw value)
    {
        this(entity, mapKey, type, value, null);
    }

    /**
     * Creates a new relation.
     *
     * @param entity the kind of relation this is; what the term is being compared to.
     * @param type the type that describes how this entity relates to the value.
     * @param value the value being compared.
     */
    public SingleColumnRelation(ColumnIdentifier entity, Operator type, Term.Raw value)
    {
        this(entity, null, type, value);
    }

    /**
     * Creates a new relation on a column or, if the field names aren't {@code null} nor empty, on a field of it.
     *
     * @param entity the restricted column
     * @param fieldNames the names of the fields of the path to the restricted field, {@code null} or empty for a
     * relation on the whole column
     * @param type the operator
     * @param value the value being compared
     */
    public static SingleColumnRelation create(ColumnIdentifier entity, @Nullable List<FieldIdentifier> fieldNames, Operator type, Term.Raw value)
    {
        return new SingleColumnRelation(entity, emptyToNull(fieldNames), null, type, value, null, null);
    }

    @Nullable
    private static List<FieldIdentifier> emptyToNull(@Nullable List<FieldIdentifier> fieldNames)
    {
        return fieldNames == null || fieldNames.isEmpty() ? null : fieldNames;
    }

    public Term.Raw getValue()
    {
        return value;
    }

    public List<? extends Term.Raw> getInValues()
    {
        return inValues;
    }

    public static SingleColumnRelation createInRelation(ColumnIdentifier entity, List<Term.Raw> inValues)
    {
        return createInRelation(entity, null, inValues);
    }

    public static SingleColumnRelation createInRelation(ColumnIdentifier entity, @Nullable List<FieldIdentifier> fieldNames, List<Term.Raw> inValues)
    {
        return new SingleColumnRelation(entity, emptyToNull(fieldNames), null, Operator.IN, null, inValues, null);
    }

    /**
     * Creates a {@code LIKE} relation.
     *
     * @param entity the restricted column
     * @param pattern the LIKE pattern
     * @param escape the escape character of the pattern, {@code null} if there is no {@code ESCAPE} clause
     */
    public static SingleColumnRelation createLikeRelation(ColumnIdentifier entity, Term.Raw pattern, Term.Raw escape)
    {
        return createLikeRelation(entity, null, pattern, escape);
    }

    /**
     * Creates a {@code LIKE} relation on a column or, if the field names aren't {@code null} nor empty, on a field of
     * it.
     */
    public static SingleColumnRelation createLikeRelation(ColumnIdentifier entity, @Nullable List<FieldIdentifier> fieldNames, Term.Raw pattern, Term.Raw escape)
    {
        return new SingleColumnRelation(entity, emptyToNull(fieldNames), null, Operator.LIKE, pattern, null, escape);
    }

    public static SingleColumnRelation createNotInRelation(ColumnIdentifier entity, List<Term.Raw> inValues)
    {
        return createNotInRelation(entity, null, inValues);
    }

    public static SingleColumnRelation createNotInRelation(ColumnIdentifier entity, @Nullable List<FieldIdentifier> fieldNames, List<Term.Raw> inValues)
    {
        return new SingleColumnRelation(entity, emptyToNull(fieldNames), null, Operator.NOT_IN, null, inValues, null);
    }

    public ColumnIdentifier getEntity()
    {
        return entity;
    }

    public Term.Raw getMapKey()
    {
        return mapKey;
    }

    /**
     * @return whether this is a relation on a field of a UDT or tuple column, rather than on a whole column
     */
    public boolean hasFieldPath()
    {
        return fieldNames != null;
    }

    /**
     * @return the names of the fields of the path to the restricted field, {@code null} for a relation on the whole
     * column
     */
    @Nullable
    public List<FieldIdentifier> getFieldNames()
    {
        return fieldNames;
    }

    /**
     * Resolves the path to the restricted field against the type of the column.
     *
     * @return the path to the restricted field, {@code null} for a relation on the whole column
     * @throws InvalidRequestException if the path doesn't designate a field of the column
     */
    @Nullable
    private FieldPath fieldPath(ColumnMetadata columnDef)
    {
        if (fieldNames == null)
            return null;

        FieldPath path;
        try
        {
            path = FieldPath.resolve(columnDef.type, fieldNames);
        }
        catch (InvalidRequestException e)
        {
            throw invalidRequest("Invalid restriction on %s: %s", entityAsString(), e.getMessage());
        }

        // the fields of the elements of a collection are only restricted in a group on the collection
        if (path.hasElements() && !inElementGroup)
        {
            int collectionNames = path.elementsPrefix().names(columnDef.type).size();
            String collection = collectionNames == 0
                                ? entity.toCQLString()
                                : entity.toCQLString() + '.' + FieldPath.toCQLString(fieldNames.subList(0, collectionNames));
            throw invalidRequest(FIELD_OF_ELEMENTS_MESSAGE,
                                 entityAsString(),
                                 collection,
                                 collection,
                                 FieldPath.toCQLString(fieldNames.subList(collectionNames, fieldNames.size())));
        }
        return path;
    }

    @Override
    protected Term toTerm(List<? extends ColumnSpecification> receivers,
                          Raw raw,
                          String keyspace,
                          VariableSpecifications boundNames)
                          throws InvalidRequestException
    {
        assert receivers.size() == 1;

        Term term = raw.prepare(keyspace, receivers.get(0));
        term.collectMarkerSpecification(boundNames);
        return term;
    }

    public SingleColumnRelation withNonStrictOperator()
    {
        switch (relationType)
        {
            case GT: return new SingleColumnRelation(entity, fieldNames, null, Operator.GTE, value, null, null);
            case LT: return new SingleColumnRelation(entity, fieldNames, null, Operator.LTE, value, null, null);
            default: return this;
        }
    }

    /**
     * Turns a relation of a {@code CONTAINS (...)} group (see {@link ElementMatchRelation}), whose names are a path
     * relative to the elements of a collection ({@code city} in {@code addrs CONTAINS (city = 'Rome')}), into
     * the same relation on the absolute path from the column ({@code addrs.city = 'Rome'}).
     *
     * @param column the column of the collection
     * @param collectionPath the names of the path from the column to the collection, empty if it's the column
     * @return the relation on the absolute path
     */
    SingleColumnRelation withColumnPrefix(ColumnIdentifier column, List<FieldIdentifier> collectionPath)
    {
        assert mapKey == null;
        List<FieldIdentifier> names = new ArrayList<>(collectionPath.size() + 1 + (fieldNames == null ? 0 : fieldNames.size()));
        names.addAll(collectionPath);
        // the first name, parsed as a column name, is that of a field of the elements
        names.add(FieldIdentifier.forInternalString(entity.toString()));
        if (fieldNames != null)
            names.addAll(fieldNames);
        return new SingleColumnRelation(column, names, null, relationType, value, inValues, escape, true);
    }

    /**
     * @return the relation satisfied when this relation isn't, on the same operands: the {@code !=} of an {@code =},
     * the {@code NOT IN} of an {@code IN} and the {@code NOT CONTAINS} of a {@code CONTAINS}; {@code null} for the
     * other relations
     */
    @Nullable
    SingleColumnRelation negation()
    {
        Operator negation;
        switch (relationType)
        {
            case EQ: negation = Operator.NEQ; break;
            case IN: negation = Operator.NOT_IN; break;
            case CONTAINS: negation = Operator.NOT_CONTAINS; break;
            default: return null;
        }
        return new SingleColumnRelation(entity, fieldNames, mapKey, negation, value, inValues, escape, inElementGroup);
    }

    public Relation renameIdentifier(ColumnIdentifier from, ColumnIdentifier to)
    {
        return entity.equals(from)
               ? new SingleColumnRelation(to, fieldNames, mapKey, operator(), value, inValues, escape)
               : this;
    }

    /**
     * @return the restricted entity in CQL form: the column, followed by the path for a relation on a field
     */
    private String entityAsString()
    {
        String entityAsString = entity.toCQLString();
        if (fieldNames != null)
            entityAsString = entityAsString + '.' + FieldPath.toCQLString(fieldNames);
        return entityAsString;
    }

    @Override
    public String toCQLString()
    {
        String entityAsString = entityAsString();
        if (mapKey != null)
            entityAsString = String.format("%s[%s]", entityAsString, mapKey);

        if (isIN())
            return String.format("%s IN %s", entityAsString, inValues == null ? value : Tuples.tupleToString(inValues));

        if (relationType == Operator.NOT_IN)
            return String.format("%s NOT IN %s", entityAsString, inValues == null ? value : Tuples.tupleToString(inValues));

        if (escape != null)
            return String.format("%s %s %s ESCAPE %s", entityAsString, relationType, value, escape);

        return String.format("%s %s %s", entityAsString, relationType, value);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(relationType, entity, fieldNames, mapKey, value, inValues, escape);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;

        if (!(o instanceof SingleColumnRelation))
            return false;

        SingleColumnRelation scr = (SingleColumnRelation) o;
        return Objects.equals(entity, scr.entity)
            && Objects.equals(fieldNames, scr.fieldNames)
            && Objects.equals(relationType, scr.relationType)
            && Objects.equals(mapKey, scr.mapKey)
            && Objects.equals(value, scr.value)
            && Objects.equals(inValues, scr.inValues)
            && Objects.equals(escape, scr.escape);
    }

    @Override
    protected Restriction newEQRestriction(TableMetadata table, VariableSpecifications boundNames, IndexHints indexHints)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        if (fieldNames != null)
        {
            // the = on a field always compares the values: the analyzers of the indexes are only for the : operator
            FieldPath path = fieldPath(columnDef);
            Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);
            return new SingleColumnRestriction.EQRestriction(columnDef, path, term);
        }
        if (mapKey == null)
        {
            Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
            // Leave the restriction as EQ if no analyzed index in backwards compatibility mode is present
            IndexRegistry.EqBehaviorIndexes ebi = IndexRegistry.obtain(table).getEqBehavior(columnDef, indexHints);
            // The primary key always has ambiguous EQ behavior and we have to defer to later logic to decide
            // whether the EQ is analayzed or not. This is a legacy behavior that "does the right thing" when
            // there is a fully restricted partition key or not.
            if (ebi.behavior == IndexRegistry.EqBehavior.EQ || columnDef.isPrimaryKeyColumn())
                return new SingleColumnRestriction.EQRestriction(columnDef, term);

            // the index is configured to transform EQ into MATCH for backwards compatibility
            if (ebi.behavior == IndexRegistry.EqBehavior.MATCH)
            {
                ClientWarn.instance.warn(String.format(AnalyzerEqOperatorSupport.EQ_RESTRICTION_ON_ANALYZED_WARNING,
                                                       columnDef.toString(),
                                                       Index.joinNames(ebi.matchIndexes)),
                                         columnDef);
                return new SingleColumnRestriction.AnalyzerMatchesRestriction(columnDef, term);
            }

            // multiple indexes support EQ, this is unsupported
            assert ebi.behavior == IndexRegistry.EqBehavior.AMBIGUOUS;
            throw invalidRequest(AnalyzerEqOperatorSupport.EQ_AMBIGUOUS_ERROR,
                                 columnDef.toString(),
                                 Index.joinNames(ebi.matchIndexes),
                                 Index.joinNames(ebi.eqIndexes),
                                 ebi.matchIndexes.iterator().next().getIndexMetadata().name);
        }
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
        Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, entryKey, entryValue, false);
    }

    @Override
    protected Restriction newNEQRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        if (mapKey == null)
        {
            FieldPath path = fieldPath(columnDef);
            Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);
            MarkerOrTerms skippedValues = new MarkerOrTerms.Terms(Collections.singletonList(term));
            return SingleColumnRestriction.SliceRestriction.fromSkippedValues(columnDef, path, skippedValues);
        }

        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
        Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, entryKey, entryValue, true);
    }

    @Override
    protected Restriction newINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef, path);
        List<Term> terms = toTerms(receivers, inValues, table.keyspace, boundNames);
        if (terms == null)
        {
            Term term = toTerm(receivers, value, table.keyspace, boundNames);
            return new SingleColumnRestriction.INRestriction(columnDef, path, new MarkerOrTerms.Marker((Lists.Marker) term));
        }

        // An IN restrictions with only one element is the same than an EQ restriction
        if (terms.size() == 1)
            return new SingleColumnRestriction.EQRestriction(columnDef, path, terms.get(0));

        return new SingleColumnRestriction.INRestriction(columnDef, path, new MarkerOrTerms.Terms(terms));
    }

    @Override
    protected Restriction newNotINRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef, path);
        List<Term> terms = toTerms(receivers, inValues, table.keyspace, boundNames);
        MarkerOrTerms values;
        if (terms == null)
        {
            Term term = toTerm(receivers, value, table.keyspace, boundNames);
            values = new MarkerOrTerms.Marker((Lists.Marker) term);
        }
        else
        {
            values = new MarkerOrTerms.Terms(terms);
        }
        return SingleColumnRestriction.SliceRestriction.fromSkippedValues(columnDef, path, values);
    }

    @Override
    protected Restriction newSliceRestriction(TableMetadata table,
                                              VariableSpecifications boundNames,
                                              Bound bound,
                                              boolean inclusive)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        // for a restriction on a field, it's the type of the field that matters
        AbstractType<?> type = path == null ? columnDef.type : path.leafType(columnDef.type);

        if (type.referencesDuration())
        {
            checkFalse(type.isCollection(), "Slice restrictions are not supported on collections containing durations");
            checkFalse(type.isTuple(), "Slice restrictions are not supported on tuples containing durations");
            checkFalse(type.isUDT(), "Slice restrictions are not supported on UDTs containing durations");
            throw invalidRequest("Slice restrictions are not supported on duration columns");
        }

        if (mapKey == null)
        {
            Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);
            return SingleColumnRestriction.SliceRestriction.fromBound(columnDef, path, bound, inclusive, term);
        }
        List<? extends ColumnSpecification> receivers = toReceivers(columnDef);
        Term entryKey = toTerm(Collections.singletonList(receivers.get(0)), mapKey, table.keyspace, boundNames);
        Term entryValue = toTerm(Collections.singletonList(receivers.get(1)), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.MapSliceRestriction(columnDef, bound, inclusive, entryKey, entryValue);
    }

    @Override
    protected Restriction newContainsRestriction(TableMetadata table,
                                                 VariableSpecifications boundNames,
                                                 boolean isKey) throws InvalidRequestException
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, path, term, isKey, false);
    }

    @Override
    protected Restriction newNotContainsRestriction(TableMetadata table,
                                                 VariableSpecifications boundNames,
                                                 boolean isKey) throws InvalidRequestException
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.ContainsRestriction(columnDef, path, term, isKey, true);
    }

    @Override
    protected Restriction newIsNotRestriction(TableMetadata table,
                                              VariableSpecifications boundNames) throws InvalidRequestException
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        // currently enforced by the grammar
        assert value == Constants.NULL_LITERAL : "Expected null literal for IS NOT relation: " + this.toString();
        // on a field, it selects the rows where the field is set
        if (fieldNames != null)
            return new SingleColumnRestriction.FieldIsNotNullRestriction(columnDef, fieldPath(columnDef));
        return new SingleColumnRestriction.IsNotNullRestriction(columnDef);
    }

    @Override
    protected Restriction newLikeRestriction(TableMetadata table, VariableSpecifications boundNames, Operator operator)
    {
        if (mapKey != null)
            throw invalidRequest("%s can't be used with collections.", operator());

        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);
        Term escapeTerm = escape == null
                          ? null
                          : toTerm(Collections.singletonList(SingleColumnRestriction.LikeRestriction.escapeReceiver(columnDef)),
                                   escape, table.keyspace, boundNames);

        return new SingleColumnRestriction.LikeRestriction(columnDef, path, operator, term, escapeTerm);
    }

    @Override
    protected Restriction newAnnRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        // the grammar has no field form in ORDER BY
        assert fieldNames == null : "ANN restriction on field " + entityAsString();
        if (!(columnDef.type instanceof VectorType))
            throw invalidRequest("ANN is only supported against DENSE FLOAT32 columns");
        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.AnnRestriction(columnDef, term);
    }

    @Override
    protected Restriction newBm25Restriction(TableMetadata table, VariableSpecifications boundNames)
    {
        ColumnMetadata columnDef = table.getExistingColumn(entity);
        // the grammar has no field form in ORDER BY
        assert fieldNames == null : "BM25 restriction on field " + entityAsString();
        Term term = toTerm(toReceivers(columnDef), value, table.keyspace, boundNames);
        return new SingleColumnRestriction.Bm25Restriction(columnDef, term);
    }

    @Override
    protected Restriction newAnalyzerMatchesRestriction(TableMetadata table, VariableSpecifications boundNames)
    {
        if (mapKey != null)
            throw invalidRequest("%s can't be used with collections.", operator());

        ColumnMetadata columnDef = table.getExistingColumn(entity);
        FieldPath path = fieldPath(columnDef);
        Term term = toTerm(toReceivers(columnDef, path), value, table.keyspace, boundNames);

        return new SingleColumnRestriction.AnalyzerMatchesRestriction(columnDef, path, term);
    }

    /**
     * Returns the receivers for this relation.
     * @param columnDef the column definition
     * @return the receivers for the specified relation.
     * @throws InvalidRequestException if the relation is invalid
     */
    private List<? extends ColumnSpecification> toReceivers(ColumnMetadata columnDef) throws InvalidRequestException
    {
        return toReceivers(columnDef, fieldPath(columnDef));
    }

    /**
     * Returns the receivers for this relation, on the given field of the column if the path isn't {@code null}: the
     * values of a relation on a field are of the type of the field.
     */
    private List<? extends ColumnSpecification> toReceivers(ColumnMetadata columnDef, @Nullable FieldPath path) throws InvalidRequestException
    {
        if (path != null)
            return toFieldReceivers(path.leafSpecification(columnDef));

        ColumnSpecification receiver = columnDef;

        checkFalse(isContainsKey() && !(receiver.type instanceof MapType), "Cannot use CONTAINS KEY on non-map column %s", receiver.name);
        checkFalse(isContains() && !(receiver.type.isCollection()), "Cannot use CONTAINS on non-collection column %s", receiver.name);
        checkFalse(isNotContainsKey() && !(receiver.type instanceof MapType), "Cannot use NOT CONTAINS KEY on non-map column %s", receiver.name);
        checkFalse(isNotContains() && !(receiver.type.isCollection()), "Cannot use NOT CONTAINS on non-collection column %s", receiver.name);

        if (mapKey != null)
        {
            checkFalse(receiver.type instanceof ListType, "Indexes on list entries (%s[index] = value) are not currently supported.", receiver.name);
            checkTrue(receiver.type instanceof MapType, "Column %s cannot be used as a map", receiver.name);
            checkTrue(receiver.type.isMultiCell(), "Map-entry equality predicates on frozen map column %s are not supported", receiver.name);
            checkTrue(isEQ() || isNEQ() || isSlice(), "Only EQ, NEQ, and SLICE relations are supported on map entries");
        }

        // Non-frozen UDTs don't support any operator
        checkFalse(receiver.type.isUDT() && receiver.type.isMultiCell(),
                   "Non-frozen UDT column '%s' (%s) cannot be restricted by any relation",
                   receiver.name,
                   receiver.type.asCQL3Type());

        if (receiver.type.isCollection())
        {
            // We don't support relations against entire collections (unless they're frozen), like "numbers = {1, 2, 3}"
            checkFalse(receiver.type.isMultiCell() && !isLegalRelationForNonFrozenCollection(),
                       "Collection column '%s' (%s) cannot be restricted by a '%s' relation",
                       receiver.name,
                       receiver.type.asCQL3Type(),
                       operator());

            if (isContainsKey() || isContains() || isNotContains() || isNotContainsKey())
            {
                receiver = makeCollectionReceiver(receiver, isContainsKey() || isNotContainsKey());
            }
            else if (receiver.type.isMultiCell() && isMapEntryComparison())
            {
                List<ColumnSpecification> receivers = new ArrayList<>(2);
                receivers.add(makeCollectionReceiver(receiver, true));
                receivers.add(makeCollectionReceiver(receiver, false));
                return receivers;
            }
        }

        return Collections.singletonList(receiver);
    }

    /**
     * Returns the receivers for this relation on a field, given the specification of the field.
     */
    private List<? extends ColumnSpecification> toFieldReceivers(ColumnSpecification receiver)
    {
        // the map-key forms are not supported on fields; the grammar doesn't allow 'addr.m[key]'
        checkFalse(isContainsKey() || isNotContainsKey(), "%s is not supported on fields: %s", operator(), receiver.name);
        checkFalse(isContains() && !receiver.type.isCollection(), "Cannot use CONTAINS on non-collection field %s", receiver.name);
        checkFalse(isNotContains() && !receiver.type.isCollection(), "Cannot use NOT CONTAINS on non-collection field %s", receiver.name);

        // the fields of UDTs and tuples are frozen, so a collection field is a single value, as a frozen collection
        // column: it can be restricted as a whole, or by CONTAINS
        if (isContains() || isNotContains())
            receiver = makeCollectionReceiver(receiver, false);

        return Collections.singletonList(receiver);
    }

    private static ColumnSpecification makeCollectionReceiver(ColumnSpecification receiver, boolean forKey)
    {
        return ((CollectionType<?>) receiver.type).makeCollectionReceiver(receiver, forKey);
    }

    private boolean isLegalRelationForNonFrozenCollection()
    {
        return isContainsKey() || isContains() || isNotContains() || isNotContainsKey() || isMapEntryComparison();
    }

    private boolean isMapEntryComparison()
    {
        return mapKey != null && (isEQ() || isNEQ() || isSlice());
    }

    private boolean canHaveOnlyOneValue()
    {
        return isEQ() || isLIKE() || (isIN() && inValues != null && inValues.size() == 1);
    }
}
