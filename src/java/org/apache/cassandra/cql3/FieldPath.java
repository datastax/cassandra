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
package org.apache.cassandra.cql3;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.ValueAccessor;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The path from a column of a table to a value nested in it: a field of a user-defined type or a component of a
 * tuple, at any depth (for example {@code addr.loc.lat}).
 * <p>
 * The path is relative to the type of the column in the schema, frozen or not, and it reads the values of the column
 * in both forms: the serialized value of a frozen column or of a primary key column, and the cells of a non-frozen
 * (multi-cell) user-defined type.
 * <p>
 * A path is a list of {@link Step steps}, resolved against the type of the column: each is the field of a UDT or the
 * component of a tuple at a position. Tuple components have no names: in CQL they are named {@code field1},
 * {@code field2}, ... (1-based, as DSE Search does).
 * <p>
 * Paths use positions, not names: they are not affected by adding fields to a type ({@code ALTER TYPE ... ADD}),
 * and values written before a field was added are shorter, so the missing trailing fields read as {@code null}.
 * <p>
 * Instances are immutable.
 */
public final class FieldPath
{
    private static final Pattern TUPLE_FIELD_NAME = Pattern.compile("field([1-9][0-9]*)");
    private static final String TUPLE_FIELD_PREFIX = "field";
    /**
     * The maximum number of steps of a deserialized path: far more than the nesting of any type, it guards against
     * corrupted or malicious sizes.
     */
    private static final int MAX_SERIALIZED_STEPS = 64;

    /** The tag of a step in the serialized paths, see {@link #serialize}: a field, the only kind of step. */
    private static final int FIELD_TAG = 0;

    private final ImmutableList<Step> steps;
    // the cell path of the field of a non-frozen UDT read by the first step
    private final CellPath firstFieldCellPath;

    private FieldPath(ImmutableList<Step> steps)
    {
        assert !steps.isEmpty() : "A field path must have at least one step";
        this.steps = steps;
        // the cell path of a field is its position, which, unlike its name, doesn't change with ALTER TYPE (the
        // encoding of UserType#cellPathForField)
        this.firstFieldCellPath = CellPath.create(ByteBufferUtil.bytes((short) steps.get(0).position));
    }

    /**
     * @param steps the steps of the path, in order from the column
     * @return the path made of the given steps
     */
    public static FieldPath of(List<Step> steps)
    {
        return new FieldPath(ImmutableList.copyOf(steps));
    }

    /**
     * Resolves the given field names against the type of a column.
     *
     * @param columnType the type of the column the path starts from
     * @param names the names of the fields, in order; tuple components are named {@code field1}, {@code field2}, ...
     * @return the resolved path
     * @throws InvalidRequestException if a name does not resolve to a field, or if the field is a map
     */
    public static FieldPath resolve(AbstractType<?> columnType, List<FieldIdentifier> names)
    {
        if (names.isEmpty())
            throw new InvalidRequestException("A field path must name at least one field");

        List<Step> steps = new ArrayList<>(names.size());
        AbstractType<?> type = columnType.unwrap();
        StringBuilder prefix = new StringBuilder();
        for (FieldIdentifier name : names)
        {
            int position;
            if (type.isUDT())
            {
                UserType userType = (UserType) type;
                position = userType.fieldPosition(name);
                if (position < 0)
                    throw new InvalidRequestException(String.format("Undefined field %s in %s of type %s",
                                                                    name,
                                                                    describe(prefix),
                                                                    userType.getNameAsString()));
            }
            else if (type.isTuple())
            {
                TupleType tupleType = (TupleType) type;
                position = tupleFieldPosition(name);
                if (position < 0 || position >= tupleType.size())
                    throw new InvalidRequestException(String.format("Undefined field %s in %s of type %s: " +
                                                                    "tuple components are named field1 to field%d",
                                                                    name,
                                                                    describe(prefix),
                                                                    tupleType.asCQL3Type(),
                                                                    tupleType.size()));
            }
            else
            {
                throw new InvalidRequestException(String.format("Cannot access field %s of %s of type %s, " +
                                                                "which is neither a user-defined type nor a tuple",
                                                                name, describe(prefix), type.asCQL3Type()));
            }

            steps.add(Step.field(position));
            type = ((TupleType) type).type(position);
            if (prefix.length() > 0)
                prefix.append('.');
            prefix.append(ColumnIdentifier.maybeQuote(name.toString()));
        }
        if (type.unwrap() instanceof MapType)
            throw new InvalidRequestException(String.format("Cannot access %s of type %s: map fields are not supported",
                                                            describe(prefix), type.asCQL3Type()));
        return new FieldPath(ImmutableList.copyOf(steps));
    }

    private static String describe(CharSequence prefix)
    {
        if (prefix.length() == 0)
            return "the column";
        return String.format("field %s", prefix);
    }

    /**
     * @param name a field name
     * @return the 0-based position of the tuple component with that name ({@code field1} is 0), or -1 if the name
     * does not have the form of a tuple component name
     */
    private static int tupleFieldPosition(FieldIdentifier name)
    {
        Matcher matcher = TUPLE_FIELD_NAME.matcher(name.toString());
        if (!matcher.matches())
            return -1;
        try
        {
            return Integer.parseInt(matcher.group(1)) - 1;
        }
        catch (NumberFormatException e)
        {
            return -1;
        }
    }

    /**
     * @param position the 0-based position of a tuple component
     * @return the CQL name of that component: {@code field1} for position 0
     */
    public static String tupleFieldName(int position)
    {
        return TUPLE_FIELD_PREFIX + (position + 1);
    }

    public List<Step> steps()
    {
        return steps;
    }

    /**
     * @param columnType the type of the column the path starts from
     * @return the type of the field reached by the path
     */
    public AbstractType<?> leafType(AbstractType<?> columnType)
    {
        AbstractType<?> type = columnType.unwrap();
        for (Step step : steps)
            type = step.apply(type);
        return type;
    }

    /**
     * @param columnType the type of the column the path starts from
     * @return the names of the fields of the path, as resolved by {@link #resolve(AbstractType, List)}
     */
    public List<FieldIdentifier> names(AbstractType<?> columnType)
    {
        List<FieldIdentifier> names = new ArrayList<>(steps.size());
        AbstractType<?> type = columnType.unwrap();
        for (Step step : steps)
        {
            names.add(type.isUDT()
                      ? ((UserType) type).fieldName(step.position)
                      : FieldIdentifier.forInternalString(tupleFieldName(step.position)));
            type = step.apply(type);
        }
        return names;
    }

    /**
     * @param columnType the type of the column the path starts from
     * @return the path in CQL form, without the column name: the field names separated by dots, quoted when needed,
     * for example {@code loc.lat}
     */
    public String toCQLString(AbstractType<?> columnType)
    {
        return toCQLString(names(columnType));
    }

    /**
     * @param names field names
     * @return the names separated by dots, quoted when needed
     */
    public static String toCQLString(List<FieldIdentifier> names)
    {
        StringBuilder builder = new StringBuilder();
        for (FieldIdentifier name : names)
        {
            if (builder.length() > 0)
                builder.append('.');
            builder.append(ColumnIdentifier.maybeQuote(name.toString()));
        }
        return builder.toString();
    }

    /**
     * Calls the consumer with each user-defined type crossed by the path and the position of the field of it that
     * the path reads.
     *
     * @param columnType the type of the column the path starts from
     * @param consumer the consumer of the user types and field positions
     */
    public void forEachUserTypeField(AbstractType<?> columnType, BiConsumer<UserType, Integer> consumer)
    {
        AbstractType<?> type = columnType.unwrap();
        for (Step step : steps)
        {
            if (type.isUDT())
                consumer.accept((UserType) type, step.position);
            type = step.apply(type);
        }
    }

    /**
     * Extracts the values reached by this path from a serialized (single-cell) value of the column: the value of a
     * frozen type, of a partition key or clustering column, or the value of a cell.
     *
     * @param columnType the type of the column the path starts from
     * @param value the serialized value of the column, possibly {@code null}
     * @param unpackLeaf whether a collection leaf is read as its elements (map values) rather than as one value
     * @param consumer the consumer of the values; {@code null} values (unset fields) are not given to it
     */
    public void collectValues(AbstractType<?> columnType, @Nullable ByteBuffer value, boolean unpackLeaf, Consumer<ByteBuffer> consumer)
    {
        collect(leafType(columnType), singleValue(value), unpackLeaf, consumer);
    }

    /**
     * Extracts the values reached by this path from the cells of a non-frozen UDT column, giving the local
     * expiration time of the cell read by the path to the given consumer, if not {@code null} and the cell is a live
     * expiring one (with a TTL).
     *
     * @param columnType the type of the column the path starts from, a non-frozen UDT
     * @param data the cells of the column, possibly {@code null}
     * @param nowInSec the current time, the cells that are not live at that time are ignored
     * @param unpackLeaf whether a collection leaf is read as its elements (map values) rather than as one value
     * @param expiringCells the consumer of the expiration time, possibly {@code null}
     * @param consumer the consumer of the values; {@code null} values (unset fields) are not given to it
     */
    public void collectValues(AbstractType<?> columnType,
                              @Nullable ComplexColumnData data,
                              long nowInSec,
                              boolean unpackLeaf,
                              @Nullable LongConsumer expiringCells,
                              Consumer<ByteBuffer> consumer)
    {
        if (data == null)
            return;

        Cell<?> cell = data.getCell(firstFieldCellPath);
        if (cell == null || !cell.isLive(nowInSec))
            return;
        if (expiringCells != null && cell.isExpiring())
            expiringCells.accept(cell.localDeletionTime());
        ByteBuffer value = cell.buffer();
        collect(leafType(columnType), steps.size() == 1 ? value : fieldValue(value, 1), unpackLeaf, consumer);
    }

    private static void collect(AbstractType<?> leafType, @Nullable ByteBuffer value, boolean unpackLeaf, Consumer<ByteBuffer> consumer)
    {
        if (value == null)
            return;

        if (unpackLeaf && leafType.isCollection())
            forEachElement((CollectionType<?>) leafType, value, consumer);
        else
            consumer.accept(value);
    }

    /**
     * Calls the consumer with the elements of a serialized frozen list or set, or with the values of a serialized
     * frozen map; the {@code null} elements are skipped.
     */
    public static void forEachElement(CollectionType<?> type, ByteBuffer value, Consumer<ByteBuffer> consumer)
    {
        ValueAccessor<ByteBuffer> accessor = ByteBufferAccessor.instance;
        int count = CollectionSerializer.readCollectionSize(value, accessor);
        int offset = CollectionSerializer.sizeOfCollectionSize();
        for (int i = 0; i < count; i++)
        {
            if (type.kind == CollectionType.Kind.MAP)
                offset += CollectionSerializer.skipValue(value, accessor, offset);

            ByteBuffer element = CollectionSerializer.readValue(value, accessor, offset);
            offset += CollectionSerializer.sizeOfValue(element, accessor);
            if (element != null)
                consumer.accept(element);
        }
    }

    /**
     * @return the type of the elements of a list or a set, or of the values of a map
     */
    public static AbstractType<?> elementsType(CollectionType<?> type)
    {
        switch (type.kind)
        {
            case LIST:
                return ((ListType<?>) type).getElementsType();
            case SET:
                return ((SetType<?>) type).getElementsType();
            case MAP:
                return ((MapType<?, ?>) type).getValuesType();
            default:
                throw new AssertionError("Unknown collection kind " + type.kind);
        }
    }

    /**
     * Extracts the value reached by this path from a serialized (single-cell) value of the column: the value of a
     * frozen type, of a partition key or clustering column, or the value of a cell. The field is located by offsets
     * in the serialized value, without any allocation other than that of the returned buffer.
     *
     * @param value the serialized value of the column, possibly {@code null}
     * @return the value of the field, or {@code null} if it's unset
     */
    @Nullable
    public ByteBuffer singleValue(@Nullable ByteBuffer value)
    {
        return value == null ? null : fieldValue(value, 0);
    }

    /**
     * Extracts the value reached by this path from the cells of a non-frozen UDT column.
     *
     * @param data the cells of the column, possibly {@code null}
     * @param nowInSec the current time, the cells that are not live at that time are ignored
     * @return the value of the field, or {@code null} if it's unset
     */
    @Nullable
    public ByteBuffer singleValue(@Nullable ComplexColumnData data, long nowInSec)
    {
        if (data == null)
            return null;
        Cell<?> cell = data.getCell(firstFieldCellPath);
        if (cell == null || !cell.isLive(nowInSec))
            return null;
        ByteBuffer value = cell.buffer();
        return steps.size() == 1 ? value : fieldValue(value, 1);
    }

    /**
     * @return the value reached by the steps from the given one, from a serialized tuple or UDT value; a single
     * buffer is created, for the result
     */
    @Nullable
    private ByteBuffer fieldValue(ByteBuffer value, int firstStep)
    {
        int start = value.position();
        int end = value.limit();
        for (int i = firstStep; i < steps.size(); i++)
        {
            long bounds = locateComponent(value, start, end, steps.get(i).position);
            if (bounds < 0)
                return null;
            start = (int) (bounds >>> 32);
            end = (int) bounds;
        }
        ByteBuffer result = value.duplicate();
        result.position(start);
        result.limit(end);
        return result;
    }

    /**
     * Finds one component of the serialized tuple or frozen UDT value between the given absolute positions of the
     * buffer.
     * <p>
     * Unlike {@link TupleType#split}, it accepts values with any number of components: values written before a
     * field was added to a type have fewer components (the missing ones are {@code null}), and the type known to the
     * reader may be older than the value (more components).
     *
     * @return the absolute start (high 32 bits) and end (low 32 bits) of the component, or -1 if it is null or missing
     */
    private static long locateComponent(ByteBuffer value, int start, int end, int position)
    {
        int offset = start;
        for (int i = 0; ; i++)
        {
            if (offset == end)
                return -1;

            if (end - offset < 4)
                throw new MarshalException(String.format("Not enough bytes to read %dth component", i));

            int size = value.getInt(offset);
            offset += 4;
            if (size >= 0 && size > end - offset)
                throw new MarshalException(String.format("Not enough bytes to read %dth component", i));

            if (i == position)
                return size < 0 ? -1 : ((long) offset << 32) | (offset + size);

            if (size > 0)
                offset += size;
        }
    }

    /**
     * @param column the specification of the column the path starts from
     * @return the specification of the field reached by this path: its type is the {@link #leafType leaf type} and
     * its name is the dotted path in CQL form, the column name and the field names quoted when needed
     * ({@code addr.loc.lat}, {@code "Addr"."City"}), so that the bind markers of a restriction on the field get the
     * type and the name of the field
     */
    public ColumnSpecification leafSpecification(ColumnSpecification column)
    {
        String name = column.name.toCQLString() + '.' + toCQLString(column.type);
        ColumnIdentifier identifier = new ColumnIdentifier(name, true);
        return new ColumnSpecification(column.ksName, column.cfName, identifier, leafType(column.type));
    }

    /**
     * Writes this path: the number of steps (unsigned vint), then for each step a tag byte ({@code 0}: a field)
     * followed by the position of the field (unsigned vint).
     */
    public void serialize(DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(steps.size());
        for (Step step : steps)
        {
            out.writeByte(FIELD_TAG);
            out.writeUnsignedVInt32(step.position);
        }
    }

    /**
     * Reads a path written by {@link #serialize(DataOutputPlus)}.
     */
    public static FieldPath deserialize(DataInputPlus in) throws IOException
    {
        int size = in.readUnsignedVInt32();
        if (size <= 0 || size > MAX_SERIALIZED_STEPS)
            throw new IOException("Invalid field path size " + Integer.toUnsignedString(size));
        List<Step> steps = new ArrayList<>(size);
        for (int i = 0; i < size; i++)
        {
            byte tag = in.readByte();
            if (tag != FIELD_TAG)
                throw new IOException("Unknown field path step " + tag);
            int position = in.readUnsignedVInt32();
            if (position < 0)
                throw new IOException("Invalid field position " + Integer.toUnsignedString(position));
            steps.add(Step.field(position));
        }
        return of(steps);
    }

    /**
     * @return the size of this path as written by {@link #serialize(DataOutputPlus)}
     */
    public long serializedSize()
    {
        long size = TypeSizes.sizeofUnsignedVInt(steps.size());
        for (Step step : steps)
        {
            size += 1 + TypeSizes.sizeofUnsignedVInt(step.position);
        }
        return size;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof FieldPath))
            return false;
        return steps.equals(((FieldPath) o).steps);
    }

    @Override
    public int hashCode()
    {
        return steps.hashCode();
    }

    @Override
    public String toString()
    {
        return steps.toString();
    }

    /**
     * A step of a {@link FieldPath}: the field of a UDT or the component of a tuple at a position.
     */
    public static final class Step
    {
        /** The 0-based position of the field. */
        public final int position;

        private Step(int position)
        {
            this.position = position;
        }

        /**
         * @param position the 0-based position of the field of a UDT or the component of a tuple
         * @return the step to that field
         */
        public static Step field(int position)
        {
            if (position < 0)
                throw new IllegalArgumentException("Invalid field position " + position);
            return new Step(position);
        }

        /**
         * @param type the type the step is applied to
         * @return the type the step leads to
         */
        public AbstractType<?> apply(AbstractType<?> type)
        {
            // UserType extends TupleType, but only isUDT() is true for it
            if (!type.isTuple() && !type.isUDT())
                throw new IllegalStateException(String.format("Cannot read field %d of non-tuple type %s",
                                                              position, type.asCQL3Type()));
            TupleType tuple = (TupleType) type;
            if (position >= tuple.size())
                throw new IllegalStateException(String.format("Cannot read field %d of type %s with %d fields",
                                                              position, type.asCQL3Type(), tuple.size()));
            return tuple.type(position);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof Step))
                return false;
            return position == ((Step) o).position;
        }

        @Override
        public int hashCode()
        {
            return Integer.hashCode(position);
        }

        @Override
        public String toString()
        {
            return Integer.toString(position);
        }
    }
}
