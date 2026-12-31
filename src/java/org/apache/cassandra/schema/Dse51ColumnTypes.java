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

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.FrozenType;
import org.apache.cassandra.db.marshal.PartitionerDefinedOrder;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.ROLLBACK_UNREADABLE;

/**
 * The column types of the big {@code me} sstables written in the DSE 5.1 mode. DSE 5.1 parses the type names of
 * their serialization header as Cassandra 3.11 does: only the types of Cassandra 3.11 and DSE's geometric and date
 * range types are written, a frozen tuple without its {@code FrozenType}. Another type is refused at start, by a
 * schema statement and, as a last line, when the header is written.
 */
public final class Dse51ColumnTypes
{
    private static final String MARSHAL_PACKAGE = AbstractType.class.getPackageName();

    /** The types of {@code org.apache.cassandra.db.marshal} a DSE 5.1 node parses, by simple class name. */
    private static final Set<String> PARSED_BY_DSE51 = Set.of("AsciiType", "BooleanType", "BytesType", "ByteType",
                                                              "CompositeType", "CounterColumnType", "DateType",
                                                              "DecimalType", "DoubleType", "DurationType",
                                                              "DynamicCompositeType", "EmptyType", "FloatType",
                                                              "InetAddressType", "Int32Type", "IntegerType",
                                                              "LexicalUUIDType", "ListType", "LongType", "MapType",
                                                              "PartitionerDefinedOrder", "ReversedType", "SetType",
                                                              "ShortType", "SimpleDateType", "TimestampType",
                                                              "TimeType", "TimeUUIDType", "TupleType", "UserType",
                                                              "UTF8Type", "UUIDType",
                                                              // DSE's own, read by DSE 5.1 too
                                                              "DateRangeType", "PointType", "LineStringType",
                                                              "PolygonType");

    private static final String FROZEN_TUPLE = FrozenType.class.getName() + '(' + TupleType.class.getName() + '(';

    private static final String PARTITIONER_DEFINED_ORDER = PartitionerDefinedOrder.class.getName() + '(';

    private Dse51ColumnTypes()
    {
    }

    /**
     * The part of {@code type} not written for DSE 5.1, or null: a type outside those DSE 5.1 parses (a vector, a
     * custom type) or a non-frozen tuple.
     */
    @Nullable
    public static String unreadable(AbstractType<?> type)
    {
        Class<?> klass = type.getClass();
        // a class of that package itself, not of a package under it
        boolean parsed = klass.getPackageName().equals(MARSHAL_PACKAGE) &&
                         PARSED_BY_DSE51.contains(klass.getSimpleName());
        if (!parsed)
            return type.toString();
        if (type instanceof TupleType && !(type instanceof UserType) && type.isMultiCell())
            return "non-frozen " + type.asCQL3Type();
        for (AbstractType<?> subType : type.subTypes())
        {
            String unreadable = unreadable(subType);
            if (unreadable != null)
                return unreadable;
        }
        return null;
    }

    /**
     * The name of {@code type} in the serialization header of big {@code me}, as DSE 5.1 writes it.
     *
     * @throws IllegalStateException when DSE 5.1 cannot parse the type
     */
    public static String sstableTypeName(AbstractType<?> type)
    {
        String unreadable = unreadable(type);
        if (unreadable != null)
            throw new IllegalStateException("A big me sstable for DSE 5.1 cannot hold a column of type " + type +
                                            ": DSE 5.1 does not read " + unreadable);
        return withoutPartitionKeyTypes(withoutFrozenTuples(type.toString()));
    }

    /**
     * {@code type} parsed from a serialization header name of big {@code me} as DSE 5.1 parses it: a tuple named
     * without its {@code FrozenType}, which this software parses as a multi-cell tuple, is frozen wherever it is in
     * the type. The parameters of a collection are frozen by its parser already.
     */
    public static AbstractType<?> withFrozenTuples(AbstractType<?> type)
    {
        if (type.isTuple())
            return type.freeze();
        ImmutableList<AbstractType<?>> subTypes = type.subTypes();
        ImmutableList.Builder<AbstractType<?>> frozen = ImmutableList.builderWithExpectedSize(subTypes.size());
        boolean changed = false;
        for (AbstractType<?> subType : subTypes)
        {
            AbstractType<?> withFrozenTuples = withFrozenTuples(subType);
            changed |= withFrozenTuples != subType;
            frozen.add(withFrozenTuples);
        }
        return changed ? type.with(frozen.build(), type.isMultiCell()) : type;
    }

    /**
     * {@code name} with every {@code PartitionerDefinedOrder} (the clustering of a secondary index table) named by its
     * partitioner alone: the partition key type this software appends after a {@code :} is refused by Cassandra 3.11.
     */
    @VisibleForTesting
    static String withoutPartitionKeyTypes(String name)
    {
        StringBuilder result = new StringBuilder(name.length());
        int from = 0;
        int at;
        while ((at = name.indexOf(PARTITIONER_DEFINED_ORDER, from)) >= 0)
        {
            int open = at + PARTITIONER_DEFINED_ORDER.length();
            int depth = 1;
            int close = open;
            int colon = -1;
            while (close < name.length() && depth > 0)
            {
                char c = name.charAt(close);
                if (c == '(')
                    depth++;
                else if (c == ')')
                    depth--;
                else if (c == ':' && depth == 1 && colon < 0)
                    colon = close;
                if (depth > 0)
                    close++;
            }
            if (depth > 0)
                return name;
            result.append(name, from, open).append(name, open, colon < 0 ? close : colon).append(')');
            from = close + 1;
        }
        return result.append(name, Math.min(from, name.length()), name.length()).toString();
    }

    /** {@code name} without the {@code FrozenType(...)} that wraps a tuple, wherever it is. */
    private static String withoutFrozenTuples(String name)
    {
        StringBuilder result = new StringBuilder(name.length());
        // the closing parentheses to drop, by depth
        List<Integer> dropped = new ArrayList<>();
        int depth = 0;
        for (int i = 0; i < name.length(); i++)
        {
            if (name.startsWith(FROZEN_TUPLE, i))
            {
                dropped.add(depth);
                depth++;
                i += FrozenType.class.getName().length();
                continue;
            }
            char c = name.charAt(i);
            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                depth--;
                if (!dropped.isEmpty() && dropped.get(dropped.size() - 1) == depth)
                {
                    dropped.remove(dropped.size() - 1);
                    continue;
                }
            }
            result.append(c);
        }
        return result.toString();
    }

    /** @throws StartupException naming every column found, in the DSE 5.1 mode only */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DseCompat.isDse51())
            return;
        List<String> unreadable = unreadableColumns(Schema.instance.distributedKeyspacesWithLocalStrategy());
        if (!unreadable.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       DseCompatRefusals.refuse("starting with column types DSE 5.1 does not read",
                                                                ROLLBACK_UNREADABLE, unreadable));
    }

    /**
     * In the DSE 5.1 mode, refuses a schema change after which a column has a type DSE 5.1 does not read, even under
     * {@code allow_ddl}.
     * @throws InvalidRequestException naming those columns
     */
    public static void checkSchemaChange(Keyspaces after)
    {
        if (!DseCompat.isDse51())
            return;
        List<String> refused = unreadableColumns(after);
        if (!refused.isEmpty())
            throw new InvalidRequestException(DseCompatRefusals.refuse("column types DSE 5.1 does not read",
                                                                       ROLLBACK_UNREADABLE, refused));
    }

    /** Every column of a table of {@code keyspaces} DSE 5.1 could not read, as {@code keyspace.table.column (part)}. */
    @VisibleForTesting
    static List<String> unreadableColumns(Iterable<KeyspaceMetadata> keyspaces)
    {
        List<String> columns = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (TableMetadata table : keyspace.tables)
            {
                for (ColumnMetadata column : table.columns())
                {
                    String unreadable = unreadable(column.type);
                    if (unreadable != null)
                        columns.add(table.keyspace + '.' + table.name + '.' + column.name + " (" + unreadable + ')');
                }
            }
        }
        columns.sort(null);
        return columns;
    }
}
