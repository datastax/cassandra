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

import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.DateRangeType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LegacyTimeUUIDType;
import org.apache.cassandra.db.marshal.LineStringType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.PartitionerDefinedOrder;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.TypeParser;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The column types of the big me sstables written for DSE 5.1: the types DSE 5.1.51 reads, their names as Cassandra
 * 3.x writes them, and the refusals, in {@code storage_compatibility_mode: DSE_5_1}, of a schema statement and a start
 * with a type DSE 5.1 does not read.
 */
public class Dse51ColumnTypesTest extends CQLTester
{
    private static final String MARSHAL = "org.apache.cassandra.db.marshal.";
    private static final TupleType TUPLE = new TupleType(List.of(Int32Type.instance, UTF8Type.instance));
    private static final String TUPLE_NAME = MARSHAL + "TupleType(" + MARSHAL + "Int32Type," + MARSHAL + "UTF8Type)";

    private static final String REFUSED = "storage_compatibility_mode DSE_5_1 refuses column types DSE 5.1 does " +
                                          "not read: DSE could not read what it writes after a rollback; found: ";

    private StorageCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void theTypesOfCassandra311AndDseAreRead()
    {
        List<AbstractType<?>> read = List.of(Int32Type.instance, UTF8Type.instance, TUPLE,
                                             ListType.getInstance(TUPLE, true),
                                             SetType.getInstance(UTF8Type.instance, false),
                                             MapType.getInstance(UTF8Type.instance, TUPLE, true),
                                             ReversedType.getInstance(Int32Type.instance), PointType.instance,
                                             LineStringType.instance, PolygonType.instance, DateRangeType.instance,
                                             DurationType.instance, CounterColumnType.instance);
        for (AbstractType<?> type : read)
            assertThat(Dse51ColumnTypes.unreadable(type)).as(type.toString()).isNull();
    }

    @Test
    public void theOtherTypesAreNamed()
    {
        VectorType<Float> vector = VectorType.getInstance(FloatType.instance, 3);
        assertThat(Dse51ColumnTypes.unreadable(vector)).isEqualTo(vector.toString());
        // inside another type, the part DSE 5.1 cannot read
        assertThat(Dse51ColumnTypes.unreadable(ListType.getInstance(vector, false))).isEqualTo(vector.toString());
        assertThat(Dse51ColumnTypes.unreadable(new TupleType(List.of(Int32Type.instance, vector))))
        .isEqualTo(vector.toString());
        assertThat(Dse51ColumnTypes.unreadable(LegacyTimeUUIDType.instance))
        .isEqualTo(LegacyTimeUUIDType.instance.toString());
        // a tuple that is not frozen: Cassandra 3.x has none
        TupleType nonFrozen = new TupleType(List.of(Int32Type.instance, UTF8Type.instance), true);
        assertThat(Dse51ColumnTypes.unreadable(nonFrozen)).isEqualTo("non-frozen " + nonFrozen.asCQL3Type());
        assertThatThrownBy(() -> Dse51ColumnTypes.sstableTypeName(vector))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("A big me sstable for DSE 5.1 cannot hold a column of type " + vector + ": DSE 5.1 does not " +
                    "read " + vector);
    }

    @Test
    public void aFrozenTupleIsNamedWithoutFrozenType()
    {
        assertThat(TUPLE.toString()).isEqualTo(MARSHAL + "FrozenType(" + TUPLE_NAME + ')');
        assertThat(Dse51ColumnTypes.sstableTypeName(TUPLE)).isEqualTo(TUPLE_NAME);
        assertThat(Dse51ColumnTypes.sstableTypeName(ListType.getInstance(TUPLE, true)))
        .isEqualTo(MARSHAL + "ListType(" + TUPLE_NAME + ')');
        assertThat(Dse51ColumnTypes.sstableTypeName(MapType.getInstance(TUPLE, TUPLE, true)))
        .isEqualTo(MARSHAL + "MapType(" + TUPLE_NAME + ',' + TUPLE_NAME + ')');
        // a frozen collection of tuples: FrozenType at the top, kept, as 3.x writes it
        String frozenList = ListType.getInstance(TUPLE, false).toString();
        assertThat(Dse51ColumnTypes.sstableTypeName(ListType.getInstance(TUPLE, false))).isEqualTo(frozenList);
        assertThat(frozenList).isEqualTo(MARSHAL + "FrozenType(" + MARSHAL + "ListType(" + TUPLE_NAME + "))");
        // a type without a tuple keeps its name
        assertThat(Dse51ColumnTypes.sstableTypeName(SetType.getInstance(UTF8Type.instance, false)))
        .isEqualTo(SetType.getInstance(UTF8Type.instance, false).toString());
    }

    /**
     * A type named for DSE 5.1 parses back to the same type once its tuples, which their names without FrozenType
     * parse as multi-cell, are frozen: at the top, in a tuple, in a field of a non-frozen UDT, in a collection, under
     * ReversedType and CompositeType.
     */
    @Test
    public void aTypeNamedForDse51ParsesBackWithItsTuplesFrozen()
    {
        assertThat(TypeParser.parse(TUPLE_NAME).isMultiCell()).isTrue();
        UserType udt = new UserType("ks", UTF8Type.instance.decompose("udt"),
                                    List.of(FieldIdentifier.forUnquoted("a"), FieldIdentifier.forUnquoted("t")),
                                    List.of(UTF8Type.instance, TUPLE), true);
        for (AbstractType<?> type : List.of(TUPLE,
                                            new TupleType(List.of(TUPLE, Int32Type.instance)),
                                            udt,
                                            ListType.getInstance(TUPLE, true),
                                            MapType.getInstance(TUPLE, udt.freeze(), false),
                                            ReversedType.getInstance(TUPLE),
                                            CompositeType.getInstance(Int32Type.instance, TUPLE),
                                            UTF8Type.instance))
        {
            AbstractType<?> parsed = TypeParser.parse(Dse51ColumnTypes.sstableTypeName(type));
            assertThat(Dse51ColumnTypes.withFrozenTuples(parsed)).as(type.toString()).isEqualTo(type);
        }
    }

    /**
     * The clustering of the table of a secondary index, which this software names with the partition key type after
     * a {@code :} without the storage mode (an offline tool), is named by its partitioner alone, as Cassandra 3.11
     * parses it; a type that holds one is named so at any depth.
     */
    @Test
    public void thePartitionerDefinedOrderIsNamedByItsPartitionerAlone()
    {
        PartitionerDefinedOrder order = new PartitionerDefinedOrder(Murmur3Partitioner.instance, TUPLE);
        String plain = MARSHAL + "PartitionerDefinedOrder(" + Murmur3Partitioner.class.getName() + ')';
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(order.toString()).startsWith(MARSHAL + "PartitionerDefinedOrder(" +
                                                    Murmur3Partitioner.class.getName() + ':');
            assertThat(Dse51ColumnTypes.sstableTypeName(order)).isEqualTo(plain);
            assertThat(Dse51ColumnTypes.sstableTypeName(ReversedType.getInstance(order)))
            .isEqualTo(MARSHAL + "ReversedType(" + plain + ')');
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            assertThat(order.toString()).isEqualTo(plain);
            assertThat(Dse51ColumnTypes.sstableTypeName(order)).isEqualTo(plain);
            // a name whose parenthesis is never closed is left as it is
            String unterminated = MARSHAL + "PartitionerDefinedOrder(" + Murmur3Partitioner.class.getName() + ":x";
            assertThat(Dse51ColumnTypes.withoutPartitionKeyTypes(unterminated)).isEqualTo(unterminated);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /**
     * In {@code DSE_5_1}, with {@code allow_ddl}, a table or a column of a vector is refused, counted, and changes
     * nothing; the other types run; with {@code NONE} the statement runs.
     */
    @Test
    public void aStatementGivingATableAVectorIsRefusedInDse51Mode() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            String what = "column types DSE 5.1 does not read";
            long before = DseCompatRefusals.count(what);
            VectorType<Float> vector = VectorType.getInstance(FloatType.instance, 2);
            assertThatThrownBy(() -> execute("CREATE TABLE " + KEYSPACE + ".vectors (k int PRIMARY KEY, " +
                                             "e vector<float, 2>)"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(REFUSED + "[" + KEYSPACE + ".vectors.e (" + vector + ")]");
            assertThatThrownBy(() -> execute("ALTER TABLE " + KEYSPACE + '.' + table + " ADD e vector<float, 2>"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(REFUSED + "[" + KEYSPACE + '.' + table + ".e (" + vector + ")]");
            assertThat(Schema.instance.getTableMetadata(KEYSPACE, "vectors")).isNull();
            assertThat(Schema.instance.getTableMetadata(KEYSPACE, table).getColumn(UTF8Type.instance.decompose("e")))
            .isNull();
            assertThat(DseCompatRefusals.count(what)).isEqualTo(before + 2);

            execute("ALTER TABLE " + KEYSPACE + '.' + table + " ADD t frozen<tuple<int, text>>");
            assertThat(DseCompatRefusals.count(what)).isEqualTo(before + 2);
        }
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        execute("ALTER TABLE " + KEYSPACE + '.' + table + " ADD e vector<float, 2>");
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, table).getColumn(UTF8Type.instance.decompose("e")))
        .isNotNull();
    }

    /**
     * In {@code DSE_5_1}, with {@code allow_ddl}, while a column of a vector exists (one a schema pulled from a node
     * outside the mode gave), any other schema change is refused, naming it; dropping that column runs.
     */
    @Test
    public void anUnreadableColumnAlreadyThereRefusesEveryOtherChangeInDse51Mode() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, e vector<float, 2>)");
        String column = KEYSPACE + '.' + table + ".e (" + VectorType.getInstance(FloatType.instance, 2) + ')';
        String what = "column types DSE 5.1 does not read";
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            long before = DseCompatRefusals.count(what);
            assertThatThrownBy(() -> execute("ALTER TABLE " + KEYSPACE + '.' + table + " ADD i int"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(REFUSED + "[" + column + "]");
            assertThat(Schema.instance.getTableMetadata(KEYSPACE, table).getColumn(UTF8Type.instance.decompose("i")))
            .isNull();

            execute("ALTER TABLE " + KEYSPACE + '.' + table + " DROP e");
            assertThat(Schema.instance.getTableMetadata(KEYSPACE, table).getColumn(UTF8Type.instance.decompose("e")))
            .isNull();
            assertThat(DseCompatRefusals.count(what)).isEqualTo(before + 1);
        }
    }

    /** In {@code DSE_5_1}, with {@code allow_ddl}, a field of a vector added to a user type a table uses is refused. */
    @Test
    public void aVectorFieldAddedToAUserTypeIsRefusedInDse51Mode() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int)");
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, u frozen<" + type + ">)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            assertThatThrownBy(() -> execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD e vector<float, 2>"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageStartingWith(REFUSED + "[" + KEYSPACE + '.' + table + ".u (")
            .hasMessageContaining("VectorType");
        }
        UserType unchanged = Schema.instance.getKeyspaceMetadata(KEYSPACE).types
                                           .getNullable(UTF8Type.instance.decompose(type));
        assertThat(unchanged.fieldPosition(FieldIdentifier.forUnquoted("e"))).isNegative();
    }

    /** A schema holding a column of a vector refuses the start in {@code DSE_5_1}, and in that mode only. */
    @Test
    public void aVectorColumnRefusesTheStartInDse51ModeOnly() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, e vector<float, 2>)");
        String column = KEYSPACE + '.' + table + ".e (" + VectorType.getInstance(FloatType.instance, 2) + ')';
        assertThat(Dse51ColumnTypes.unreadableColumns(List.of(Schema.instance.getKeyspaceMetadata(KEYSPACE))))
        .containsExactly(column);
        assertThatCode(Dse51ColumnTypes::verifyAtStartup).doesNotThrowAnyException();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatThrownBy(Dse51ColumnTypes::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage("storage_compatibility_mode DSE_5_1 refuses starting with column types DSE 5.1 does not read: " +
                    "DSE could not read what it writes after a rollback; found: [" + column + ']')
        .satisfies(e -> assertThat(((StartupException) e).returnCode).isEqualTo(StartupException.ERR_WRONG_CONFIG));
    }
}
