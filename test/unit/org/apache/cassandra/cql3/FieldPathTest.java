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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.FieldPath.Step;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class FieldPathTest
{
    private static final String KS = "ks";

    private static final UserType GEO = udt("geo", false, "lat", DoubleType.instance, "lon", DoubleType.instance);
    private static final SetType<String> TAGS = SetType.getInstance(UTF8Type.instance, false);
    private static final UserType ADDRESS = udt("address", false,
                                                "street", UTF8Type.instance,
                                                "city", UTF8Type.instance,
                                                "zip", Int32Type.instance,
                                                "loc", GEO,
                                                "tags", TAGS);
    private static final UserType PERSON = udt("person", true,
                                               "name", UTF8Type.instance,
                                               "age", Int32Type.instance,
                                               "home", ADDRESS);
    private static final TupleType TUPLE = new TupleType(Arrays.asList(UTF8Type.instance, Int32Type.instance, DoubleType.instance));

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static UserType udt(String name, boolean multiCell, Object... fields)
    {
        List<FieldIdentifier> names = new ArrayList<>();
        List<AbstractType<?>> types = new ArrayList<>();
        for (int i = 0; i < fields.length; i += 2)
        {
            names.add(FieldIdentifier.forInternalString((String) fields[i]));
            types.add((AbstractType<?>) fields[i + 1]);
        }
        return new UserType(KS, UTF8Type.instance.decompose(name), names, types, multiCell);
    }

    private static List<FieldIdentifier> names(String... names)
    {
        return Arrays.stream(names).map(FieldIdentifier::forUnquoted).collect(Collectors.toList());
    }

    private static FieldPath resolve(AbstractType<?> type, String... names)
    {
        return FieldPath.resolve(type, names(names));
    }

    private static FieldPath path(Step... steps)
    {
        return FieldPath.of(Arrays.asList(steps));
    }

    private static ByteBuffer text(String s)
    {
        return UTF8Type.instance.decompose(s);
    }

    private static ByteBuffer integer(int i)
    {
        return Int32Type.instance.decompose(i);
    }

    private static ByteBuffer real(double d)
    {
        return DoubleType.instance.decompose(d);
    }

    private static ByteBuffer set(ByteBuffer... elements)
    {
        return CollectionSerializer.pack(Arrays.asList(elements), elements.length);
    }

    private static ByteBuffer address(String street, String city, Integer zip, ByteBuffer loc, ByteBuffer tags)
    {
        return TupleType.buildValue(street == null ? null : text(street),
                                    city == null ? null : text(city),
                                    zip == null ? null : integer(zip),
                                    loc,
                                    tags);
    }

    @Test
    public void testResolveFrozenUDT()
    {
        UserType frozen = ADDRESS.freeze();
        FieldPath city = resolve(frozen, "city");
        assertThat(city.steps()).containsExactly(Step.field(1));
        assertThat(city.leafType(frozen)).isEqualTo(UTF8Type.instance);

        FieldPath lat = resolve(frozen, "loc", "lat");
        assertThat(lat.steps()).containsExactly(Step.field(3), Step.field(0));
        assertThat(lat.leafType(frozen)).isEqualTo(DoubleType.instance);

        FieldPath loc = resolve(frozen, "loc");
        assertThat(loc.leafType(frozen)).isEqualTo(GEO);

        FieldPath tags = resolve(frozen, "tags");
        assertThat(tags.leafType(frozen)).isEqualTo(TAGS);

        // the reversed type of a clustering column is unwrapped
        AbstractType<?> reversed = ReversedType.getInstance(frozen);
        assertThat(resolve(reversed, "city")).isEqualTo(city);
        assertThat(city.leafType(reversed)).isEqualTo(UTF8Type.instance);
    }

    @Test
    public void testResolveNonFrozenAndNestedUDT()
    {
        FieldPath age = resolve(PERSON, "age");
        assertThat(age.steps()).containsExactly(Step.field(1));
        assertThat(age.leafType(PERSON)).isEqualTo(Int32Type.instance);

        FieldPath lat = resolve(PERSON, "home", "loc", "lat");
        assertThat(lat.steps()).containsExactly(Step.field(2), Step.field(3), Step.field(0));
        assertThat(lat.leafType(PERSON)).isEqualTo(DoubleType.instance);
        assertThat(lat.toCQLString(PERSON)).isEqualTo("home.loc.lat");
    }

    @Test
    public void testResolveTuple()
    {
        assertThat(resolve(TUPLE, "field1").steps()).containsExactly(Step.field(0));
        assertThat(resolve(TUPLE, "field3").leafType(TUPLE)).isEqualTo(DoubleType.instance);
        // unquoted identifiers are case-insensitive
        assertThat(FieldPath.resolve(TUPLE, Arrays.asList(FieldIdentifier.forUnquoted("Field2"))).steps()).containsExactly(Step.field(1));
        assertThat(resolve(TUPLE, "field2").toCQLString(TUPLE)).isEqualTo("field2");
        assertThat(FieldPath.tupleFieldName(0)).isEqualTo("field1");

        assertThatThrownBy(() -> resolve(TUPLE, "field0")).isInstanceOf(InvalidRequestException.class)
                                                         .hasMessageContaining("Undefined field field0")
                                                         .hasMessageContaining("field1 to field3");
        assertThatThrownBy(() -> resolve(TUPLE, "field4")).isInstanceOf(InvalidRequestException.class)
                                                         .hasMessageContaining("Undefined field field4");
        assertThatThrownBy(() -> resolve(TUPLE, "field01")).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> resolve(TUPLE, "first")).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> FieldPath.resolve(TUPLE, Arrays.asList(FieldIdentifier.forQuoted("Field1"))))
        .isInstanceOf(InvalidRequestException.class);

        // a UDT field named like a tuple component is a plain UDT field
        UserType udt = udt("t", false, "field2", UTF8Type.instance, "field1", Int32Type.instance);
        assertThat(resolve(udt, "field1").steps()).containsExactly(Step.field(1));

        // a tuple of a tuple
        TupleType nested = new TupleType(Arrays.asList(Int32Type.instance, TUPLE));
        assertThat(resolve(nested, "field2", "field1").steps()).containsExactly(Step.field(1), Step.field(0));
    }

    @Test
    public void testResolveErrors()
    {
        UserType frozen = ADDRESS.freeze();
        assertThatThrownBy(() -> resolve(frozen, "country")).isInstanceOf(InvalidRequestException.class)
                                                           .hasMessage("Undefined field country in the column of type address");
        assertThatThrownBy(() -> resolve(frozen, "loc", "alt")).isInstanceOf(InvalidRequestException.class)
                                                              .hasMessage("Undefined field alt in field loc of type geo");
        assertThatThrownBy(() -> resolve(frozen, "city", "x")).isInstanceOf(InvalidRequestException.class)
                                                             .hasMessage("Cannot access field x of field city of type text, which is neither a user-defined type nor a tuple");
        assertThatThrownBy(() -> resolve(Int32Type.instance, "x")).isInstanceOf(InvalidRequestException.class)
                                                                 .hasMessageContaining("neither a user-defined type nor a tuple");
        assertThatThrownBy(() -> resolve(frozen, "tags", "x")).isInstanceOf(InvalidRequestException.class)
                                                             .hasMessageContaining("neither a user-defined type nor a tuple");
        assertThatThrownBy(() -> resolve(ListType.getInstance(Int32Type.instance, true), "x")).isInstanceOf(InvalidRequestException.class)
                                                                                             .hasMessageContaining("neither a user-defined type nor a tuple");
        assertThatThrownBy(() -> FieldPath.resolve(frozen, new ArrayList<>())).isInstanceOf(InvalidRequestException.class);
        // a map field
        assertThatThrownBy(() -> resolve(new TupleType(Arrays.asList(Int32Type.instance, MapType.getInstance(UTF8Type.instance, Int32Type.instance, false))), "field2"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Cannot access field field2 of type frozen<map<text, int>>: map fields are not supported");

        // the fields of the elements of a collection are not reached
        assertThatThrownBy(() -> resolve(ListType.getInstance(frozen, true), "city")).isInstanceOf(InvalidRequestException.class)
                                                                                    .hasMessageContaining("neither a user-defined type nor a tuple");
    }

    @Test
    public void testNamesAndQuoting()
    {
        UserType udt = udt("q", false, "Camel Case", UTF8Type.instance, "select", Int32Type.instance, "plain", GEO);
        FieldPath path = FieldPath.resolve(udt, Arrays.asList(FieldIdentifier.forQuoted("Camel Case")));
        assertThat(path.toCQLString(udt)).isEqualTo("\"Camel Case\"");
        assertThat(FieldPath.resolve(udt, Arrays.asList(FieldIdentifier.forQuoted("select"))).toCQLString(udt)).isEqualTo("\"select\"");
        assertThat(resolve(udt, "plain", "lat").toCQLString(udt)).isEqualTo("plain.lat");
        assertThat(path.names(udt)).containsExactly(FieldIdentifier.forQuoted("Camel Case"));
    }

    @Test
    public void testEqualsAndSteps()
    {
        UserType frozen = ADDRESS.freeze();
        assertThat(resolve(frozen, "loc", "lat")).isEqualTo(path(Step.field(3), Step.field(0)));
        assertThat(resolve(frozen, "loc", "lat").hashCode()).isEqualTo(path(Step.field(3), Step.field(0)).hashCode());
        assertThat(resolve(frozen, "loc", "lat")).isNotEqualTo(path(Step.field(3), Step.field(1)));
        assertThat(path(Step.field(3), Step.field(0)).toString()).isEqualTo("[3, 0]");
        assertThatThrownBy(() -> Step.field(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testExtractFromFrozenUDT()
    {
        UserType frozen = ADDRESS.freeze();
        ByteBuffer tags = set(text("a"), text("b"));
        ByteBuffer value = address("main st", "Rome", 100, TupleType.buildValue(real(1.0), real(2.0)), tags);

        assertThat(resolve(frozen, "city").singleValue(value)).isEqualTo(text("Rome"));
        assertThat(resolve(frozen, "zip").singleValue(value)).isEqualTo(integer(100));
        assertThat(resolve(frozen, "loc", "lon").singleValue(value)).isEqualTo(real(2.0));
        assertThat(resolve(frozen, "loc").singleValue(value)).isEqualTo(TupleType.buildValue(real(1.0), real(2.0)));
        // a collection leaf: the whole value
        assertThat(resolve(frozen, "tags").singleValue(value)).isEqualTo(tags);

        // null fields give no value
        ByteBuffer nulls = address("b st", null, null, null, null);
        assertThat(resolve(frozen, "city").singleValue(nulls)).isNull();
        assertThat(resolve(frozen, "loc", "lat").singleValue(nulls)).isNull();
        assertThat(resolve(frozen, "street").singleValue(nulls)).isEqualTo(text("b st"));

        // an empty string is a value
        assertThat(resolve(frozen, "city").singleValue(address("x", "", null, null, null))).isEqualTo(text(""));

        // no value at all
        assertThat(resolve(frozen, "city").singleValue(null)).isNull();
    }

    @Test
    public void testExtractShortAndLongValues()
    {
        UserType frozen = ADDRESS.freeze();
        // written before fields were added to the type: the missing trailing fields are null
        ByteBuffer shortValue = TupleType.buildValue(text("s"), text("Rome"));
        assertThat(resolve(frozen, "city").singleValue(shortValue)).isEqualTo(text("Rome"));
        assertThat(resolve(frozen, "zip").singleValue(shortValue)).isNull();
        assertThat(resolve(frozen, "loc", "lat").singleValue(shortValue)).isNull();
        assertThat(resolve(frozen, "street").singleValue(ByteBufferUtil.EMPTY_BYTE_BUFFER)).isNull();
        // a nested value with fewer fields
        ByteBuffer shortLoc = address("s", "Rome", 1, TupleType.buildValue(real(1.0)), null);
        assertThat(resolve(frozen, "loc", "lat").singleValue(shortLoc)).isEqualTo(real(1.0));
        assertThat(resolve(frozen, "loc", "lon").singleValue(shortLoc)).isNull();

        // written after fields were added to the type: the values of the known fields are read
        ByteBuffer longValue = TupleType.buildValue(text("s"), text("Rome"), integer(1), null, null, text("Italy"));
        assertThat(resolve(frozen, "zip").singleValue(longValue)).isEqualTo(integer(1));
    }

    @Test
    public void testExtractFromTuple()
    {
        ByteBuffer value = TupleType.buildValue(text("foo"), integer(1), real(1.5));
        assertThat(resolve(TUPLE, "field1").singleValue(value)).isEqualTo(text("foo"));
        assertThat(resolve(TUPLE, "field2").singleValue(value)).isEqualTo(integer(1));
        assertThat(resolve(TUPLE, "field3").singleValue(value)).isEqualTo(real(1.5));
    }

    @Test
    public void testExtractFromNonFrozenUDT()
    {
        ColumnMetadata column = ColumnMetadata.regularColumn(KS, "t", "p", PERSON);
        long now = 1000;
        ByteBuffer home = address("a", "Rome", 1, null, null);
        Row row = row(BufferCell.live(column, 1, text("Ann"), fieldPath(0)),
                      BufferCell.tombstone(column, 1, now - 1, fieldPath(1)),
                      BufferCell.live(column, 1, home, fieldPath(2)));

        assertThat(resolve(PERSON, "name").singleValue(row.getComplexColumnData(column), now)).isEqualTo(text("Ann"));
        assertThat(resolve(PERSON, "age").singleValue(row.getComplexColumnData(column), now)).isNull();
        assertThat(resolve(PERSON, "home", "city").singleValue(row.getComplexColumnData(column), now)).isEqualTo(text("Rome"));
        assertThat(resolve(PERSON, "home", "zip").singleValue(row.getComplexColumnData(column), now)).isEqualTo(integer(1));
        assertThat(resolve(PERSON, "home", "loc", "lat").singleValue(row.getComplexColumnData(column), now)).isNull();

        // a row with only some of the fields, as written by an UPDATE of a single field
        Row update = row(BufferCell.live(column, 2, integer(41), fieldPath(1)));
        assertThat(resolve(PERSON, "age").singleValue(update.getComplexColumnData(column), now)).isEqualTo(integer(41));
        assertThat(resolve(PERSON, "name").singleValue(update.getComplexColumnData(column), now)).isNull();
    }

    @Test
    public void testForEachUserTypeField()
    {
        List<String> visited = new ArrayList<>();
        resolve(PERSON, "home", "loc", "lat").forEachUserTypeField(PERSON, (type, position) -> visited.add(type.getNameAsString() + '.' + type.fieldNameAsString(position)));
        assertThat(visited).containsExactly("person.home", "address.loc", "geo.lat");

        visited.clear();
        TupleType tuple = new TupleType(Arrays.asList(Int32Type.instance, GEO));
        resolve(tuple, "field2", "lon").forEachUserTypeField(tuple, (type, position) -> visited.add(type.getNameAsString() + '.' + type.fieldNameAsString(position)));
        assertThat(visited).containsExactly("geo.lon");
    }

    private static List<ByteBuffer> collect(FieldPath path, AbstractType<?> type, ByteBuffer value, boolean unpackLeaf)
    {
        List<ByteBuffer> values = new ArrayList<>();
        path.collectValues(type, value, unpackLeaf, values::add);
        return values;
    }

    /**
     * The values of a field for an index: the value of the field, or the elements of a collection field.
     */
    @Test
    public void testCollectValues()
    {
        UserType frozen = ADDRESS.freeze();
        ByteBuffer tags = set(text("a"), text("b"));
        ByteBuffer value = address("main st", "Rome", 100, null, tags);

        assertThat(collect(resolve(frozen, "city"), frozen, value, false)).containsExactly(text("Rome"));
        assertThat(collect(resolve(frozen, "city"), frozen, value, true)).containsExactly(text("Rome"));
        assertThat(collect(resolve(frozen, "tags"), frozen, value, false)).containsExactly(tags);
        assertThat(collect(resolve(frozen, "tags"), frozen, value, true)).containsExactly(text("a"), text("b"));
        // unset fields, short values and no value
        assertThat(collect(resolve(frozen, "loc", "lat"), frozen, value, false)).isEmpty();
        assertThat(collect(resolve(frozen, "tags"), frozen, address("s", null, null, null, null), true)).isEmpty();
        assertThat(collect(resolve(frozen, "tags"), frozen, TupleType.buildValue(text("s"), text("Rome")), true)).isEmpty();
        assertThat(collect(resolve(frozen, "city"), frozen, null, false)).isEmpty();

        // a frozen map field, by its values
        UserType withMap = udt("wm", false, "m", MapType.getInstance(UTF8Type.instance, Int32Type.instance, false)).freeze();
        ByteBuffer withMapValue = TupleType.buildValue(CollectionSerializer.pack(Arrays.asList(text("k1"), integer(1), text("k2"), integer(2)), 2));
        assertThat(collect(resolve(withMap, "m"), withMap, withMapValue, true)).containsExactly(integer(1), integer(2));

        // the cells of a non-frozen UDT, with the expiration time of the expiring ones
        ColumnMetadata column = ColumnMetadata.regularColumn(KS, "t", "p", PERSON);
        long now = 1000;
        Row row = row(BufferCell.live(column, 1, text("Ann"), fieldPath(0)),
                      BufferCell.expiring(column, 1, 60, now, integer(41), fieldPath(1)),
                      BufferCell.live(column, 1, address("a", "Rome", 1, null, tags), fieldPath(2)));
        List<ByteBuffer> values = new ArrayList<>();
        List<Long> expirations = new ArrayList<>();
        resolve(PERSON, "home", "tags").collectValues(PERSON, row.getComplexColumnData(column), now, true, expirations::add, values::add);
        assertThat(values).containsExactly(text("a"), text("b"));
        assertThat(expirations).isEmpty();
        values.clear();
        resolve(PERSON, "age").collectValues(PERSON, row.getComplexColumnData(column), now, false, expirations::add, values::add);
        assertThat(values).containsExactly(integer(41));
        assertThat(expirations).containsExactly(now + 60);
        values.clear();
        resolve(PERSON, "age").collectValues(PERSON, row.getComplexColumnData(column), now + 61, false, null, values::add);
        resolve(PERSON, "name").collectValues(PERSON, null, now, false, null, values::add);
        assertThat(values).isEmpty();
    }

    @Test
    public void testSingleValue()
    {
        UserType frozen = ADDRESS.freeze();
        ByteBuffer value = address("main st", "Rome", 100, TupleType.buildValue(real(1.0), real(2.0)), set(text("a")));
        // short, null and missing values
        assertThat(resolve(frozen, "loc", "lat").singleValue(address("s", null, null, null, null))).isNull();
        assertThat(resolve(frozen, "zip").singleValue(TupleType.buildValue(text("s")))).isNull();
        assertThat(resolve(frozen, "zip").singleValue(null)).isNull();
        // a value inside a larger buffer
        ByteBuffer padded = ByteBuffer.allocate(value.remaining() + 8);
        padded.putInt(42).put(value.duplicate()).putInt(43);
        padded.position(4).limit(4 + value.remaining());
        assertThat(resolve(frozen, "loc", "lon").singleValue(padded.slice())).isEqualTo(real(2.0));
        assertThat(resolve(frozen, "loc", "lon").singleValue(padded)).isEqualTo(real(2.0));

        ColumnMetadata column = ColumnMetadata.regularColumn(KS, "t", "p", PERSON);
        Row row = row(BufferCell.live(column, 1, text("Ann"), fieldPath(0)),
                      BufferCell.live(column, 1, address("a", "Rome", 1, null, null), fieldPath(2)));
        assertThat(resolve(PERSON, "name").singleValue(row.getComplexColumnData(column), 1000)).isEqualTo(text("Ann"));
        assertThat(resolve(PERSON, "age").singleValue(row.getComplexColumnData(column), 1000)).isNull();
        assertThat(resolve(PERSON, "home", "city").singleValue(row.getComplexColumnData(column), 1000)).isEqualTo(text("Rome"));
        assertThat(resolve(PERSON, "home", "city").singleValue(null, 1000)).isNull();
    }

    @Test
    public void testMalformedValues()
    {
        UserType frozen = ADDRESS.freeze();
        // a component size larger than the value, close to Integer.MAX_VALUE (no int overflow)
        ByteBuffer huge = ByteBuffer.allocate(8);
        huge.putInt(Integer.MAX_VALUE - 2).putInt(0).flip();
        assertThatThrownBy(() -> resolve(frozen, "street").singleValue(huge)).isInstanceOf(MarshalException.class);
        // a truncated size
        ByteBuffer truncated = ByteBuffer.allocate(2);
        assertThatThrownBy(() -> resolve(frozen, "street").singleValue(truncated)).isInstanceOf(MarshalException.class);
    }

    private static CellPath fieldPath(int position)
    {
        return CellPath.create(ByteBufferUtil.bytes((short) position));
    }

    private static Row row(BufferCell... cells)
    {
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        for (BufferCell cell : cells)
            builder.addCell(cell);
        return builder.build();
    }
}
