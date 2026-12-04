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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.FieldPath;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.InvalidPatternException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.btree.BTree;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RowFilterTest
{
    @Test
    public void testRowFilterClose()
    {
        // CASSANDRA-15126
        TableMetadata metadata = TableMetadata.builder("testks", "testcf")
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .addStaticColumn("s", Int32Type.instance)
                                              .addRegularColumn("r", Int32Type.instance)
                                              .build();
        ColumnMetadata s = metadata.getColumn(new ColumnIdentifier("s", true));
        ColumnMetadata r = metadata.getColumn(new ColumnIdentifier("r", true));

        ByteBuffer one = Int32Type.instance.decompose(1);
        RowFilter.Builder filter = RowFilter.builder(false);
        filter.add(s, Operator.NEQ, one);
        AtomicBoolean closed = new AtomicBoolean();
        UnfilteredPartitionIterator iter = filter.build().filter(new SingletonUnfilteredPartitionIterator(new UnfilteredRowIterator()
        {
            public DeletionTime partitionLevelDeletion() { return null; }
            public EncodingStats stats() { return null; }
            public TableMetadata metadata() { return metadata; }
            public boolean isReverseOrder() { return false; }
            public RegularAndStaticColumns columns() { return null; }
            public DecoratedKey partitionKey() { return null; }
            public boolean hasNext() { return false; }
            public Unfiltered next() { return null; }
            public Row staticRow()
            {
                return BTreeRow.create(Clustering.STATIC_CLUSTERING,
                                       LivenessInfo.EMPTY,
                                       Row.Deletion.LIVE,
                                       BTree.singleton(new BufferCell(s, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, one, null)));
            }
            public void close()
            {
                closed.set(true);
            }
        }), 1);
        assertFalse(iter.hasNext());
        assertTrue(closed.get());

        filter = RowFilter.builder(false);
        filter.add(r, Operator.NEQ, one);
        closed.set(false);
        iter = filter.build().filter(new SingletonUnfilteredPartitionIterator(new UnfilteredRowIterator()
        {
            boolean hasNext = true;
            public DeletionTime partitionLevelDeletion() { return null; }
            public EncodingStats stats() { return null; }
            public TableMetadata metadata() { return metadata; }
            public boolean isReverseOrder() { return false; }
            public RegularAndStaticColumns columns() { return null; }
            public DecoratedKey partitionKey() { return null; }
            public Row staticRow() { return Rows.EMPTY_STATIC_ROW; }
            public boolean hasNext()
            {
                boolean r = hasNext;
                hasNext = false;
                return r;
            }
            public Unfiltered next()
            {
                return BTreeRow.create(Clustering.EMPTY,
                                       LivenessInfo.EMPTY,
                                       Row.Deletion.LIVE,
                                       BTree.singleton(new BufferCell(r, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, one, null)));
            }
            public void close()
            {
                closed.set(true);
            }
        }), 1);
        assertFalse(iter.hasNext());
        assertTrue(closed.get());
    }

    @Test
    public void testMutableIntersections()
    {
        TableMetadata metadata = TableMetadata.builder("testks", "testcf")
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .addRegularColumn("r", Int32Type.instance)
                                              .addRegularColumn("t", UTF8Type.instance)
                                              .build();

        // Empty filter - no expressions
        RowFilter filter = RowFilter.builder(false).build();
        assertFalse(filter.isMutableIntersection());

        ColumnMetadata r = metadata.getColumn(new ColumnIdentifier("r", true));

        // Single expression on one column
        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(r, Operator.GT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        filter = builder.build();
        assertFalse(filter.isMutableIntersection());

        // Two expressions on the same column
        builder = RowFilter.builder(false);
        builder.add(r, Operator.GT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        builder.add(r, Operator.LT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        filter = builder.build();
        assertFalse(filter.isMutableIntersection());

        // Three expressions on two different columns - this is a mutable intersection
        ColumnMetadata t = metadata.getColumn(new ColumnIdentifier("t", true));
        builder = RowFilter.builder(false);
        builder.add(r, Operator.GT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        builder.add(r, Operator.LT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        builder.add(t, Operator.EQ, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        filter = builder.build();
        assertTrue(filter.isMutableIntersection());
    }

    /**
     * A LIKE pattern that can't be compiled into an automaton fails the filtering with an invalid pattern error naming
     * the restricted column, which the operator evaluating the pattern doesn't know.
     */
    @Test
    public void testInvalidLikePatternNamesColumn()
    {
        TableMetadata metadata = TableMetadata.builder("testks", "testcf")
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .addRegularColumn("v", UTF8Type.instance)
                                              .build();
        ColumnMetadata v = metadata.getColumn(new ColumnIdentifier("v", true));

        // a generic pattern too complex to determinize
        StringBuilder pattern = new StringBuilder();
        for (int i = 0; i < 1000; i++)
            pattern.append("a%");
        pattern.append('a');

        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(v, Operator.LIKE_MATCHES, UTF8Type.instance.decompose(pattern.toString()));
        RowFilter filter = builder.build();
        Row row = BTreeRow.create(Clustering.EMPTY,
                                  LivenessInfo.EMPTY,
                                  Row.Deletion.LIVE,
                                  BTree.singleton(new BufferCell(v, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, UTF8Type.instance.decompose("abc"), null)));
        DecoratedKey key = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(1));

        assertThatThrownBy(() -> filter.isSatisfiedBy(metadata, key, row, 1))
            .isInstanceOf(InvalidPatternException.class)
            .hasMessageStartingWith("Invalid pattern for LIKE '<term>' restriction on column v: ");
    }

    @Test
    public void testRowFilterAll()
    {
        // RowFilter.ALL is the singleton unsatisfiable filter
        assertTrue(RowFilter.REJECT_ALL.isUnsatisfiable());
        assertTrue(RowFilter.REJECT_ALL.isEmpty());

        // isSatisfiedBy always returns false
        TableMetadata metadata = TableMetadata.builder("k", "t")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("r", Int32Type.instance)
                                              .build();
        ColumnMetadata r = metadata.getColumn(new ColumnIdentifier("r", true));
        ByteBuffer one = Int32Type.instance.decompose(1);
        Row row = BTreeRow.create(Clustering.EMPTY,
                                  LivenessInfo.EMPTY,
                                  Row.Deletion.LIVE,
                                  BTree.singleton(new BufferCell(r, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, one, null)));
        assertFalse(RowFilter.REJECT_ALL.isSatisfiedBy(metadata, null, row, 1));

        // filter(UnfilteredPartitionIterator) closes the non-empty input and returns an empty iterator
        AtomicBoolean closed = new AtomicBoolean();
        UnfilteredPartitionIterator unfiltereds = new SingletonUnfilteredPartitionIterator(new UnfilteredRowIterator()
        {
            public DeletionTime partitionLevelDeletion() { return DeletionTime.LIVE; }
            public EncodingStats stats() { return EncodingStats.NO_STATS; }
            public TableMetadata metadata() { return metadata; }
            public boolean isReverseOrder() { return false; }
            public RegularAndStaticColumns columns() { return metadata.regularAndStaticColumns(); }
            public DecoratedKey partitionKey() { return null; }
            public Row staticRow() { return Rows.EMPTY_STATIC_ROW; }
            public boolean hasNext() { return true; }   // non-empty partition
            public Unfiltered next() { return row; }
            public void close() { closed.set(true); }
        });
        assertTrue(unfiltereds.hasNext());
        assertFalse(RowFilter.REJECT_ALL.filter(unfiltereds, 1).hasNext());
        assertTrue(closed.get());

        // filter(PartitionIterator) closes the non-empty input and returns an empty iterator
        closed.set(false);
        PartitionIterator partitions = new PartitionIterator()
        {
            boolean hasNext = true;
            public boolean hasNext() { return hasNext; }
            public RowIterator next() {hasNext = false; return null; }
            public void close() { closed.set(true); }
        };
        assertTrue(partitions.hasNext());
        assertFalse(RowFilter.REJECT_ALL.filter(partitions, metadata, 1).hasNext());
        assertTrue(closed.get());
    }

    private static final UserType GEO = new UserType("testks", UTF8Type.instance.decompose("geo"),
                                                     Arrays.asList(FieldIdentifier.forUnquoted("lat"), FieldIdentifier.forUnquoted("lon")),
                                                     Arrays.asList(DoubleType.instance, DoubleType.instance), false);
    private static final UserType ADDRESS = new UserType("testks", UTF8Type.instance.decompose("address"),
                                                         Arrays.asList(FieldIdentifier.forUnquoted("city"),
                                                                       FieldIdentifier.forUnquoted("zip"),
                                                                       FieldIdentifier.forUnquoted("loc"),
                                                                       FieldIdentifier.forUnquoted("tags")),
                                                         Arrays.asList(UTF8Type.instance, Int32Type.instance, GEO.freeze(),
                                                                       SetType.getInstance(UTF8Type.instance, false)),
                                                         false);
    private static final TupleType TUPLE = new TupleType(Arrays.asList(UTF8Type.instance, Int32Type.instance));

    private static TableMetadata fieldsTable()
    {
        return TableMetadata.builder("testks", "testcf")
                            .addPartitionKeyColumn("pk", Int32Type.instance)
                            .addClusteringColumn("c", TUPLE)
                            .addRegularColumn("addr", ADDRESS.freeze())
                            .addRegularColumn("t", TUPLE)
                            .build();
    }

    private static FieldPath path(AbstractType<?> type, String... names)
    {
        List<FieldIdentifier> identifiers = new ArrayList<>();
        for (String name : names)
            identifiers.add(FieldIdentifier.forUnquoted(name));
        return FieldPath.resolve(type, identifiers);
    }

    private static ByteBuffer address(String city, Integer zip, Double lat)
    {
        ByteBuffer loc = lat == null ? null : TupleType.buildValue(new ByteBuffer[]{ DoubleType.instance.decompose(lat), null });
        return TupleType.buildValue(new ByteBuffer[]{ city == null ? null : UTF8Type.instance.decompose(city),
                                                      zip == null ? null : Int32Type.instance.decompose(zip),
                                                      loc,
                                                      SetType.getInstance(UTF8Type.instance, false).decompose(new java.util.HashSet<>(Arrays.asList("x", "y"))) });
    }

    /**
     * The expressions on the fields of UDT and tuple columns (kind FIELD) survive a serialization round trip, and
     * their serialized size is the number of bytes written.
     */
    @Test
    public void testFieldExpressionSerialization() throws IOException
    {
        TableMetadata metadata = fieldsTable();
        ColumnMetadata addr = metadata.getColumn(new ColumnIdentifier("addr", true));
        ColumnMetadata t = metadata.getColumn(new ColumnIdentifier("t", true));
        ColumnMetadata c = metadata.getColumn(new ColumnIdentifier("c", true));

        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(addr, path(addr.type, "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"));
        builder.add(addr, path(addr.type, "zip"), Operator.GT, Int32Type.instance.decompose(100));
        builder.add(addr, path(addr.type, "loc", "lat"), Operator.LTE, DoubleType.instance.decompose(2.5));
        builder.add(addr, path(addr.type, "tags"), Operator.CONTAINS, UTF8Type.instance.decompose("x"));
        builder.add(addr, path(addr.type, "city"), Operator.LIKE_PREFIX, UTF8Type.instance.decompose("Ro"));
        builder.add(addr, path(addr.type, "zip"), Operator.IN, ListType.getInstance(Int32Type.instance, false).decompose(Arrays.asList(1, 2)));
        builder.add(t, path(t.type, "field2"), Operator.NEQ, Int32Type.instance.decompose(7));
        builder.add(c, path(c.type, "field1"), Operator.EQ, UTF8Type.instance.decompose("a"));
        // an expression on a whole column, and the null path of the builder
        builder.add(t, null, Operator.EQ, TupleType.buildValue(new ByteBuffer[]{ UTF8Type.instance.decompose("a"), null }));
        RowFilter filter = builder.build();

        int version = MessagingService.current_version;
        for (RowFilter.Expression expression : filter.expressions())
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                RowFilter.Expression.serializer.serialize(expression, out, version);
                assertThat(out.getLength()).isEqualTo(RowFilter.Expression.serializer.serializedSize(expression, version));
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    RowFilter.Expression deserialized = RowFilter.Expression.serializer.deserialize(in, version, metadata, IndexHints.NONE);
                    assertThat(in.available()).isZero();
                    assertThat(deserialized).isEqualTo(expression);
                    assertThat(deserialized.fieldPath()).isEqualTo(expression.fieldPath());
                    assertThat(deserialized.getClass()).isEqualTo(expression.getClass());
                    assertThat(deserialized.toString()).isEqualTo(expression.toString());
                }
            }
        }

        // the kind byte, then the column, the operator, the path and the value
        RowFilter.Expression city = filter.expressions().get(0);
        assertThat(city).isInstanceOf(RowFilter.FieldExpression.class);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.Expression.serializer.serialize(city, out, version);
            ByteBuffer bytes = out.buffer();
            assertThat(bytes.get(0)).isEqualTo((byte) 101);
        }

        // the CQL forms name the fields
        assertThat(filter.expressions().get(0).toString()).isEqualTo("addr.city = 'Rome'");
        assertThat(filter.expressions().get(2).toString()).isEqualTo("addr.loc.lat <= 2.5");
        assertThat(filter.expressions().get(4).toString()).isEqualTo("addr.city LIKE 'Ro%'");
        assertThat(filter.expressions().get(6).toString()).isEqualTo("t.field2 != 7");

        // the expressions on different fields or on the whole column differ
        assertThat(filter.expressions().get(0)).isNotEqualTo(new RowFilter.SimpleExpression(addr, Operator.EQ, UTF8Type.instance.decompose("Rome"), null, null));
        assertThat(new RowFilter.FieldExpression(t, path(t.type, "field1"), Operator.EQ, Int32Type.instance.decompose(7), null))
            .isNotEqualTo(new RowFilter.FieldExpression(t, path(t.type, "field2"), Operator.EQ, Int32Type.instance.decompose(7), null));

        // a whole filter
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.FilterElement.serializer.serialize(filter.root(), out, version);
            assertThat(out.getLength()).isEqualTo(RowFilter.FilterElement.serializer.serializedSize(filter.root(), version));
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                RowFilter.FilterElement deserialized = RowFilter.FilterElement.serializer.deserialize(in, version, metadata, IndexHints.NONE);
                assertThat(deserialized.expressions()).isEqualTo(filter.root().expressions());
            }
        }
    }

    /**
     * A field path that doesn't match the type of the column on the receiving node fails the deserialization.
     */
    @Test
    public void testFieldExpressionWithInvalidPath() throws IOException
    {
        TableMetadata metadata = fieldsTable();
        ColumnMetadata t = metadata.getColumn(new ColumnIdentifier("t", true));
        TableMetadata wider = TableMetadata.builder("testks", "testcf")
                                           .addPartitionKeyColumn("pk", Int32Type.instance)
                                           .addRegularColumn("t", new TupleType(Arrays.asList(UTF8Type.instance, Int32Type.instance, Int32Type.instance)))
                                           .build();
        ColumnMetadata wideT = wider.getColumn(new ColumnIdentifier("t", true));
        RowFilter.Expression expression = new RowFilter.FieldExpression(wideT, path(wideT.type, "field3"), Operator.EQ, Int32Type.instance.decompose(1), null);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RowFilter.Expression.serializer.serialize(expression, out, MessagingService.current_version);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                assertThatThrownBy(() -> RowFilter.Expression.serializer.deserialize(in, MessagingService.current_version, metadata, IndexHints.NONE))
                    .hasMessageContaining("Invalid field path");
            }
        }
        assertThat(t).isNotNull();
    }

    /**
     * The filtering of the expressions on fields, with and without index: the value of the field is compared with
     * the value of the expression, an unset field matches nothing.
     */
    @Test
    public void testFieldExpressionIsSatisfiedBy()
    {
        TableMetadata metadata = fieldsTable();
        ColumnMetadata addr = metadata.getColumn(new ColumnIdentifier("addr", true));
        ColumnMetadata c = metadata.getColumn(new ColumnIdentifier("c", true));
        DecoratedKey key = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(1));
        Clustering<?> clustering = Clustering.make(TupleType.buildValue(new ByteBuffer[]{ UTF8Type.instance.decompose("a"), Int32Type.instance.decompose(1) }));

        Row rome = BTreeRow.create(clustering, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                   BTree.singleton(new BufferCell(addr, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, address("Rome", 200, 1.0), null)));
        Row noZip = BTreeRow.create(clustering, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                    BTree.singleton(new BufferCell(addr, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, address("Paris", null, null), null)));
        Row noAddr = BTreeRow.emptyRow(clustering);

        RowFilter.Expression cityEq = new RowFilter.FieldExpression(addr, path(addr.type, "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"), null);
        assertTrue(cityEq.isSatisfiedBy(metadata, key, rome, 1));
        assertFalse(cityEq.isSatisfiedBy(metadata, key, noZip, 1));
        assertFalse(cityEq.isSatisfiedBy(metadata, key, noAddr, 1));

        RowFilter.Expression zipNeq = new RowFilter.FieldExpression(addr, path(addr.type, "zip"), Operator.NEQ, Int32Type.instance.decompose(100), null);
        assertTrue(zipNeq.isSatisfiedBy(metadata, key, rome, 1));
        assertFalse(zipNeq.isSatisfiedBy(metadata, key, noZip, 1));

        RowFilter.Expression latRange = new RowFilter.FieldExpression(addr, path(addr.type, "loc", "lat"), Operator.GT, DoubleType.instance.decompose(0.5), null);
        assertTrue(latRange.isSatisfiedBy(metadata, key, rome, 1));
        assertFalse(latRange.isSatisfiedBy(metadata, key, noZip, 1));

        RowFilter.Expression tags = new RowFilter.FieldExpression(addr, path(addr.type, "tags"), Operator.CONTAINS, UTF8Type.instance.decompose("y"), null);
        assertTrue(tags.isSatisfiedBy(metadata, key, rome, 1));
        RowFilter.Expression notTags = new RowFilter.FieldExpression(addr, path(addr.type, "tags"), Operator.NOT_CONTAINS, UTF8Type.instance.decompose("z"), null);
        assertTrue(notTags.isSatisfiedBy(metadata, key, rome, 1));
        assertTrue(notTags.isSatisfiedBy(metadata, key, noAddr, 1));

        // a field of a clustering column, also through the clustering-only check
        RowFilter.Expression clusteringField = new RowFilter.FieldExpression(c, path(c.type, "field2"), Operator.GTE, Int32Type.instance.decompose(1), null);
        assertTrue(clusteringField.isSatisfiedBy(metadata, key, noAddr, 1));
        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(c, path(c.type, "field2"), Operator.GT, Int32Type.instance.decompose(1));
        assertFalse(builder.build().clusteringKeyRestrictionsAreSatisfiedBy(clustering));
        builder = RowFilter.builder(false);
        builder.add(c, path(c.type, "field1"), Operator.EQ, UTF8Type.instance.decompose("a"));
        assertTrue(builder.build().clusteringKeyRestrictionsAreSatisfiedBy(clustering));
    }

    /**
     * The expressions on different fields of a non-frozen UDT are an intersection on mutable targets: its fields are
     * different cells. Those on the fields of a frozen UDT are on a single cell, as are those on primary key columns.
     */
    @Test
    public void testMutableIntersectionsOnFields()
    {
        UserType multiCell = new UserType("testks", UTF8Type.instance.decompose("place"),
                                          Arrays.asList(FieldIdentifier.forUnquoted("city"), FieldIdentifier.forUnquoted("zip"),
                                                        FieldIdentifier.forUnquoted("home")),
                                          Arrays.asList(UTF8Type.instance, Int32Type.instance, ADDRESS.freeze()), true);
        TableMetadata metadata = TableMetadata.builder("testks", "testcf")
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .addClusteringColumn("c", TUPLE)
                                              .addRegularColumn("addr", ADDRESS.freeze())
                                              .addRegularColumn("p", multiCell)
                                              .build();
        ColumnMetadata addr = metadata.getColumn(new ColumnIdentifier("addr", true));
        ColumnMetadata p = metadata.getColumn(new ColumnIdentifier("p", true));
        ColumnMetadata c = metadata.getColumn(new ColumnIdentifier("c", true));

        // the fields of a frozen UDT: a single cell
        RowFilter.Builder builder = RowFilter.builder(true);
        builder.add(addr, path(addr.type, "zip"), Operator.GT, Int32Type.instance.decompose(1));
        builder.add(addr, path(addr.type, "zip"), Operator.LT, Int32Type.instance.decompose(5));
        builder.add(addr, path(addr.type, "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"));
        assertFalse(builder.build().isMutableIntersection());
        // with the whole column too
        builder.add(addr, Operator.NEQ, address("Paris", 1, null));
        assertFalse(builder.build().isMutableIntersection());
        // and with the fields of a clustering column, not mutable
        builder.add(c, path(c.type, "field1"), Operator.EQ, UTF8Type.instance.decompose("a"));
        assertFalse(builder.build().isMutableIntersection());

        // the fields of a non-frozen UDT: different cells
        builder = RowFilter.builder(true);
        builder.add(p, path(p.type, "zip"), Operator.GT, Int32Type.instance.decompose(1));
        builder.add(p, path(p.type, "zip"), Operator.LT, Int32Type.instance.decompose(5));
        assertFalse(builder.build().isMutableIntersection());
        builder.add(p, path(p.type, "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"));
        assertTrue(builder.build().isMutableIntersection());

        // the fields nested in a field of a non-frozen UDT: a single cell
        builder = RowFilter.builder(true);
        builder.add(p, path(p.type, "home", "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"));
        builder.add(p, path(p.type, "home", "zip"), Operator.GT, Int32Type.instance.decompose(1));
        assertFalse(builder.build().isMutableIntersection());
        builder.add(p, path(p.type, "zip"), Operator.GT, Int32Type.instance.decompose(1));
        assertTrue(builder.build().isMutableIntersection());

        // a frozen UDT field and a non-frozen UDT field: different columns
        builder = RowFilter.builder(true);
        builder.add(addr, path(addr.type, "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"));
        builder.add(p, path(p.type, "city"), Operator.EQ, UTF8Type.instance.decompose("Rome"));
        assertTrue(builder.build().isMutableIntersection());
    }

    /**
     * Removing the expressions on a column doesn't remove those on its fields, which keep showing in the CQL form of
     * the filter (e.g. the slow query log and the tracing of the read commands).
     */
    @Test
    public void testWithoutKeepsFieldExpressions()
    {
        TableMetadata metadata = fieldsTable();
        ColumnMetadata c = metadata.getColumn(new ColumnIdentifier("c", true));
        ByteBuffer a = UTF8Type.instance.decompose("a");

        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(c, path(c.type, "field1"), Operator.EQ, a);
        builder.add(c, Operator.EQ, TupleType.buildValue(new ByteBuffer[]{ a, null }));
        RowFilter filter = builder.build();
        assertThat(filter.expressions()).hasSize(2);

        RowFilter withoutColumn = filter.withoutFirstLevelExpression(c);
        assertThat(withoutColumn.expressions()).hasSize(1);
        assertThat(withoutColumn.expressions().get(0).fieldPath()).isNotNull();
        assertThat(withoutColumn.toCQLString(Redaction.NONE)).isEqualTo("c.field1 = 'a'");

        // the value of the field expression is that of the field: even an equal value doesn't remove it
        RowFilter withoutValue = filter.without(c, Operator.EQ, a);
        assertThat(withoutValue.expressions()).hasSize(2);
        RowFilter withoutTuple = filter.without(c, Operator.EQ, TupleType.buildValue(new ByteBuffer[]{ a, null }));
        assertThat(withoutTuple.expressions()).hasSize(1);
        assertThat(withoutTuple.expressions().get(0).fieldPath()).isNotNull();
    }

    /**
     * The deserialization of the field paths rejects the invalid ones.
     */
    @Test
    public void testFieldPathDeserializationErrors() throws IOException
    {
        TableMetadata metadata = fieldsTable();
        ColumnMetadata addr = metadata.getColumn(new ColumnIdentifier("addr", true));
        int version = MessagingService.current_version;

        // an oversized step count
        assertFieldExpressionRejected(metadata, version, addr, out -> out.writeUnsignedVInt32(65), "Invalid field path size 65");
        assertFieldExpressionRejected(metadata, version, addr, out -> out.writeUnsignedVInt32(-1), "Invalid field path size");
        // an empty path
        assertFieldExpressionRejected(metadata, version, addr, out -> out.writeUnsignedVInt32(0), "Invalid field path size 0");
        // an unknown step tag
        assertFieldExpressionRejected(metadata, version, addr, out -> { out.writeUnsignedVInt32(1); out.writeByte(7); }, "Unknown field path step 7");
        // a field position out of the type
        assertFieldExpressionRejected(metadata, version, addr,
                                      out -> { out.writeUnsignedVInt32(1); out.writeByte(0); out.writeUnsignedVInt32(9); },
                                      "Invalid field path");
        // the operators that the field doesn't support: CONTAINS on a field that isn't a collection (zip), and the
        // operators on map keys
        PathWriter zip = out -> { out.writeUnsignedVInt32(1); out.writeByte(0); out.writeUnsignedVInt32(1); };
        assertFieldExpressionRejected(metadata, version, addr, Operator.CONTAINS, zip, "Unsupported operator CONTAINS on field addr.zip");
        assertFieldExpressionRejected(metadata, version, addr, Operator.NOT_CONTAINS, zip, "Unsupported operator NOT CONTAINS on field addr.zip");
        assertFieldExpressionRejected(metadata, version, addr, Operator.CONTAINS_KEY, zip, "Unsupported operator CONTAINS KEY on field addr.zip");

        // a map field
        TupleType withMap = new TupleType(Arrays.asList(Int32Type.instance, MapType.getInstance(UTF8Type.instance, Int32Type.instance, false)));
        ColumnMetadata m = ColumnMetadata.regularColumn("testks", "fields", "m", withMap);
        assertThatThrownBy(() -> new RowFilter.FieldExpression(m, FieldPath.of(Arrays.asList(FieldPath.Step.field(1))), Operator.CONTAINS, Int32Type.instance.decompose(1), null))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("map fields are not supported");
    }

    /**
     * IS NOT NULL on a field (operator IS_NOT, no operand): a round trip, the CQL form, and the filtering, where the
     * empty values are set.
     */
    @Test
    public void testFieldIsNotNull() throws IOException
    {
        TableMetadata metadata = fieldsTable();
        ColumnMetadata addr = metadata.getColumn(new ColumnIdentifier("addr", true));
        int version = MessagingService.current_version;

        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(addr, path(addr.type, "city"), Operator.IS_NOT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        builder.add(addr, path(addr.type, "loc", "lat"), Operator.IS_NOT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        RowFilter filter = builder.build();
        assertThat(filter.expressions().get(0).toString()).isEqualTo("addr.city IS NOT NULL");
        assertThat(filter.expressions().get(1).toString()).isEqualTo("addr.loc.lat IS NOT NULL");
        for (RowFilter.Expression expression : filter.expressions())
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                RowFilter.Expression.serializer.serialize(expression, out, version);
                assertThat(out.getLength()).isEqualTo(RowFilter.Expression.serializer.serializedSize(expression, version));
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    RowFilter.Expression deserialized = RowFilter.Expression.serializer.deserialize(in, version, metadata, IndexHints.NONE);
                    assertThat(deserialized).isEqualTo(expression);
                    assertThat(deserialized.toString()).isEqualTo(expression.toString());
                }
            }
        }

        DecoratedKey key = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(1));
        Clustering<?> clustering = Clustering.make(TupleType.buildValue(new ByteBuffer[]{ UTF8Type.instance.decompose("a"), Int32Type.instance.decompose(1) }));
        Row emptyCity = BTreeRow.create(clustering, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                        BTree.singleton(new BufferCell(addr, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, address("", null, null), null)));
        Row noCity = BTreeRow.create(clustering, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                     BTree.singleton(new BufferCell(addr, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, address(null, 1, 2.0), null)));
        RowFilter.Expression city = filter.expressions().get(0);
        assertTrue(city.isSatisfiedBy(metadata, key, emptyCity, 1));
        assertFalse(city.isSatisfiedBy(metadata, key, noCity, 1));
        assertFalse(city.isSatisfiedBy(metadata, key, BTreeRow.emptyRow(clustering), 1));
        RowFilter.Expression lat = filter.expressions().get(1);
        assertTrue(lat.isSatisfiedBy(metadata, key, noCity, 1));
        assertFalse(lat.isSatisfiedBy(metadata, key, emptyCity, 1));

        // an empty value is a value, whatever the type
        ByteBuffer emptyZip = TupleType.buildValue(new ByteBuffer[]{ null, ByteBufferUtil.EMPTY_BYTE_BUFFER });
        Row emptyZipRow = BTreeRow.create(clustering, LivenessInfo.EMPTY, Row.Deletion.LIVE,
                                          BTree.singleton(new BufferCell(addr, 1, Cell.NO_TTL, Cell.NO_DELETION_TIME, emptyZip, null)));
        RowFilter.Builder zipBuilder = RowFilter.builder(false);
        zipBuilder.add(addr, path(addr.type, "zip"), Operator.IS_NOT, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        RowFilter.Expression zip = zipBuilder.build().expressions().get(0);
        assertTrue(zip.isSatisfiedBy(metadata, key, emptyZipRow, 1));
        assertFalse(zip.isSatisfiedBy(metadata, key, emptyCity, 1));
    }

    private interface PathWriter
    {
        void write(DataOutputBuffer out) throws IOException;
    }

    private static void assertFieldExpressionRejected(TableMetadata metadata, int version, ColumnMetadata column, PathWriter path, String error) throws IOException
    {
        assertFieldExpressionRejected(metadata, version, column, Operator.EQ, path, error);
    }

    private static void assertFieldExpressionRejected(TableMetadata metadata,
                                                      int version,
                                                      ColumnMetadata column,
                                                      Operator operator,
                                                      PathWriter path,
                                                      String error) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            // the kind byte, the column name, the operator, the path and the value
            out.writeByte(101);
            ByteBufferUtil.writeWithShortLength(column.name.bytes, out);
            operator.writeTo(out);
            path.write(out);
            ByteBufferUtil.writeWithShortLength(Int32Type.instance.decompose(1), out);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                assertThatThrownBy(() -> RowFilter.Expression.serializer.deserialize(in, version, metadata, IndexHints.NONE))
                    .hasMessageContaining(error);
            }
        }
    }
}
