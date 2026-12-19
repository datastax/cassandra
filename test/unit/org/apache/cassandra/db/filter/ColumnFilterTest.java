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
import java.util.Arrays;
import java.util.function.Consumer;

import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.SimpleSnitch;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

public class ColumnFilterTest
{
    private static final ColumnFilter.Serializer serializer = new ColumnFilter.Serializer();

    private final TableMetadata metadata = TableMetadata.builder("ks", "table")
                                                        .partitioner(Murmur3Partitioner.instance)
                                                        .addPartitionKeyColumn("pk", Int32Type.instance)
                                                        .addClusteringColumn("ck", Int32Type.instance)
                                                        .addStaticColumn("s1", Int32Type.instance)
                                                        .addStaticColumn("s2", SetType.getInstance(Int32Type.instance, true))
                                                        .addRegularColumn("v1", Int32Type.instance)
                                                        .addRegularColumn("v2", SetType.getInstance(Int32Type.instance, true))
                                                        .addRegularColumn(ColumnIdentifier.getInterned("Escaped Name", true), Int32Type.instance)
                                                        .build();

    private final ColumnMetadata s1 = metadata.getColumn(ByteBufferUtil.bytes("s1"));
    private final ColumnMetadata s2 = metadata.getColumn(ByteBufferUtil.bytes("s2"));
    private final ColumnMetadata v1 = metadata.getColumn(ByteBufferUtil.bytes("v1"));
    private final ColumnMetadata v2 = metadata.getColumn(ByteBufferUtil.bytes("v2"));
    private final ColumnMetadata escaped = metadata.getColumn(ByteBufferUtil.bytes("Escaped Name"));
    private final CellPath path0 = CellPath.create(ByteBufferUtil.bytes(0));
    private final CellPath path1 = CellPath.create(ByteBufferUtil.bytes(1));
    private final CellPath path2 = CellPath.create(ByteBufferUtil.bytes(2));
    private final CellPath path3 = CellPath.create(ByteBufferUtil.bytes(3));
    private final CellPath path4 = CellPath.create(ByteBufferUtil.bytes(4));

    @BeforeClass
    public static void beforeClass()
    {
        // Gossiper touches StorageService which touches StreamManager which requires configs be setup
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setSeedProvider(Arrays::asList);
        DatabaseDescriptor.setEndpointSnitch(new SimpleSnitch());
        DatabaseDescriptor.setDefaultFailureDetector();
        Gossiper.instance.start(0);
    }

    @Before
    public void before()
    {
        setMinVersion("5.0");
    }

    private static void setMinVersion(String version)
    {
        Util.setUpgradeFromVersion(version);
        assertThat(Gossiper.instance.getMinVersion()).isEqualTo(new CassandraVersion(version));
    }

    // Select all

    @Test
    public void testSelectAll()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("*/*", filter.toString());
            assertEquals("*", filter.toCQLString(Redaction.NONE));
            assertEquals("*", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, true, filter, v1, v2, s1, s2);
            assertCellFetchedQueried(true, true, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(true, true, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.all(metadata));
        check.accept(ColumnFilter.allRegularColumnsBuilder(metadata, false).build());
        check.accept(ColumnFilter.allRegularColumnsBuilder(metadata, true).build());
    }

    // Selections

    @Test
    public void testSelectNothing()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[]", filter.toString());
            assertEquals("*", filter.toCQLString(Redaction.REDACT));
            assertEquals("*", filter.toCQLString(Redaction.NONE));
            assertFetchedQueried(false, false, filter, v1, v2, s1, s2);
            assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.NONE));
        check.accept(ColumnFilter.selectionBuilder().build());
    }

    @Test
    public void testSelectSimpleColumn()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[v1]", filter.toString());
            assertEquals("v1", filter.toCQLString(Redaction.REDACT));
            assertEquals("v1", filter.toCQLString(Redaction.NONE));
            assertFetchedQueried(true, true, filter, v1);
            assertFetchedQueried(false, false, filter, v2, s1, s2);
            assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.builder().add(v1).build()));
        check.accept(ColumnFilter.selectionBuilder().add(v1).build());
    }

    @Test
    public void testSelectEscapedColumn()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[Escaped Name]", filter.toString());
            assertEquals("\"Escaped Name\"", filter.toCQLString(Redaction.NONE));
            assertEquals("\"Escaped Name\"", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, true, filter, escaped);
            assertFetchedQueried(false, false, filter, v2, s1, s2);
            assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.builder().add(escaped).build()));
        check.accept(ColumnFilter.selectionBuilder().add(escaped).build());
    }

    @Test
    public void testSelectComplexColumn()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[v2]", filter.toString());
            assertEquals("v2", filter.toCQLString(Redaction.NONE));
            assertEquals("v2", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, true, filter, v2);
            assertFetchedQueried(false, false, filter, v1, s1, s2);
            assertCellFetchedQueried(true, true, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.builder().add(v2).build()));
        check.accept(ColumnFilter.selectionBuilder().add(v2).build());
    }

    @Test
    public void testSelectStaticColumn()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[s1]", filter.toString());
            assertEquals("s1", filter.toCQLString(Redaction.NONE));
            assertEquals("s1", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, true, filter, s1);
            assertFetchedQueried(false, false, filter, v1, v2, s2);
            assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.builder().add(s1).build()));
        check.accept(ColumnFilter.selectionBuilder().add(s1).build());
    }

    @Test
    public void testSelectStaticComplexColumn()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[s2]", filter.toString());
            assertEquals("s2", filter.toCQLString(Redaction.NONE));
            assertEquals("s2", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, true, filter, s2);
            assertFetchedQueried(false, false, filter, v1, v2, s1);
            assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(true, true, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.builder().add(s2).build()));
        check.accept(ColumnFilter.selectionBuilder().add(s2).build());
    }

    @Test
    public void testSelectColumns()
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("[s1, s2, v1, v2]", filter.toString());
            assertEquals("s1, s2, v1, v2", filter.toCQLString(Redaction.NONE));
            assertEquals("s1, s2, v1, v2", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, true, filter, v1, v2, s1, s2);
            assertCellFetchedQueried(true, true, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(true, true, filter, s2, path0, path1, path2, path3, path4);
        };

        check.accept(ColumnFilter.selection(RegularAndStaticColumns.builder().add(v1).add(v2).add(s1).add(s2).build()));
        check.accept(ColumnFilter.selectionBuilder().add(v1).add(v2).add(s1).add(s2).build());
    }

    @Test
    public void testSelectIndividualCells()
    {
        ColumnFilter filter = ColumnFilter.selectionBuilder().select(v2, path1).select(v2, path3).build();
        testRoundTrips(filter);
        assertEquals("[v2[1], v2[3]]", filter.toString());
        assertEquals("v2[1], v2[3]", filter.toCQLString(Redaction.NONE));
        assertEquals("v2[?], v2[?]", filter.toCQLString(Redaction.REDACT));
        assertFetchedQueried(true, true, filter, v2);
        assertFetchedQueried(false, false, filter, v1, s1, s2);
        assertCellFetchedQueried(true, true, filter, v2, path1, path3);
        assertCellFetchedQueried(false, false, filter, v2, path0, path2, path4);
        assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
    }

    @Test
    public void testSelectIndividualCellsFromStatic()
    {
        ColumnFilter filter = ColumnFilter.selectionBuilder().select(s2, path1).select(s2, path3).build();
        testRoundTrips(filter);
        assertEquals("[s2[1], s2[3]]", filter.toString());
        assertEquals("s2[1], s2[3]", filter.toCQLString(Redaction.NONE));
        assertEquals("s2[?], s2[?]", filter.toCQLString(Redaction.REDACT));
        assertFetchedQueried(true, true, filter, s2);
        assertFetchedQueried(false, false, filter, v1, v2, s1);
        assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
        assertCellFetchedQueried(true, true, filter, s2, path1, path3);
        assertCellFetchedQueried(false, false, filter, s2, path0, path2, path4);
    }

    @Test
    public void testSelectCellSlice()
    {
        ColumnFilter filter = ColumnFilter.selectionBuilder().slice(v2, path1, path3).build();
        testRoundTrips(filter);
        assertEquals("[v2[1:3]]", filter.toString());
        assertEquals("v2[1:3]", filter.toCQLString(Redaction.NONE));
        assertEquals("v2[?:?]", filter.toCQLString(Redaction.REDACT));
        assertFetchedQueried(true, true, filter, v2);
        assertFetchedQueried(false, false, filter, v1, s1, s2);
        assertCellFetchedQueried(true, true, filter, v2, path1, path2, path3);
        assertCellFetchedQueried(false, false, filter, v2, path0, path4);
        assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
    }

    @Test
    public void testSelectCellSliceFromStatic()
    {
        ColumnFilter filter = ColumnFilter.selectionBuilder().slice(s2, path1, path3).build();
        testRoundTrips(filter);
        assertEquals("[s2[1:3]]", filter.toString());
        assertEquals("s2[1:3]", filter.toCQLString(Redaction.NONE));
        assertEquals("s2[?:?]", filter.toCQLString(Redaction.REDACT));
        assertFetchedQueried(true, true, filter, s2);
        assertFetchedQueried(false, false, filter, v1, v2, s1);
        assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
        assertCellFetchedQueried(true, true, filter, s2, path1, path2, path3);
        assertCellFetchedQueried(false, false, filter, s2, path0, path4);
    }

    @Test
    public void testSelectColumnsWithCellsAndSlices()
    {
        ColumnFilter filter = ColumnFilter.selectionBuilder()
                                          .add(v1)
                                          .add(s1)
                                          .slice(v2, path0, path2)
                                          .select(v2, path4)
                                          .select(s2, path0)
                                          .slice(s2, path2, path4)
                                          .build();
        testRoundTrips(filter);
        assertEquals("[s1, s2[0], s2[2:4], v1, v2[0:2], v2[4]]", filter.toString());
        assertEquals("s1, s2[0], s2[2:4], v1, v2[0:2], v2[4]", filter.toCQLString(Redaction.NONE));
        assertEquals("s1, s2[?], s2[?:?], v1, v2[?:?], v2[?]", filter.toCQLString(Redaction.REDACT));
        assertFetchedQueried(true, true, filter, v1, v2, s1, s2);
        assertCellFetchedQueried(true, true, filter, v2, path0, path1, path2, path4);
        assertCellFetchedQueried(false, false, filter, v2, path3);
        assertCellFetchedQueried(true, true, filter, s2, path0, path2, path3, path4);
        assertCellFetchedQueried(false, false, filter, s2, path1);
    }

    // select with metadata

    @Test
    public void testSelectSimpleColumnWithMetadata()
    {
        testSelectSimpleColumnWithMetadata(false);
    }

    @Test
    public void testSelectSimpleColumnWithMetadataAndReturnStaticContentOnPartitionWithNoRows()
    {
        testSelectSimpleColumnWithMetadata(true);
    }

    private void testSelectSimpleColumnWithMetadata(boolean returnStaticContentOnPartitionWithNoRows)
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertFetchedQueried(true, true, filter, v1);
            if (returnStaticContentOnPartitionWithNoRows)
        {
                assertEquals("*/[v1]", filter.toString());
                assertEquals("v1", filter.toCQLString(Redaction.NONE));
                assertEquals("v1", filter.toCQLString(Redaction.REDACT));
                assertFetchedQueried(true, false, filter, s1, s2, v2);
                assertCellFetchedQueried(true, false, filter, v2, path0, path1, path2, path3, path4);
                assertCellFetchedQueried(true, false, filter, s2, path0, path1, path2, path3, path4);
            }
            else
            {
                assertEquals("<all regulars>/[v1]", filter.toString());
                assertEquals("v1", filter.toCQLString(Redaction.NONE));
                assertEquals("v1", filter.toCQLString(Redaction.REDACT));
                assertFetchedQueried(true, false, filter, v2);
                assertFetchedQueried(false, false, filter, s1, s2);
                assertCellFetchedQueried(true, false, filter, v2, path0, path1, path2, path3, path4);
                assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
            }
        };

        check.accept(ColumnFilter.selection(metadata, RegularAndStaticColumns.builder().add(v1).build(), returnStaticContentOnPartitionWithNoRows));
        check.accept(ColumnFilter.allRegularColumnsBuilder(metadata, returnStaticContentOnPartitionWithNoRows).add(v1).build());
    }

    @Test
    public void testSelectStaticColumnWithMetadata()
    {
        testSelectStaticColumnWithMetadata(false);
    }

    @Test
    public void testSelectStaticColumnWithMetadataAndReturnStaticContentOnPartitionWithNoRows()
    {
        testSelectStaticColumnWithMetadata(true);
    }

    private void testSelectStaticColumnWithMetadata(boolean returnStaticContentOnPartitionWithNoRows)
    {
        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertFetchedQueried(true, true, filter, s1);
            if (returnStaticContentOnPartitionWithNoRows)
        {
                assertEquals("*/[s1]", filter.toString());
                assertEquals("s1", filter.toCQLString(Redaction.NONE));
                assertEquals("s1", filter.toCQLString(Redaction.REDACT));
                assertFetchedQueried(true, false, filter, v1, v2, s2);
                assertCellFetchedQueried(true, false, filter, v2, path0, path1, path2, path3, path4);
                assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
            }
            else
            {
                assertEquals("<all regulars>+[s1]/[s1]", filter.toString());
                assertEquals("s1", filter.toCQLString(Redaction.NONE));
                assertEquals("s1", filter.toCQLString(Redaction.REDACT));
                assertFetchedQueried(true, false, filter, v1, v2);
                assertFetchedQueried(false, false, filter, s2);
                assertCellFetchedQueried(true, false, filter, v2, path0, path1, path2, path3, path4);
                assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
            }
        };

        check.accept(ColumnFilter.selection(metadata, RegularAndStaticColumns.builder().add(s1).build(), returnStaticContentOnPartitionWithNoRows));
        check.accept(ColumnFilter.allRegularColumnsBuilder(metadata, returnStaticContentOnPartitionWithNoRows).add(s1).build());
    }

    @Test
    public void testSelectCellWithMetadata()
    {
        testSelectCellWithMetadata(false);
    }

    @Test
    public void testSelectCellWithMetadataAndReturnStaticContentOnPartitionWithNoRows()
    {
        testSelectCellWithMetadata(true);
    }

    private void testSelectCellWithMetadata(boolean returnStaticContentOnPartitionWithNoRows)
    {
        ColumnFilter filter = ColumnFilter.allRegularColumnsBuilder(metadata, returnStaticContentOnPartitionWithNoRows)
                                          .select(v2, path1)
                                          .build();
        testRoundTrips(filter);
        assertFetchedQueried(true, true, filter, v2);
        if (returnStaticContentOnPartitionWithNoRows)
        {
            assertEquals("*/[v2[1]]", filter.toString());
            assertEquals("v2[1]", filter.toCQLString(Redaction.NONE));
            assertEquals("v2[?]", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, false, filter, s1, s2, v1);
            assertCellFetchedQueried(true, true, filter, v2, path1);
            assertCellFetchedQueried(true, false, filter, v2, path0, path2, path3, path4);
            assertCellFetchedQueried(true, false, filter, s2, path0, path1, path2, path3, path4);
        }
        else
        {
            assertEquals("<all regulars>/[v2[1]]", filter.toString());
            assertEquals("v2[1]", filter.toCQLString(Redaction.NONE));
            assertEquals("v2[?]", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, false, filter, v1);
            assertFetchedQueried(false, false, filter, s1, s2);
            assertCellFetchedQueried(true, true, filter, v2, path1);
            assertCellFetchedQueried(true, false, filter, v2, path0, path2, path3, path4);
            assertCellFetchedQueried(false, false, filter, s2, path0, path1, path2, path3, path4);
        }
    }

    @Test
    public void testSelectStaticColumnCellWithMetadata()
    {
        testSelectStaticColumnCellWithMetadata(false);
    }

    @Test
    public void testSelectStaticColumnCellWithMetadataAndReturnStaticContentOnPartitionWithNoRows()
    {
        testSelectStaticColumnCellWithMetadata(true);
    }

    private void testSelectStaticColumnCellWithMetadata(boolean returnStaticContentOnPartitionWithNoRows)
    {
        ColumnFilter filter = ColumnFilter.allRegularColumnsBuilder(metadata, returnStaticContentOnPartitionWithNoRows)
                                          .select(s2, path1)
                                          .build();
        testRoundTrips(filter);
        assertFetchedQueried(true, true, filter, s2);
        if (returnStaticContentOnPartitionWithNoRows)
        {
            assertEquals("*/[s2[1]]", filter.toString());
            assertEquals("s2[1]", filter.toCQLString(Redaction.NONE));
            assertEquals("s2[?]", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, false, filter, v1, v2, s1);
            assertCellFetchedQueried(true, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(true, true, filter, s2, path1);
            assertCellFetchedQueried(true, false, filter, s2, path0, path2, path3, path4);
        }
        else
        {
            assertEquals("<all regulars>+[s2[1]]/[s2[1]]", filter.toString());
            assertEquals("s2[1]", filter.toCQLString(Redaction.NONE));
            assertEquals("s2[?]", filter.toCQLString(Redaction.REDACT));
            assertFetchedQueried(true, false, filter, v1, v2);
            assertFetchedQueried(false, false, filter, s1);
            assertCellFetchedQueried(false, false, filter, v2, path0, path1, path2, path3, path4);
            assertCellFetchedQueried(true, true, filter, s2, path1);
            assertCellFetchedQueried(false, false, filter, s2, path0, path2, path3, path4);
        }
    }

    /**
     * While any node may still be on a version lower than 5.0, the coordinator must not use the narrow
     * "all regulars + queried statics" fetch strategy, because a pre-5.0 replica deserializes it as a wildcard that
     * fetches all statics, which then mismatches the serialization header. See CNDB-19930.
     */
    @Test
    public void testSelectStaticColumnWithMetadataWhenUpgradingFromPre50()
    {
        setMinVersion("4.0");

        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("*/[s1]", filter.toString());
            assertFetchedQueried(true, true, filter, s1);
            assertFetchedQueried(true, false, filter, v1, v2, s2);
        };

        check.accept(ColumnFilter.selection(metadata, RegularAndStaticColumns.builder().add(s1).build(), false));
        check.accept(ColumnFilter.allRegularColumnsBuilder(metadata, false).add(s1).build());
    }

    @Test
    public void testSelectSimpleColumnWithMetadataWhenUpgradingFromPre50()
    {
        setMinVersion("4.0");

        Consumer<ColumnFilter> check = filter -> {
            testRoundTrips(filter);
            assertEquals("*/[v1]", filter.toString());
            assertFetchedQueried(true, true, filter, v1);
            assertFetchedQueried(true, false, filter, s1, s2, v2);
        };

        check.accept(ColumnFilter.selection(metadata, RegularAndStaticColumns.builder().add(v1).build(), false));
        check.accept(ColumnFilter.allRegularColumnsBuilder(metadata, false).add(v1).build());
    }

    @Test
    public void testSelectUsesNarrowStrategyOnceUpgradeCompletes()
    {
        setMinVersion("4.0");
        assertEquals("*/[s1]", ColumnFilter.selection(metadata, RegularAndStaticColumns.builder().add(s1).build(), false).toString());

        setMinVersion("5.0");
        assertEquals("<all regulars>+[s1]/[s1]", ColumnFilter.selection(metadata, RegularAndStaticColumns.builder().add(s1).build(), false).toString());
    }

    /**
     * The pre-4.0 layouts of the DSE 6 compatibility mode. The header has no FETCH_ALL_STATICS bit (0x08), which 4.0
     * added: in those dialects fetching all regular columns fetches all static columns too, so at version 10 (Cassandra
     * 3.0.0 to 3.0.13), where the fetched columns are not sent either, the receiver fetches all of the table's. At
     * version 11 the filter fetches the columns it lists.
     */
    @Test
    public void pre40Layouts() throws IOException
    {
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            checkPre40Layouts();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /**
     * CNDB-19930 with DSE 6 peers: every DSE 6 node gossips a 4.0.0 release (DSE 6.8.65 gossips 4.0.0.6865), so while
     * one is in the cluster a coordinator outside the DSE 6 modes that selects some of the static columns fetches all
     * the columns. In the DSE 6 modes a coordinator builds the filters DSE coordinators send, whatever the releases:
     * DSE 6.8 and 6.9 replicas read the static columns that a filter fetching every column doesn't query from memtables
     * only, so a read that returns static content queries every static column, and another fetches only the queried
     * static columns. Their bytes at version 11, the dialect of DSE 6 peers, are those of the Cassandra 3.0.14 layout:
     * the header, the fetched columns, the queried columns. Each group of columns is the statics, then the regulars,
     * each a count (an unsigned vint; with no synthetic column the packed count of this software is the 3.0.14 count)
     * followed by the names (each its length as an unsigned vint, then its UTF-8 bytes), simple columns before complex
     * ones, then by name. Read back at version 11 the bytes give filters that fetch and query the same columns. With
     * the mode off version 11 keeps the 4.0 layout, the FETCH_ALL_STATICS bit included.
     */
    @Test
    public void pre40LayoutOfAStaticSelectionWithDse6Peers() throws IOException
    {
        setMinVersion("4.0.0.6865");
        RegularAndStaticColumns queried = RegularAndStaticColumns.builder().add(s1).build();
        assertThat(DseCompat.enabled()).isFalse();
        ColumnFilter modeOff = ColumnFilter.selection(metadata, queried, false);
        assertEquals("*/[s1]", modeOff.toString());
        assertThat(serialize(modeOff, MessagingService.VERSION_3014))
        .isEqualTo(serialize(modeOff, MessagingService.VERSION_40));
        assertThat(serialize(modeOff, MessagingService.VERSION_3014)[0]).isEqualTo((byte) 0x0b);
        // a read that returns static content keeps the queried columns
        ColumnFilter staticContentModeOff = ColumnFilter.selection(metadata, RegularAndStaticColumns.of(v1), true);
        assertEquals("*/[v1]", staticContentModeOff.toString());
        assertThat(serialize(staticContentModeOff, MessagingService.VERSION_3014))
        .isEqualTo(serialize(staticContentModeOff, MessagingService.VERSION_40));
        assertThat(serialize(staticContentModeOff, MessagingService.VERSION_3014)[0]).isEqualTo((byte) 0x0b);

        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            // FETCH_ALL_REGULARS (0x01) | HAS_QUERIED (0x02), no FETCH_ALL_STATICS (0x08)
            byte[] queriedStatics = Hex.hexToBytes("03" +
                                                   "01" + "027331" +                      // fetched statics: s1
                                                   // fetched regulars: "Escaped Name",
                                                   "03" + "0c45736361706564204e616d65" +
                                                   // v1, then v2 (complex, after the simple)
                                                   "027631" + "027632" +
                                                   "01" + "027331" +                      // queried statics: s1
                                                   "00");                                 // queried regulars: none
            byte[] allStatics = Hex.hexToBytes("03" +
                                               "02" + "027331" + "027332" +               // fetched statics: s1, s2
                                               "03" + "0c45736361706564204e616d65" +      // fetched regulars
                                               "027631" + "027632" +
                                               "02" + "027331" + "027332" +               // queried statics: s1, s2
                                               "01" + "027631");                          // queried regulars: v1
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                // a read that doesn't return static content
                for (ColumnFilter filter : new ColumnFilter[]{
                    ColumnFilter.selection(metadata, queried, false),
                    ColumnFilter.allRegularColumnsBuilder(metadata, false).add(s1).build() })
                {
                    assertEquals("<all regulars>+[s1]/[s1]", filter.toString());
                    assertThat(serialize(filter, MessagingService.VERSION_3014)).isEqualTo(queriedStatics);
                    assertThat(deserialize(queriedStatics, MessagingService.VERSION_3014)).isEqualTo(filter);
                }

                // a read that returns static content
                for (ColumnFilter filter : new ColumnFilter[]{
                    ColumnFilter.selection(metadata, RegularAndStaticColumns.of(v1), true),
                    ColumnFilter.allRegularColumnsBuilder(metadata, true).add(v1).build() })
                {
                    assertFetchedQueried(true, true, filter, v1, s1, s2);
                    assertFetchedQueried(true, false, filter, v2, escaped);
                    assertThat(serialize(filter, MessagingService.VERSION_3014)).isEqualTo(allStatics);
                    ColumnFilter received = deserialize(allStatics, MessagingService.VERSION_3014);
                    assertFetchedQueried(true, true, received, v1, s1, s2);
                    assertFetchedQueried(true, false, received, v2, escaped);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /**
     * In DSE_5_1, with every node on this software, a selection of some of the static columns is sent at version 11
     * listing every static column in its fetched columns: a DSE 5.1 replica (a node rolled back) reads every static
     * column of a filter fetching all regular columns (Cassandra 3.11's ColumnFilter.fetches), and fails to serialize
     * a static row holding a column the fetched columns leave out.
     */
    @Test
    public void aStaticSelectionSentToDse51ListsEveryStaticColumn() throws IOException
    {
        setMinVersion("5.0");
        RegularAndStaticColumns queried = RegularAndStaticColumns.builder().add(s1).add(v1).build();
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try
        {
            ColumnFilter filter = ColumnFilter.selection(metadata, queried, false);
            // FETCH_ALL_REGULARS (0x01) | HAS_QUERIED (0x02), the fetched columns, the queried columns
            assertThat(serialize(filter, MessagingService.VERSION_3014))
            .isEqualTo(bytes(0x03, metadata.regularAndStaticColumns(), queried));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /**
     * With the mode off versions 10 (the DSE to CC migration path) and 11 have the 4.0 layout, FETCH_ALL_STATICS bit
     * and fetched columns included.
     */
    @Test
    public void pre40LayoutsAreUnchangedWithTheModeOff() throws IOException
    {
        assertThat(DseCompat.enabled()).isFalse();
        ColumnFilter wildcard = ColumnFilter.all(metadata);
        ColumnFilter allStatics = ColumnFilter.allRegularColumnsBuilder(metadata, true).add(v1).build();
        ColumnFilter queriedStatics = ColumnFilter.allRegularColumnsBuilder(metadata, false).add(v1).build();
        for (int version : new int[]{ MessagingService.VERSION_30, MessagingService.VERSION_3014 })
        {
            for (ColumnFilter filter : new ColumnFilter[]{ wildcard, allStatics, queriedStatics })
            {
                assertThat(serialize(filter, version)).isEqualTo(serialize(filter, MessagingService.VERSION_40));
                assertThat(deserialize(serialize(filter, version), version)).isEqualTo(filter);
            }
        }
        // the FETCH_ALL_STATICS bit (0x08) stays on the wire at 11
        assertThat(serialize(wildcard, MessagingService.VERSION_3014)[0]).isEqualTo((byte) 0x09);
    }

    private void checkPre40Layouts() throws IOException
    {
        ColumnFilter wildcard = ColumnFilter.all(metadata);
        ColumnFilter allStatics = ColumnFilter.allRegularColumnsBuilder(metadata, true).add(v1).build();
        ColumnFilter queriedStatics = ColumnFilter.allRegularColumnsBuilder(metadata, false).add(v1).build();
        RegularAndStaticColumns queried = RegularAndStaticColumns.of(v1);
        // in the mode a selection that returns static content queries every static column, as DSE coordinators do
        RegularAndStaticColumns queriedWithStatics = RegularAndStaticColumns.builder().add(s1).add(s2).add(v1).build();
        assertThat(allStatics.queriedColumns()).isEqualTo(queriedWithStatics);
        assertThat(queriedStatics.queriedColumns()).isEqualTo(queried);

        // wildcard: header only at 10, header and fetched columns from 11, FETCH_ALL_STATICS from 4.0
        assertThat(serialize(wildcard, MessagingService.VERSION_30)).isEqualTo(new byte[]{ 0x01 });
        assertThat(serialize(wildcard, MessagingService.VERSION_3014))
        .isEqualTo(bytes(0x01, metadata.regularAndStaticColumns()));
        assertThat(serialize(wildcard, MessagingService.VERSION_40))
        .isEqualTo(bytes(0x09, metadata.regularAndStaticColumns()));

        // a selection that fetches every column: FETCH_ALL_REGULARS and HAS_QUERIED, never FETCH_ALL_STATICS below 4.0
        assertThat(serialize(allStatics, MessagingService.VERSION_30)).isEqualTo(bytes(0x03, queriedWithStatics));
        assertThat(serialize(allStatics, MessagingService.VERSION_3014))
        .isEqualTo(bytes(0x03, allStatics.fetchedColumns(), queriedWithStatics));
        assertThat(serialize(allStatics, MessagingService.VERSION_40))
        .isEqualTo(bytes(0x0B, allStatics.fetchedColumns(), queriedWithStatics));
        assertThat(serialize(queriedStatics, MessagingService.VERSION_3014))
        .isEqualTo(bytes(0x03, queriedStatics.fetchedColumns(), queried));

        for (ColumnFilter filter : new ColumnFilter[]{ allStatics, queriedStatics })
        {
            // whichever statics the sender fetched, at 10 a filter that fetches all regulars fetches every column
            ColumnFilter received = deserialize(serialize(filter, MessagingService.VERSION_30),
                                                MessagingService.VERSION_30);
            assertThat(received.fetchesAllColumns(true)).isTrue();
            assertThat(received.fetchesAllColumns(false)).isTrue();
            assertThat(received.queriedColumns()).isEqualTo(filter.queriedColumns());
            assertThat(received.fetchedColumns()).isEqualTo(metadata.regularAndStaticColumns());
            assertFetchedQueried(true, false, received, v2, escaped);
            assertFetchedQueried(true, filter == allStatics, received, s1, s2);
            assertFetchedQueried(true, true, received, v1);

            // at 11 the sender lists the columns it fetches
            ColumnFilter at11 = deserialize(serialize(filter, MessagingService.VERSION_3014),
                                            MessagingService.VERSION_3014);
            assertThat(at11.fetchedColumns()).isEqualTo(filter.fetchedColumns());
            assertThat(at11.queriedColumns()).isEqualTo(filter.queriedColumns());
        }
        for (int version : new int[]{ MessagingService.VERSION_30, MessagingService.VERSION_3014 })
            assertThat(deserialize(serialize(wildcard, version), version)).isEqualTo(wildcard);
        // from 4.0 the sender's choice is kept
        ColumnFilter received = deserialize(serialize(queriedStatics, MessagingService.VERSION_40),
                                            MessagingService.VERSION_40);
        assertThat(received.fetchesAllColumns(true)).isFalse();
    }

    private static byte[] bytes(int header, RegularAndStaticColumns... columns) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(header);
            for (RegularAndStaticColumns c : columns)
            {
                Columns.serializer.serialize(c.statics, out);
                Columns.serializer.serialize(c.regulars, out);
            }
            return out.toByteArray();
        }
    }

    private static byte[] serialize(ColumnFilter filter, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(filter, out, version);
            byte[] bytes = out.toByteArray();
            assertEquals(serializer.serializedSize(filter, version), bytes.length);
            return bytes;
        }
    }

    private ColumnFilter deserialize(byte[] bytes, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            ColumnFilter filter = serializer.deserialize(in, version, metadata);
            assertEquals(0, in.available());
            return filter;
        }
    }

    private void testRoundTrips(ColumnFilter cf)
    {
        testRoundTrip(cf, MessagingService.VERSION_40);
    }

    private void testRoundTrip(ColumnFilter columnFilter, int version)
    {
        try
        {
            DataOutputBuffer output = new DataOutputBuffer();
            serializer.serialize(columnFilter, output, version);
            Assert.assertEquals(serializer.serializedSize(columnFilter, version), output.position());
            DataInputPlus input = new DataInputBuffer(output.buffer(), false);
            ColumnFilter deserialized = serializer.deserialize(input, version, metadata);

            Assert.assertEquals(deserialized, columnFilter);
        }
        catch (IOException e)
        {
            throw Throwables.cleaned(e);
        }
    }


    private static void assertFetchedQueried(boolean expectedFetched,
                                             boolean expectedQueried,
                                             ColumnFilter filter,
                                             ColumnMetadata... columns)
    {
        for (ColumnMetadata column : columns)
        {
            assertEquals(String.format("Expected fetches(%s) to be %s", column, expectedFetched),
                         expectedFetched, filter.fetches(column));
            if (expectedFetched)
                assertEquals(String.format("Expected fetchedColumnIsQueried(%s) to be %s", column, expectedQueried),
                             expectedQueried, filter.fetchedColumnIsQueried(column));
        }
    }

    private static void assertCellFetchedQueried(boolean expectedFetched,
                                                 boolean expectedQueried,
                                                 ColumnFilter filter,
                                                 ColumnMetadata column,
                                                 CellPath... paths)
    {
        ColumnFilter.Tester tester = filter.newTester(column);

        for (CellPath path : paths)
        {
            int p = ByteBufferUtil.toInt(path.get(0));
            if (expectedFetched)
                assertEquals(String.format("Expected fetchedCellIsQueried(%s:%s) to be %s", column, p, expectedQueried),
                             expectedQueried, filter.fetchedCellIsQueried(column, path));

            if (tester != null)
            {
                assertEquals(String.format("Expected tester.fetches(%s:%s) to be %s", column, p, expectedFetched),
                             expectedFetched, tester.fetches(path));
                if (expectedFetched)
                    assertEquals(String.format("Expected tester.fetchedCellIsQueried(%s:%s) to be %s", column, p, expectedQueried),
                                 expectedQueried, tester.fetchedCellIsQueried(path));
            }
        }
    }
}
