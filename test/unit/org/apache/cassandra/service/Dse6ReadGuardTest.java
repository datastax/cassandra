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

package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.OptimizerOptions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SimpleSnitch;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseCompatRefusalsCounters;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The never-send guard of the DSE 6 compatibility mode: a read that only
 * this software can serve is refused at the coordinator while the mode is on, counted in {@code compatstatus}, and
 * untouched when the mode is off.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6ReadGuardTest extends CQLTester
{
    private static final String OPTIMIZED_READ = "SELECT k FROM %s WHERE v = 'one' WITH optimizer_options = {'query_optimization_level': '0'}";

    private static final String REFUSED = "storage_compatibility_mode DSE_6_8 refuses read with ";
    private static final String REFUSAL_SUFFIX = ": it is not available while the upgrade from DSE is in progress";

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DseCompatRefusalsCounters.clear();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DseCompatRefusalsCounters.clear();
    }

    @Test
    public void classifiesReadFeatures() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, vec vector<float, 2>, m map<text, int>, PRIMARY KEY (k, c))");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata v = column(metadata, "v");
        ColumnMetadata vec = column(metadata, "vec");
        ByteBuffer text = UTF8Type.instance.decompose("x");
        ByteBuffer point = VectorType.getInstance(FloatType.instance, 2).decompose(Arrays.asList(1.0f, 2.0f));

        assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, RowFilter.none())));
        assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, filter(v, Operator.EQ, text))));
        assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, filter(v, Operator.LIKE, text))));
        for (Operator operator : new Operator[]{ Operator.LIKE_PREFIX, Operator.LIKE_SUFFIX, Operator.LIKE_CONTAINS })
            assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, filter(v, operator, text))));
        ReadCommand likeMatches = read(metadata, filter(v, Operator.LIKE_MATCHES, text));
        assertEquals(DseReadGuard.LIKE_PATTERN, DseReadGuard.unsupportedReadFeature(likeMatches));
        // IN in the row filter is refused in DSE 5.1 mode only (refusesFilteredInOnlyInDse51Mode)
        ReadCommand in = read(metadata, filter(v, Operator.IN, text));
        assertNull(DseReadGuard.unsupportedReadFeature(in));
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertNull(DseReadGuard.unsupportedReadFeature(in));
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertEquals(DseReadGuard.FILTERED_IN, DseReadGuard.unsupportedReadFeature(in));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        }

        assertEquals("the " + Operator.NOT_IN + " operator", DseReadGuard.unsupportedReadFeature(read(metadata, filter(v, Operator.NOT_IN, text))));
        assertEquals("the " + Operator.ANN + " operator", DseReadGuard.unsupportedReadFeature(read(metadata, filter(vec, Operator.ANN, text))));
        assertEquals("the " + Operator.ANALYZER_MATCHES + " operator", DseReadGuard.unsupportedReadFeature(read(metadata, filter(v, Operator.ANALYZER_MATCHES, text))));

        RowFilter.Builder ann = RowFilter.builder(false);
        ann.addANNExpression(vec, text, ANNOptions.NONE);
        assertEquals("the " + Operator.ANN + " operator", DseReadGuard.unsupportedReadFeature(read(metadata, ann.build())));

        // a geo-distance search is expression kind 100, the first kind Cassandra 3.0 does not define
        RowFilter.Builder geo = RowFilter.builder(false);
        geo.addGeoDistanceExpression(vec, point, Operator.LT, FloatType.instance.decompose(1000.0f));
        RowFilter geoFilter = geo.build();
        assertEquals(DseReadGuard.FIRST_DS_ONLY_EXPRESSION_KIND, geoFilter.expressions().get(0).kindCode());
        assertEquals("a row-filter expression of kind 100", DseReadGuard.unsupportedReadFeature(read(metadata, geoFilter)));

        // a user-defined expression is a class of this node that a DSE 6 replica cannot load
        RowFilter.Builder user = RowFilter.builder(false);
        user.addUserExpression(new TestUserExpression(v, text));
        assertEquals("a user-defined row-filter expression", DseReadGuard.unsupportedReadFeature(read(metadata, user.build())));

        // a map entry is compared with = only in Cassandra 3.0 and DSE (kind 1, MAP_EQUALITY)
        ColumnMetadata m = column(metadata, "m");
        ByteBuffer one = Int32Type.instance.decompose(1);
        for (Operator operator : new Operator[]{ Operator.NEQ, Operator.GT, Operator.GTE, Operator.LT, Operator.LTE })
        {
            RowFilter.Builder mapComparison = RowFilter.builder(false);
            mapComparison.addMapComparison(m, text, operator, one);
            assertEquals("a map entry compared with " + operator, DseReadGuard.unsupportedReadFeature(read(metadata, mapComparison.build())));
        }
        RowFilter.Builder mapEquality = RowFilter.builder(false);
        mapEquality.addMapComparison(m, text, Operator.EQ, one);
        assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, mapEquality.build())));

        // every filtered read above CL ONE needs reconciliation: accepted, the flag is left out at the dialect
        RowFilter.Builder reconciled = RowFilter.builder(true);
        reconciled.add(v, Operator.EQ, text);
        assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, reconciled.build())));

        RowFilter disjunction = new RowFilter(new RowFilter.FilterElement(true, Collections.emptyList(), Collections.emptyList()), false, IndexHints.NONE, OptimizerOptions.NONE) {};
        assertEquals("a disjunction (OR) in the WHERE clause", DseReadGuard.unsupportedReadFeature(read(metadata, disjunction)));
        RowFilter.FilterElement nestedOr = new RowFilter.FilterElement(true, Collections.emptyList(), Collections.emptyList());
        RowFilter nestedDisjunction = new RowFilter(new RowFilter.FilterElement(false, Collections.emptyList(), Collections.singletonList(nestedOr)), false, IndexHints.NONE, OptimizerOptions.NONE) {};
        assertEquals("a disjunction (OR) in the WHERE clause", DseReadGuard.unsupportedReadFeature(read(metadata, nestedDisjunction)));
        // a nested conjunction has no OR, but the 3.0 layout cannot carry nesting either
        RowFilter.FilterElement nestedAnd = new RowFilter.FilterElement(false, filter(v, Operator.EQ, text).root().expressions(), Collections.emptyList());
        RowFilter nestedConjunction = new RowFilter(new RowFilter.FilterElement(false, Collections.emptyList(), Collections.singletonList(nestedAnd)), false, IndexHints.NONE, OptimizerOptions.NONE) {};
        assertEquals("a nested group of conditions in the WHERE clause", DseReadGuard.unsupportedReadFeature(read(metadata, nestedConjunction)));

        IndexMetadata indexMetadata = metadata.indexes.get(index).orElseThrow(AssertionError::new);
        RowFilter hinted = new RowFilter(filter(v, Operator.EQ, text).root(), false, IndexHints.create(Collections.singleton(indexMetadata), Collections.emptySet()), OptimizerOptions.NONE) {};
        assertEquals("an index hint", DseReadGuard.unsupportedReadFeature(read(metadata, hinted)));
        RowFilter excluded = new RowFilter(filter(v, Operator.EQ, text).root(), false, IndexHints.create(Collections.emptySet(), Collections.singleton(indexMetadata)), OptimizerOptions.NONE) {};
        assertEquals("an index hint", DseReadGuard.unsupportedReadFeature(read(metadata, excluded)));

        // the options of a WITH optimizer_options clause, one or several, are on the wire from VERSION_DS_20 only
        RowFilter optimized = new RowFilter(filter(v, Operator.EQ, text).root(), false, IndexHints.NONE, OptimizerOptions.create(0, null, null, null)) {};
        assertEquals("an SAI optimizer option", DseReadGuard.unsupportedReadFeature(read(metadata, optimized)));
        RowFilter optimizedMore = new RowFilter(filter(v, Operator.EQ, text).root(), false, IndexHints.NONE, OptimizerOptions.create(1, 3, true, null)) {};
        assertEquals("an SAI optimizer option", DseReadGuard.unsupportedReadFeature(read(metadata, optimizedMore)));
        OptimizerOptions sortOrderOnly = OptimizerOptions.create(null, null, null, OptimizerOptions.HybridSortOrder.SORT_THEN_FILTER);
        RowFilter sortOrdered = new RowFilter(filter(v, Operator.EQ, text).root(), false, IndexHints.NONE, sortOrderOnly) {};
        assertEquals("an SAI optimizer option", DseReadGuard.unsupportedReadFeature(read(metadata, sortOrdered)));
        // with an index hint as well, the hint is named first
        RowFilter hintedAndOptimized = new RowFilter(filter(v, Operator.EQ, text).root(), false,
                                                     IndexHints.create(Collections.singleton(indexMetadata), Collections.emptySet()),
                                                     OptimizerOptions.create(0, null, null, null)) {};
        assertEquals("an index hint", DseReadGuard.unsupportedReadFeature(read(metadata, hintedAndOptimized)));
        // no option given is NONE, for which the dialect writes nothing
        OptimizerOptions noOption = OptimizerOptions.create(null, null, null, null);
        assertSame(OptimizerOptions.NONE, noOption);
        RowFilter notOptimized = new RowFilter(filter(v, Operator.EQ, text).root(), false, IndexHints.NONE, noOption) {};
        assertNull(DseReadGuard.unsupportedReadFeature(read(metadata, notOptimized)));
    }

    @Test
    public void refusesOnlyInDse6Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ReadCommand notIn = read(metadata, filter(column(metadata, "v"), Operator.NOT_IN, UTF8Type.instance.decompose("x")));

        DseReadGuard.checkReadCommand(notIn); // NONE: nothing happens
        assertEquals(0, DseCompatRefusals.total());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        InvalidRequestException refused = assertThrows(InvalidRequestException.class, () -> DseReadGuard.checkReadCommand(notIn));
        assertEquals(REFUSED + "the " + Operator.NOT_IN + " operator" + REFUSAL_SUFFIX, refused.getMessage());
        assertEquals(1, DseCompatRefusals.count("read with the " + Operator.NOT_IN + " operator"));
        DseReadGuard.checkReadCommand(read(metadata, RowFilter.none())); // a plain read is fine
        assertEquals(1, DseCompatRefusals.total());
    }

    /**
     * In DSE 5.1 compatibility mode the same rules apply, DSE 5.1 speaking the same pre-4.0 layout: no ANN, no operator
     * above 14, no index hint, no disjunction, counted under the same reasons; filtered IN is refused in this mode only
     * ({@link #refusesFilteredInOnlyInDse51Mode}).
     */
    @Test
    public void refusesInDse51ModeNamingDse51() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, vec vector<float, 2>, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ByteBuffer text = UTF8Type.instance.decompose("x");
        ReadCommand notIn = read(metadata, filter(column(metadata, "v"), Operator.NOT_IN, text));
        RowFilter.Builder ann = RowFilter.builder(false);
        ann.addANNExpression(column(metadata, "vec"), text, ANNOptions.NONE);
        ReadCommand annRead = read(metadata, ann.build());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        String refusedIn51 = REFUSED.replace("DSE_6_8", "DSE_5_1");
        InvalidRequestException refused = assertThrows(InvalidRequestException.class,
                                                       () -> DseReadGuard.checkReadCommand(notIn));
        assertEquals(refusedIn51 + "the " + Operator.NOT_IN + " operator" + REFUSAL_SUFFIX, refused.getMessage());
        refused = assertThrows(InvalidRequestException.class,
                               () -> DseReadGuard.checkReadCommands(Arrays.asList(annRead)));
        assertEquals(refusedIn51 + "the " + Operator.ANN + " operator" + REFUSAL_SUFFIX, refused.getMessage());
        assertEquals(1, DseCompatRefusals.count("read with the " + Operator.NOT_IN + " operator"));
        assertEquals(1, DseCompatRefusals.count("read with the " + Operator.ANN + " operator"));
        DseReadGuard.checkReadCommand(read(metadata, RowFilter.none()));
        assertEquals(2, DseCompatRefusals.total());
    }

    @Test
    public void refusesDisjunctionsAndIndexHintsAtTheCoordinatorInDse51Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        String refusedIn51 = REFUSED.replace("DSE_6_8", "DSE_5_1");
        assertInvalidMessageNet(refusedIn51 + "a disjunction (OR) in the WHERE clause" + REFUSAL_SUFFIX,
                                "SELECT k FROM %s WHERE v = 'one' OR v = 'two' ALLOW FILTERING");
        assertInvalidMessageNet(refusedIn51 + "an index hint" + REFUSAL_SUFFIX,
                                "SELECT k FROM %s WHERE v = 'one' WITH included_indexes = {" + index + '}');
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one'"), row(1));
        assertEquals(2, DseCompatRefusals.total());
    }

    /**
     * A LIKE pattern with an inner wildcard, or with none, is sent as LIKE_MATCHES, which a DSE replica's row filter
     * matches as a substring of the pattern's internal form: refused in every DSE mode. A prefix, suffix or substring
     * match, escaped wildcards included, is read alike by both and is served.
     */
    @Test
    public void refusesLikePatternsOtherThanPrefixSuffixAndContains() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String[] values = { "axb", "a_b", "other", "za_bz", "zaxbz", "axxb" };
        for (int c = 0; c < values.length; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (1, ?, ?)", c, values[c]);
        // the pattern is bound: the query is a format string; '!' escapes the patterns with ESCAPE
        String[] refused = { "a_b", "a%b", "axb", "%a_b%", "a_b%", "%a%b" };
        String[] refusedEscaped = { "a!_b", "a!_b!%" };
        // with the mode off, the rows of each pattern
        assertLike("a_b", "axb", "a_b");
        assertLike("a%b", "axb", "a_b", "axxb");
        assertLike("axb", "axb");
        assertLike("%a_b%", "axb", "a_b", "za_bz", "zaxbz");
        assertLike("a_b%", "axb", "a_b");
        assertLike("%a%b", "axb", "a_b", "axxb");
        assertLikeEscaped("a!_b", "a_b");
        assertLikeEscaped("a!_b!%");

        int count = 0;
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                            StorageCompatibilityMode.DSE_6_9,
                                                                            StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            String message = REFUSED.replace("DSE_6_8", mode.name()) + DseReadGuard.LIKE_PATTERN + REFUSAL_SUFFIX;
            for (String pattern : refused)
            {
                assertInvalidMessageNet(message, "SELECT c FROM %s WHERE k = 1 AND v LIKE ?", pattern);
                assertInvalidMessageNet(message, "SELECT c FROM %s WHERE k = 1 AND v LIKE ? ALLOW FILTERING", pattern);
                count += 2;
            }
            for (String pattern : refusedEscaped)
            {
                assertInvalidMessageNet(message, "SELECT c FROM %s WHERE k = 1 AND v LIKE ? ESCAPE '!'", pattern);
                count++;
            }
            assertLike("a%", "axb", "a_b", "axxb");
            assertLike("%b", "axb", "a_b", "axxb");
            assertLike("%x%", "axb", "zaxbz", "axxb");
            assertLikeEscaped("a!_%", "a_b");
            assertLikeEscaped("%!_b", "a_b");
            assertLikeEscaped("%a!_b%", "a_b", "za_bz");
            assertEquals(count, DseCompatRefusals.count("read with " + DseReadGuard.LIKE_PATTERN));
        }
        assertEquals(count, DseCompatRefusals.total());
    }

    /** Asserts the values of v, in clustering order, in the rows of key 1 that match the LIKE pattern. */
    private void assertLike(String pattern, String... expected) throws Throwable
    {
        assertRowsNet(executeNet("SELECT v FROM %s WHERE k = 1 AND v LIKE ?", pattern), rowsOf(expected));
    }

    /** {@link #assertLike} for a pattern escaped with {@code '!'}. */
    private void assertLikeEscaped(String pattern, String... expected) throws Throwable
    {
        assertRowsNet(executeNet("SELECT v FROM %s WHERE k = 1 AND v LIKE ? ESCAPE '!'", pattern), rowsOf(expected));
    }

    private static Object[][] rowsOf(String... values)
    {
        Object[][] rows = new Object[values.length][];
        for (int i = 0; i < values.length; i++)
            rows[i] = row(values[i]);
        return rows;
    }

    /**
     * DSE 5.1 cannot evaluate IN in a row filter (its replica fails the read): in DSE 5.1 mode IN on a regular column,
     * on a partition key column or on a clustering column after an unrestricted one is refused; IN resolved by key
     * selection is served. DSE 6 evaluates it: served in DSE 6 mode.
     */
    @Test
    public void refusesFilteredInOnlyInDse51Mode() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, c1 int, c2 int, v int, PRIMARY KEY ((k1, k2), c1, c2))");
        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (1, 1, 1, 1, 6)");
        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (1, 1, 2, 2, 8)");
        String[] filtered = { "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND v IN (6, 7) ALLOW FILTERING",
                              "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND c2 IN (1, 3) ALLOW FILTERING",
                              "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND c1 > 0 AND c2 IN (1, 3) ALLOW FILTERING",
                              "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND (c2) IN ((1), (3)) ALLOW FILTERING",
                              "SELECT c1 FROM %s WHERE k2 IN (1, 3) AND c2 = 1 ALLOW FILTERING",
                              // several partitions, one read command each (StorageProxy.read of a group)
                              "SELECT c1 FROM %s WHERE k1 = 1 AND k2 IN (1, 3) AND v IN (6, 7) ALLOW FILTERING" };
        String[] selected = { "SELECT c1 FROM %s WHERE k1 = 1 AND k2 IN (1, 3) AND c1 = 1",
                              "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND c1 IN (1, 3)",
                              "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND c1 = 1 AND c2 IN (1, 3)" };
        // a control: a filtered EQ is served in every mode
        String filteredEq = "SELECT c1 FROM %s WHERE k1 = 1 AND k2 = 1 AND v = 6 ALLOW FILTERING";

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                            StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String query : filtered)
                assertRowsNet(executeNet(query), row(1));
            for (String query : selected)
                assertRowsNet(executeNet(query), row(1));
            assertRowsNet(executeNet(filteredEq), row(1));
        }
        assertEquals(0, DseCompatRefusals.total());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        String message = REFUSED.replace("DSE_6_8", "DSE_5_1") + DseReadGuard.FILTERED_IN + REFUSAL_SUFFIX;
        for (String query : filtered)
            assertInvalidMessageNet(message, query);
        for (String query : selected)
            assertRowsNet(executeNet(query), row(1));
        assertRowsNet(executeNet(filteredEq), row(1));
        assertEquals(filtered.length, DseCompatRefusals.count("read with " + DseReadGuard.FILTERED_IN));
        assertEquals(filtered.length, DseCompatRefusals.total());
    }

    /** The guard sits in StorageProxy.read, before the choice between a regular and a SERIAL (Paxos) read. */
    @Test
    public void refusesSinglePartitionReadsAtEveryConsistencyLevel() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ReadCommand notIn = read(metadata, filter(column(metadata, "v"), Operator.NOT_IN, UTF8Type.instance.decompose("x")));
        SinglePartitionReadCommand.Group group = SinglePartitionReadCommand.Group.one((SinglePartitionReadCommand) notIn);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL })
        {
            InvalidRequestException refused = assertThrows(cl.toString(), InvalidRequestException.class,
                                                           () -> StorageProxy.read(group, cl, ClientState.forInternalCalls(), Dispatcher.RequestTime.forImmediateExecution()));
            assertEquals(REFUSED + "the " + Operator.NOT_IN + " operator" + REFUSAL_SUFFIX, refused.getMessage());
        }
        assertEquals(3, DseCompatRefusals.count("read with the " + Operator.NOT_IN + " operator"));
    }

    @Test
    public void refusesAtTheCoordinator() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        // with the mode off the DS-only disjunction is served
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one' OR v = 'two' ALLOW FILTERING"), row(1));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        // a client read goes through the coordinator (StorageProxy), where the guard sits
        assertInvalidMessageNet(REFUSED + "a disjunction (OR) in the WHERE clause: it is not available",
                                "SELECT k FROM %s WHERE v = 'one' OR v = 'two' ALLOW FILTERING");
        // NOT IN is sent as NEQ expressions, which Cassandra 3.0 knows: it is not refused
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v NOT IN ('two') ALLOW FILTERING"), row(1));
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one' ALLOW FILTERING"), row(1));
        assertRowsNet(executeNet("SELECT v FROM %s WHERE k = 1"), row("one"));
        assertEquals(1, DseCompatRefusals.total());
    }

    @Test
    public void refusesMapEntryComparisonsAtTheCoordinator() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, int>)");
        execute("INSERT INTO %s (k, m) VALUES (1, {'a': 2})");
        assertRowsNet(executeNet("SELECT k FROM %s WHERE m['a'] > 1 ALLOW FILTERING"), row(1));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertInvalidMessageNet(REFUSED + "a map entry compared with >: it is not available",
                                "SELECT k FROM %s WHERE m['a'] > 1 ALLOW FILTERING");
        assertRowsNet(executeNet("SELECT k FROM %s WHERE m['a'] = 2 ALLOW FILTERING"), row(1));
        assertEquals(1, DseCompatRefusals.count("read with a map entry compared with >"));
    }

    @Test
    public void refusesIndexHintsAtTheCoordinator() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        String hinted = "SELECT k FROM %s WHERE v = 'one' WITH included_indexes = {" + index + '}';
        assertRowsNet(executeNet(hinted), row(1));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertInvalidMessageNet(REFUSED + "an index hint: it is not available", hinted);
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one'"), row(1));
        assertEquals(1, DseCompatRefusals.count("read with an index hint"));
    }

    /**
     * With no connection pool below {@code VERSION_DS_20}, as here, CNDB-19234's own check
     * ({@code OptimizerOptions.validate}, which {@code SelectStatement} runs before {@code StorageProxy}) lets the
     * clause through and the guard refuses it. With a connection pool to a DSE 6 peer, recorded at version 11, that
     * check refuses it first, with "SAI optimizer options are not supported in clusters below DS 20." and no count, as
     * {@link #optimizerOptionsCheckRefusesFirstWithAPoolToADsePeer} shows.
     */
    @Test
    public void refusesOptimizerOptionsAtTheCoordinator() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        String optimized = "SELECT k FROM %s WHERE v = 'one' WITH optimizer_options = {'query_optimization_level': '0'}";
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        assertRowsNet(executeNet(optimized), row(1));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertInvalidMessageNet(REFUSED + "an SAI optimizer option" + REFUSAL_SUFFIX, optimized);
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one'"), row(1));
        // an empty clause gives no option (NONE): served, not counted
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v = 'one' WITH optimizer_options = {}"), row(1));
        assertEquals(1, DseCompatRefusals.count("read with an SAI optimizer option"));
        assertEquals(1, DseCompatRefusals.total());
    }

    /**
     * The common case in a mixed cluster: this node has a connection pool to a DSE 6 peer of the ring, recorded at
     * version 11 (here the pool's connections are never established, as nothing listens at the peer's address, port
     * 1, so their version is the recorded one). CNDB-19234's own check refuses the read first, in its generic words:
     * the guard is not reached, and nothing is counted.
     */
    @Test
    public void optimizerOptionsCheckRefusesFirstWithAPoolToADsePeer() throws Throwable
    {
        withPoolToDsePeer(false, () -> {
            assertInvalidMessageNet("SAI optimizer options are not supported in clusters below DS 20.", OPTIMIZED_READ);
            assertEquals(0, DseCompatRefusals.total());
        });
    }

    /**
     * As {@link #optimizerOptionsCheckRefusesFirstWithAPoolToADsePeer}, with the DSE 6 peer in another datacenter: a
     * LOCAL_ONE read can't contact it, so CNDB-19234's check lets the read through, and the guard refuses it and counts
     * it. At ONE that check refuses it first.
     */
    @Test
    public void guardRefusesOptimizerOptionsAtLocalOneWithARemoteDsePeer() throws Throwable
    {
        withPoolToDsePeer(true, () -> {
            assertThatThrownBy(() -> executeNet(ProtocolVersion.CURRENT, ConsistencyLevel.LOCAL_ONE, OPTIMIZED_READ))
            .hasMessageContaining(REFUSED + "an SAI optimizer option" + REFUSAL_SUFFIX);
            assertEquals(1, DseCompatRefusals.count("read with an SAI optimizer option"));
            assertThatThrownBy(() -> executeNet(ProtocolVersion.CURRENT, ConsistencyLevel.ONE, OPTIMIZED_READ))
            .hasMessageContaining("SAI optimizer options are not supported in clusters below DS 20.");
            assertEquals(1, DseCompatRefusals.total());
        });
    }

    /**
     * Runs {@code checks}, reads with SAI optimizer options, while this node, in the DSE 6 mode, has a connection pool
     * to a DSE 6 peer of the ring, recorded at version 11, in this node's datacenter or in another one. The pool's
     * connections are never established, as nothing listens at the peer's address, port 1, so their version is the
     * recorded one.
     */
    private void withPoolToDsePeer(boolean remote, ThrowingCallable checks) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.77:1");
        MessagingService messaging = MessagingService.instance();
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        int minClusterVersionBefore = messaging.versions.minClusterVersion;
        IEndpointSnitch snitchBefore = DatabaseDescriptor.getEndpointSnitch();
        if (remote)
        {
            DatabaseDescriptor.setEndpointSnitch(new SimpleSnitch()
            {
                @Override
                public String getDatacenter(InetAddressAndPort endpoint)
                {
                    return dsePeer.equals(endpoint) ? "datacenter2" : super.getDatacenter(endpoint);
                }
            });
        }
        try
        {
            messaging.versions.set(dsePeer, MessagingService.VERSION_3014);
            ring.updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), dsePeer);
            ring.updateHostId(UUID.randomUUID(), dsePeer); // the ring's endpoints are those with a host id

            // an ECHO, a verb of the dialect, opens the pool; it expires soon, so that the pool can close
            messaging.send(Message.out(Verb.ECHO_REQ, NoPayload.noPayload, approxTime.now() + TimeUnit.SECONDS.toNanos(1)), dsePeer);
            OutboundConnections pool = messaging.channelManagers.get(dsePeer);
            assertNotNull(pool);
            assertFalse(pool.small.isConnected() || pool.large.isConnected() || pool.urgent.isConnected());
            assertTrue(messaging.endpointsWithConnectionsOnVersionBelow(KEYSPACE, MessagingService.VERSION_DS_20).contains(dsePeer));

            checks.call();
        }
        finally
        {
            try
            {
                messaging.closeOutboundNow(dsePeer);
                Util.spinAssertEquals(false, () -> messaging.channelManagers.containsKey(dsePeer), 30);
            }
            finally
            {
                try
                {
                    messaging.versions.reset(dsePeer);
                    assertEquals(minClusterVersionBefore, messaging.versions.minClusterVersion);
                }
                finally
                {
                    ring.removeEndpoint(dsePeer);
                    DatabaseDescriptor.setEndpointSnitch(snitchBefore);
                }
            }
        }
    }

    /**
     * An empty range, such as {@code v > 5 AND v < 3}, gives a filter that no row satisfies
     * ({@code RowFilter.REJECT_ALL}, a disjunction with no branch), which is never sent to a replica: the coordinator
     * answers the read with no rows before {@code StorageProxy}, where the guard sits, so it is neither refused as a
     * disjunction nor counted, even when it carries what the guard refuses (an OR of empty branches, a map entry
     * compared with a range, GROUP BY with a selector function). Each empty read that carries a refused feature is
     * paired with a control, the same read with a range the row satisfies, which reaches the guard and is refused and
     * counted. Once its empty branches are dropped, an OR left with a single bracketed group is that group, a plain
     * conjunction, and is served; an OR that keeps a bare condition beside them is refused.
     */
    @Test
    public void unsatisfiableReadIsAnsweredBeforeTheGuard() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, t timestamp, v int, m map<text, int>, PRIMARY KEY (k, t))");
        execute("INSERT INTO %s (k, t, v, m) VALUES (1, '2016-09-27 16:10:00 UTC', 4, {'a': 4})");
        String groupByFunction = "read with GROUP BY with a selector function";
        String mapEntryRange = "read with a map entry compared with >";
        String disjunction = "read with a disjunction (OR) in the WHERE clause";

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        // an empty range read with GROUP BY and a selector function, which the guard refuses
        // (refusesGroupByWithASelectorFunction)
        assertRowsNet(executeNet(groupedByAFunction("v > 5 AND v < 3")));
        assertEquals(0, DseCompatRefusals.total());
        assertInvalidMessageNet(REFUSED + "GROUP BY with a selector function: it is not available",
                                groupedByAFunction("v > 3 AND v < 5"));
        assertEquals(1, DseCompatRefusals.count(groupByFunction));

        // a single value excluded from a range of that value alone: empty too
        assertRowsNet(executeNet(groupedByAFunction("v >= 4 AND v <= 4 AND v != 4")));
        assertEquals(1, DseCompatRefusals.total());
        assertInvalidMessageNet(REFUSED + "GROUP BY with a selector function: it is not available",
                                groupedByAFunction("v >= 4 AND v <= 4 AND v != 3"));
        assertEquals(2, DseCompatRefusals.count(groupByFunction));

        // a map entry compared with > or < (refusesMapEntryComparisonsAtTheCoordinator)
        assertRowsNet(executeNet("SELECT k FROM %s WHERE m['a'] > 5 AND m['a'] < 3 ALLOW FILTERING"));
        assertEquals(2, DseCompatRefusals.total());
        assertInvalidMessageNet(REFUSED + "a map entry compared with >: it is not available",
                                "SELECT k FROM %s WHERE m['a'] > 3 AND m['a'] < 5 ALLOW FILTERING");
        assertEquals(1, DseCompatRefusals.count(mapEntryRange));

        // an OR whose every branch is empty
        assertRowsNet(executeNet("SELECT k FROM %s WHERE (v > 5 AND v < 3) OR (v > 7 AND v < 6) ALLOW FILTERING"));
        assertEquals(3, DseCompatRefusals.total());
        assertInvalidMessageNet(REFUSED + "a disjunction (OR) in the WHERE clause: it is not available",
                                "SELECT k FROM %s WHERE (v > 3 AND v < 5) OR (v > 7 AND v < 9) ALLOW FILTERING");
        assertEquals(1, DseCompatRefusals.count(disjunction));

        // an OR left with a single bracketed group is that group, served; with a bare condition beside it, refused
        assertRowsNet(executeNet("SELECT k FROM %s WHERE (v > 5 AND v < 3) OR (v > 3 AND v < 5) ALLOW FILTERING"), row(1));
        assertRowsNet(executeNet("SELECT k FROM %s WHERE v > 3 AND v < 5 ALLOW FILTERING"), row(1));
        assertEquals(4, DseCompatRefusals.total());
        assertInvalidMessageNet(REFUSED + "a disjunction (OR) in the WHERE clause: it is not available",
                                "SELECT k FROM %s WHERE (v > 5 AND v < 3) OR v = 4 ALLOW FILTERING");
        assertEquals(2, DseCompatRefusals.count(disjunction));
        assertEquals(5, DseCompatRefusals.total());
    }

    /** A read of the table of {@link #unsatisfiableReadIsAnsweredBeforeTheGuard} grouped by a function of a column. */
    private static String groupedByAFunction(String where)
    {
        return "SELECT k, floor(t, 5m), count(v) FROM %s WHERE " + where + " GROUP BY k, floor(t, 5m) ALLOW FILTERING";
    }

    /** GROUP BY a primary-key prefix is Cassandra 3.10's and passes; grouping by a function of a column is not DSE's. */
    @Test
    public void refusesGroupByWithASelectorFunction() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, time timestamp, v int, PRIMARY KEY (pk, time))");
        execute("INSERT INTO %s (pk, time, v) VALUES (1, '2016-09-27 16:10:00 UTC', 1)");
        execute("INSERT INTO %s (pk, time, v) VALUES (1, '2016-09-27 16:12:00 UTC', 2)");
        String byFunction = "SELECT pk, floor(time, 5m), count(v) FROM %s GROUP BY pk, floor(time, 5m)";
        assertRowsNet(executeNet(byFunction), row(1, new Date(1474992600000L), 2L));

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertInvalidMessageNet(REFUSED + "GROUP BY with a selector function: it is not available", byFunction);
        assertRowsNet(executeNet("SELECT pk, count(v) FROM %s GROUP BY pk"), row(1, 2L));
        assertEquals(1, DseCompatRefusals.count("read with GROUP BY with a selector function"));
    }

    /**
     * With a DSE 6 peer in the ring, recorded at version 11, the guard refuses GROUP BY with a selector function and
     * counts it: the check of the nodes on a version before 5.0 leaves the DSE modes to it.
     */
    @Test
    public void refusesGroupByWithASelectorFunctionWithADsePeer() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, time timestamp, v int, PRIMARY KEY (pk, time))");
        execute("INSERT INTO %s (pk, time, v) VALUES (1, '2016-09-27 16:10:00 UTC', 1)");
        String byFunction = "SELECT pk, floor(time, 5m), count(v) FROM %s GROUP BY pk, floor(time, 5m)";

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.78");
        MessagingService messaging = MessagingService.instance();
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        int minClusterVersionBefore = messaging.versions.minClusterVersion;
        try
        {
            messaging.versions.set(dsePeer, MessagingService.VERSION_3014);
            ring.updateHostId(UUID.randomUUID(), dsePeer); // a ring member that owns no token
            assertInvalidMessageNet(REFUSED + "GROUP BY with a selector function: it is not available", byFunction);
            assertEquals(1, DseCompatRefusals.count("read with GROUP BY with a selector function"));
        }
        finally
        {
            messaging.versions.reset(dsePeer);
            messaging.versions.minClusterVersion = minClusterVersionBefore;
            ring.removeEndpoint(dsePeer);
        }
    }

    private static ColumnMetadata column(TableMetadata metadata, String name)
    {
        return metadata.getColumn(UTF8Type.instance.decompose(name));
    }

    private static RowFilter filter(ColumnMetadata column, Operator operator, ByteBuffer value)
    {
        RowFilter.Builder builder = RowFilter.builder(false);
        builder.add(new RowFilter.SimpleExpression(column, operator, value, null, null));
        return builder.build();
    }

    private static ReadCommand read(TableMetadata metadata, RowFilter rowFilter)
    {
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        return SinglePartitionReadCommand.create(metadata, FBUtilities.nowInSeconds(), ColumnFilter.all(metadata), rowFilter, DataLimits.NONE, key,
                                                 new ClusteringIndexSliceFilter(Slices.ALL, false), null);
    }

    /** A user-defined expression, which the guard refuses by its kind; it is never evaluated nor serialized here. */
    private static final class TestUserExpression extends RowFilter.UserExpression
    {
        TestUserExpression(ColumnMetadata column, ByteBuffer value)
        {
            super(column, Operator.EQ, value);
        }

        @Override
        public boolean isSatisfiedBy(TableMetadata metadata, DecoratedKey partitionKey, Row row, long nowInSec)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toCQLString(Redaction redaction)
        {
            return column.name.toCQLString() + " = " + ByteBufferUtil.bytesToHex(value);
        }

        @Override
        protected void serialize(DataOutputPlus out, int version) throws IOException
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected long serializedSize(int version)
        {
            throw new UnsupportedOperationException();
        }
    }
}
