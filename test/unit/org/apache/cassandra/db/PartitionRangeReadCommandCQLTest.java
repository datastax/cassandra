/*
 * Copyright DataStax, Inc.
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
package org.apache.cassandra.db;

import java.util.Collections;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.Ordering;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.cql3.Operator.LIKE;
import static org.apache.cassandra.cql3.Operator.LIKE_CONTAINS;
import static org.apache.cassandra.cql3.Operator.LIKE_MATCHES;
import static org.apache.cassandra.cql3.Operator.LIKE_PREFIX;
import static org.apache.cassandra.cql3.Operator.LIKE_SUFFIX;

import static java.lang.String.format;

@RunWith(Parameterized.class)
public class PartitionRangeReadCommandCQLTest extends ReadCommandCQLTester<PartitionRangeReadCommand>
{
    @Parameterized.Parameter
    public Version version;

    @Parameterized.Parameters(name = "version={0}")
    public static List<Object[]> data()
    {
        return List.of(new Object[]{ SAIUtil.currentVersion() }, new Object[]{ Version.LATEST });
    }

    @Before
    public void setup()
    {
        SAIUtil.setCurrentVersion(version);
    }

    @After
    public void teardown() throws Throwable
    {
        execute("DROP KEYSPACE IF EXISTS \"K\"");
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testToCQLString()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");

        assertToCQLString("SELECT * FROM %s",
                          "SELECT * FROM %s ALLOW FILTERING",
                          "SELECT * FROM %s ALLOW FILTERING");

        assertToCQLString("SELECT * FROM %s WHERE c = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE (c) = (0) ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c > 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c > 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c > ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c < 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c < 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c < ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c >= 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c >= 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c >= ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c <= 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c <= 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE c <= ? ALLOW FILTERING");

        assertToCQLString("SELECT * FROM %s WHERE v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c = 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c = 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c = ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c > 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c > 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c > ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c < 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c < 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c < ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c >= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c >= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c >= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE c <= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c <= 0 AND v = 1 ALLOW FILTERING", "SELECT * FROM %s WHERE c <= ? AND v = ? ALLOW FILTERING");

        // test with token restrictions
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        String token = partitioner.getToken(Int32Type.instance.decompose(0)).toString();
        assertToCQLString("SELECT * FROM %s WHERE token(k) > token(0)",
                          "SELECT * FROM %s WHERE token(k) > " + token + " ALLOW FILTERING",
                          "SELECT * FROM %s WHERE token(k) > ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE token(k) >= token(0)",
                          "SELECT * FROM %s WHERE token(k) >= " + token + " ALLOW FILTERING",
                          "SELECT * FROM %s WHERE token(k) >= ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE token(k) >= token(0) AND token(k) <= token(0)",
                          "SELECT * FROM %s WHERE token(k) >= " + token + " AND token(k) <= " + token + " ALLOW FILTERING",
                          "SELECT * FROM %s WHERE token(k) >= ? AND token(k) <= ? ALLOW FILTERING");

        // test with a secondary index
        createIndex("CREATE INDEX ON %s(v)");
        assertToCQLString("SELECT * FROM %s WHERE v = 0", "SELECT * FROM %s WHERE v = 0 ALLOW FILTERING", "SELECT * FROM %s WHERE v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE token(k) > token(0) AND v = 0",
                          "SELECT * FROM %s WHERE token(k) > " + token + " AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE token(k) > ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE token(k) >= token(0) AND v = 0",
                          "SELECT * FROM %s WHERE token(k) >= " + token + " AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE token(k) >= ? AND v = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE token(k) >= token(0) AND token(k) <= token(0) AND v = 0",
                          "SELECT * FROM %s WHERE token(k) >= " + token + " AND token(k) <= " + token + " AND v = 0 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE token(k) >= ? AND token(k) <= ? AND v = ? ALLOW FILTERING");

        // test generic index-based ORDER BY
        createTable("CREATE TABLE %s (k int, c int, n int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
        assertToCQLString("SELECT * FROM %s ORDER BY n LIMIT 10",
                          "SELECT * FROM %s ORDER BY n ASC LIMIT 10 ALLOW FILTERING",
                          "SELECT * FROM %s ORDER BY n ASC LIMIT 10 ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s ORDER BY n DESC LIMIT 10",
                          "SELECT * FROM %s ORDER BY n DESC LIMIT 10 ALLOW FILTERING",
                          "SELECT * FROM %s ORDER BY n DESC LIMIT 10 ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE n = 0 ORDER BY n LIMIT 10",
                          "SELECT * FROM %s WHERE n = 0 ORDER BY n ASC LIMIT 10 ALLOW FILTERING",
                          "SELECT * FROM %s WHERE n = ? ORDER BY n ASC LIMIT 10 ALLOW FILTERING");

        // test ANN index-based ORDER BY
        createTable("CREATE TABLE %s (k int, c int, n int, v vector<float, 2>, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        String truncationError = "no viable alternative at input '..'";
        String annSelection = Ordering.Ann.useSyntheticScore(Version.current(KEYSPACE)) ? "\"+:!score\", n, v" : "*";
        assertToCQLString("SELECT * FROM %s ORDER BY v ANN OF [1, 2] LIMIT 10",
                          "SELECT " + annSelection + " FROM %s ORDER BY v ANN OF [1.0, ... LIMIT 10 ALLOW FILTERING",
                          "SELECT " + annSelection + " FROM %s ORDER BY v ANN OF ? LIMIT 10 ALLOW FILTERING",
                          truncationError);
        assertToCQLString("SELECT * FROM %s WHERE n = 0 ORDER BY v ANN OF [1, 2] LIMIT 10",
                          "SELECT " + annSelection + " FROM %s WHERE n = 0 ORDER BY v ANN OF [1.0, ... LIMIT 10 ALLOW FILTERING",
                          "SELECT " + annSelection + " FROM %s WHERE n = ? ORDER BY v ANN OF ? LIMIT 10 ALLOW FILTERING",
                          truncationError);

        // test literals
        createTable("CREATE TABLE %s (k text, c text, m map<text, text>, PRIMARY KEY (k, c))");
        assertToCQLString("SELECT m['key'] FROM %s WHERE m['key'] = 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m['key'] = 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m[?] = ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE m['key'] < 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m['key'] < 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m[?] < ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE m['key'] > 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m['key'] > 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m[?] > ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE m['key'] <= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m['key'] <= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m[?] <= ? ALLOW FILTERING");
        assertToCQLString("SELECT m['key'] FROM %s WHERE m['key'] >= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m['key'] >= 'value' ALLOW FILTERING",
                          "SELECT m FROM %s WHERE m[?] >= ? ALLOW FILTERING");

        // test LIKE operators
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING '" + IndexWithLikeSupport.class.getName() + '\'');
        assertToCQLString("SELECT * FROM %s WHERE v LIKE 'abc'",
                          "SELECT * FROM %s WHERE v LIKE 'abc' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE v LIKE '%%abc'",
                          "SELECT * FROM %s WHERE v LIKE '%%abc' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE v LIKE 'abc%%'",
                          "SELECT * FROM %s WHERE v LIKE 'abc%%' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE v LIKE '%%abc%%'",
                          "SELECT * FROM %s WHERE v LIKE '%%abc%%' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        // patterns with inner wildcards keep their leading/trailing wildcards
        assertToCQLString("SELECT * FROM %s WHERE v LIKE '%%a%%bc%%'",
                          "SELECT * FROM %s WHERE v LIKE '%%a%%bc%%' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE v LIKE 'a%%bc'",
                          "SELECT * FROM %s WHERE v LIKE 'a%%bc' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        // '_' wildcards, and escapes, rendered with the internal escape character
        assertToCQLString("SELECT * FROM %s WHERE v LIKE 'a_c'",
                          "SELECT * FROM %s WHERE v LIKE 'a_c' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE v LIKE 'a!_c%%' ESCAPE '!'",
                          "SELECT * FROM %s WHERE v LIKE 'a\\_c%%' ESCAPE '\\' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM %s WHERE v LIKE 'a!%%_\\' ESCAPE '!'",
                          "SELECT * FROM %s WHERE v LIKE 'a\\%%_\\\\' ESCAPE '\\' ALLOW FILTERING",
                          "SELECT * FROM %s WHERE v LIKE ? ALLOW FILTERING");

        // test with quoted identifiers
        createKeyspace("CREATE KEYSPACE \"K\" WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        createTable("CREATE TABLE \"K\".\"T\" (\"K\" int, \"C\" int, \"S\" int static, \"V\" int, PRIMARY KEY(\"K\", \"C\"))");
        assertToCQLString("SELECT * FROM \"K\".\"T\"",
                          "SELECT * FROM \"K\".\"T\" ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" ALLOW FILTERING");
        assertToCQLString("SELECT \"K\" FROM \"K\".\"T\"",
                          "SELECT * FROM \"K\".\"T\" ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" ALLOW FILTERING");
        assertToCQLString("SELECT \"S\" FROM \"K\".\"T\"",
                          "SELECT \"S\" FROM \"K\".\"T\" ALLOW FILTERING",
                          "SELECT \"S\" FROM \"K\".\"T\" ALLOW FILTERING");
        assertToCQLString("SELECT \"V\" FROM \"K\".\"T\"",
                          "SELECT \"V\" FROM \"K\".\"T\" ALLOW FILTERING",
                          "SELECT \"V\" FROM \"K\".\"T\" ALLOW FILTERING");
        assertToCQLString("SELECT \"K\", \"C\", \"S\", \"V\" FROM \"K\".\"T\"",
                          "SELECT \"S\", \"V\" FROM \"K\".\"T\" ALLOW FILTERING",
                          "SELECT \"S\", \"V\" FROM \"K\".\"T\" ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"V\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"V\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"V\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"S\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"S\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"S\" = ? ALLOW FILTERING");
        assertToCQLString("SELECT * FROM \"K\".\"T\" WHERE \"C\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"C\" = 0 ALLOW FILTERING",
                          "SELECT * FROM \"K\".\"T\" WHERE \"C\" = ? ALLOW FILTERING");

        // optimizer options
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX idx ON %s(v) USING 'StorageAttachedIndex'");
        assertToCQLString("SELECT * FROM %s WHERE v = 0 WITH optimizer_options = {'intersection_clause_limit': '1'}",
                          "SELECT * FROM %s WHERE v = 0 ALLOW FILTERING WITH optimizer_options = {'intersection_clause_limit': 1}",
                          "SELECT * FROM %s WHERE v = ? ALLOW FILTERING WITH optimizer_options = {'intersection_clause_limit': 1}");
        assertToCQLString("SELECT * FROM %s WHERE v = 0 WITH optimizer_options = {'query_optimization_level': '0', 'intersection_clause_limit': '2', 'use_term_statistics': 'true', 'hybrid_sort_order': 'filter_then_sort'}",
                          "SELECT * FROM %s WHERE v = 0 ALLOW FILTERING WITH optimizer_options = {'query_optimization_level': 0, 'intersection_clause_limit': 2, 'use_term_statistics': true, 'hybrid_sort_order': 'FILTER_THEN_SORT'}",
                          "SELECT * FROM %s WHERE v = ? ALLOW FILTERING WITH optimizer_options = {'query_optimization_level': 0, 'intersection_clause_limit': 2, 'use_term_statistics': true, 'hybrid_sort_order': 'FILTER_THEN_SORT'}");

        // The row filter can contain expressions that duplicate the clustering filter restrictions, because indexed
        // clustering key restrictions are added to the row filter at the CQL layer for easier consumption downstream.
        // However, due to CQL semantics the row filter won't contain additional expressions for columns that are
        // included in the clustering filter, and toCQLString methods assume that the internal read commands are built
        // according to that CQL semantics. That CQL validation is tested in Relation tests, but we repeat some of those
        // tests here to detect any changes in CQL that might require changes in the toCQLString() implementation.
        createTable("CREATE TABLE %s (k int, c1 int, c2 int, v int, PRIMARY KEY (k, c1, c2))");
        createIndex("CREATE INDEX ON %s(c1)");
        createIndex("CREATE INDEX ON %s(c2)");
        assertInvalidMessage(format(SingleColumnRestriction.EQRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 = 0 AND c1 = 1 ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.EQRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 = 0 AND c2 = 0 AND c1 = 1 ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.EQRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 = 0 AND c1 IN (1, 2) ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.EQRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 = 0 AND c2 = 0 AND c1 IN (1, 2) ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.INRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 IN (0, 1) AND c1 = 2 ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.INRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 IN (0, 1) AND c2 = 0 AND c1 = 2 ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.INRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 IN (0, 1) AND c2 IN (0, 1) AND c1 = 2 ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.INRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 IN (0, 1) AND c2 IN (0, 1) AND c1 IN (2, 3) ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.EQRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 = 0 AND c1 > 1 ALLOW FILTERING");
        assertInvalidMessage(format(SingleColumnRestriction.EQRestriction.CANNOT_BE_MERGED_ERROR, "c1"),
                             "SELECT * FROM %s WHERE k = 0 AND c1 = 0 AND c2 = 0 AND c1 > 1 ALLOW FILTERING");
    }

    @Override
    protected List<PartitionRangeReadCommand> parseCommands(String query)
    {
        ReadCommand command = parseReadCommand(query);
        Assertions.assertThat(command).isInstanceOf(PartitionRangeReadCommand.class);
        return Collections.singletonList((PartitionRangeReadCommand) command);
    }

    public static class IndexWithLikeSupport extends StubIndex
    {
        public IndexWithLikeSupport(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean supportsExpression(ColumnMetadata column, Operator op)
        {
            return op == LIKE || op == LIKE_PREFIX || op == LIKE_CONTAINS || op == LIKE_SUFFIX || op == LIKE_MATCHES;
        }
    }
}
