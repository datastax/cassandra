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

package org.apache.cassandra.index.sai.analyzer;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.conditions.ColumnCondition;
import org.apache.cassandra.cql3.restrictions.SingleColumnRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientWarn;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ListAssert;

import static java.lang.String.format;
import static org.apache.cassandra.config.CassandraRelevantProperties.MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE;
import static org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport.EQ_RESTRICTION_ON_ANALYZED_WARNING;
import static org.apache.cassandra.index.sai.analyzer.AnalyzerEqOperatorSupport.LWT_CONDITION_ON_ANALYZED_WARNING;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests for {@link AnalyzerEqOperatorSupport}.
 */
public class AnalyzerEqOperatorSupportTest extends SAITester
{
    @Before
    public void createTable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, f text)");
    }

    private void populateTable()
    {
        execute("INSERT INTO %s (k, v) VALUES (1, 'Quick fox')");
        execute("INSERT INTO %s (k, v) VALUES (2, 'Lazy fox')");
    }

    @Test
    public void testWithoutAnyIndex()
    {
        populateTable();

        // equals (=)
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick fox' ALLOW FILTERING", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick fox' ALLOW FILTERING");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'fox' ALLOW FILTERING");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick fox' OR v = 'Lazy fox' ALLOW FILTERING", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick fox' OR v = 'lazy fox' ALLOW FILTERING");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick' OR v = 'Lazy' ALLOW FILTERING");
        assertInvalidMessage("v cannot be restricted by more than one relation if it includes an Equal",
                             "SELECT k FROM %s WHERE v = 'Quick' AND v = 'fox' ALLOW FILTERING");

        // matches (:)
        assertInvalidMessage(": restriction is only supported on properly indexed columns. v : 'Quick fox' is not valid.",
                             "SELECT k FROM %s WHERE v : 'Quick fox' ALLOW FILTERING");

        // LWT
        assertRowsWithoutWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'Quick fox'", row(true));
        assertRowsWithoutWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'fox'", row(false, "Quick fox"));
        assertInvalidMessage(ColumnCondition.ANALYZER_MATCHES_ERROR, "UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v : 'Quick fox'");
    }

    @Test
    public void testWithLegacyIndex()
    {
        populateTable();

        createIndex("CREATE INDEX ON %s(v)");

        // equals (=)
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick fox'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'fox'");
        assertInvalidMessage("v cannot be restricted by more than one relation if it includes an Equal",
                             "SELECT k FROM %s WHERE v = 'Quick' AND v = 'fox'");
        assertInvalidMessage(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_DISJUNCTION,
                             "SELECT k FROM %s WHERE v = 'Quick fox' OR v = 'Lazy fox'");

        // matches (:)
        assertInvalidMessage(format(StatementRestrictions.INDEX_DOES_NOT_SUPPORT_ANALYZER_MATCHES_MESSAGE, 'v'),
                             "SELECT k FROM %s WHERE v : 'Quick fox'");

        // LWT
        assertRowsWithoutWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'Quick fox'", row(true));
        assertRowsWithoutWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'fox'", row(false, "Quick fox"));
        assertInvalidMessage(ColumnCondition.ANALYZER_MATCHES_ERROR, "UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v : 'Quick fox'");
    }

    @Test
    public void testNonAnalyzedIndexWithDefaults()
    {
        assertIndexQueries("{}", () -> {

            // equals (=)
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick fox'", row(1));
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick fox'");
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'fox'");
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick fox' OR v = 'Lazy fox'", row(1), row(2));
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick fox' OR v = 'lazy fox'");
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick' OR v = 'Lazy'");
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick' OR v = 'lazy'");
            assertInvalidMessage("v cannot be restricted by more than one relation if it includes an Equal",
                                 "SELECT k FROM %s WHERE v = 'Quick' AND v = 'fox'");

            // matches (:)
            assertIndexDoesNotSupportMatches();

            // LWT
            assertRowsWithoutWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'Quick fox'", row(true));
            assertRowsWithoutWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'fox'", row(false, "Quick fox"));
            assertInvalidMessage(ColumnCondition.ANALYZER_MATCHES_ERROR, "UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v : 'Quick fox'");
        });
    }

    @Test
    public void testNonAnalyzedIndexWithMatch()
    {
        assertIndexThrowsNotAnalyzedError("{'equals_behaviour_when_analyzed': 'MATCH'}");
    }

    @Test
    public void testNonAnalyzedIndexWithUnsupported()
    {
        assertIndexThrowsNotAnalyzedError("{'equals_behaviour_when_analyzed': 'UNSUPPORTED'}");
    }

    @Test
    public void testNonAnalyzedIndexWithWrongValue()
    {
        assertIndexThrowsNotAnalyzedError("{'equals_behaviour_when_analyzed': 'WRONG'}");
    }

    @Test
    public void testNonTokenizedIndexWithDefaults()
    {
        assertIndexQueries("{'case_sensitive': 'false'}", () -> {
            assertNonTokenizedIndexSupportsEquality();
            assertNonTokenizedIndexSupportsMatches();
            assertNonTokenizedIndexSupportsMixedEqualityAndMatches();
        });
    }

    @Test
    public void testNonTokenizedIndexWithMatch()
    {
        assertIndexQueries("{'case_sensitive': 'false', 'equals_behaviour_when_analyzed': 'MATCH'}", () -> {
            assertNonTokenizedIndexSupportsEquality();
            assertNonTokenizedIndexSupportsMatches();
            assertNonTokenizedIndexSupportsMixedEqualityAndMatches();
        });
    }

    @Test
    public void testNonTokenizedIndexWithUnsupported()
    {
        assertIndexQueries("{'case_sensitive': 'false', 'equals_behaviour_when_analyzed': 'UNSUPPORTED'}", () -> {
            assertIndexDoesNotSupportEquals();
            assertNonTokenizedIndexSupportsMatches();
        });
    }

    @Test
    public void testNonTokenizedIndexWithWrongValue()
    {
        assertIndexThrowsUnrecognizedOptionError("{'case_sensitive': 'false', 'equals_behaviour_when_analyzed': 'WRONG'}");
    }

    private void assertNonTokenizedIndexSupportsEquality()
    {
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick fox' OR v = 'Lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick fox' OR v = 'lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' OR v = 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' OR v = 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v = 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v = 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v = 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v = 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v = 'fox') OR v = 'dog'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v = 'fox') OR v = 'Lazy'");

        // LWT
        assertRowsWithLWTWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'Quick fox'", row(true));
        assertRowsWithLWTWarning("UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'fox'", row(false, "Quick fox"));
    }

    private void assertNonTokenizedIndexSupportsMatches()
    {
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'fox'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick fox' OR v : 'Lazy fox'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick fox' OR v : 'lazy fox'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' OR v : 'Lazy'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick' OR v : 'lazy'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' AND v : 'fox'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick' AND v : 'fox'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' AND v : 'Lazy'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick' AND v : 'lazy'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE (v : 'quick' AND v : 'fox') OR v : 'dog'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE (v : 'quick' AND v : 'fox') OR v : 'Lazy'");

        // LWT
        assertInvalidMessage(ColumnCondition.ANALYZER_MATCHES_ERROR, "UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v : 'Quick fox'");
    }

    private void assertNonTokenizedIndexSupportsMixedEqualityAndMatches()
    {
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick fox' OR v : 'Lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick fox' OR v : 'lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' OR v : 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' OR v : 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v : 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v : 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v : 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v : 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v : 'fox') OR v = 'dog'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v : 'fox') OR v = 'Lazy'");

        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick fox' OR v = 'Lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick fox' OR v = 'lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick' OR v = 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick' OR v = 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick' AND v = 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick' AND v = 'fox'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick' AND v = 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick' AND v = 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v : 'quick' AND v = 'fox') OR v : 'dog'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v : 'quick' AND v = 'fox') OR v : 'Lazy'");

        // LWT
        assertInvalidMessage(ColumnCondition.ANALYZER_MATCHES_ERROR,
                             "UPDATE %s SET v = 'Quick fox' WHERE k = 1 IF v = 'Quick fox' AND v : 'Quick fox'");
    }

    @Test
    public void testTokenizedIndexWithDefaults()
    {
        assertIndexQueries("{'index_analyzer': 'standard'}", () -> {
            assertTokenizedIndexSupportsEquality();
            assertTokenizedIndexSupportsMatches();
            assertTokenizedIndexSupportsMixedEqualityAndMatches();
        });
    }

    @Test
    public void testTokenizedIndexWithMatch()
    {
        assertIndexQueries("{'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'MATCH'}", () -> {
            assertTokenizedIndexSupportsEquality();
            assertTokenizedIndexSupportsMatches();
            assertTokenizedIndexSupportsMixedEqualityAndMatches();
        });
    }

    @Test
    public void testTokenizedIndexWithUnsupported()
    {
        assertIndexQueries("{'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'UNSUPPORTED'}", () -> {
            assertIndexDoesNotSupportEquals();
            assertTokenizedIndexSupportsMatches();

            // test mixed with another non-indexed column
            assertInvalidMessage(": restriction is only supported on properly indexed columns",
                                 "SELECT k FROM %s WHERE v : 'Quick' OR f : 'Lazy' ALLOW FILTERING");
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' OR f = 'Lazy' ALLOW FILTERING", row(1));
            assertInvalidMessage(": restriction is only supported on properly indexed columns",
                                 "SELECT k FROM %s WHERE v = 'Quick' OR f : 'Lazy' ALLOW FILTERING");
            assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'Quick' OR f = 'Lazy' ALLOW FILTERING");
        });
    }

    @Test
    public void testTokenizedIndexWithWrongValue()
    {
        assertIndexThrowsUnrecognizedOptionError("{'index_analyzer': 'standard', 'equals_behaviour_when_analyzed': 'WRONG'}");
    }

    private void assertTokenizedIndexSupportsEquality()
    {
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick fox' OR v = 'Lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick fox' OR v = 'lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' OR v = 'Lazy'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' OR v = 'lazy'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v = 'fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v = 'fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v = 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v = 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v = 'fox') OR v = 'dog'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v = 'fox') OR v = 'Lazy'", row(1), row(2));
    }

    private void assertTokenizedIndexSupportsMatches()
    {
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'fox'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick fox' OR v : 'Lazy fox'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick fox' OR v : 'lazy fox'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' OR v : 'Lazy'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick' OR v : 'lazy'", row(1), row(2));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' AND v : 'fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick' AND v : 'fox'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' AND v : 'Lazy'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'quick' AND v : 'lazy'");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE (v : 'quick' AND v : 'fox') OR v : 'dog'", row(1));
        assertRowsWithoutWarning("SELECT k FROM %s WHERE (v : 'quick' AND v : 'fox') OR v : 'Lazy'", row(1), row(2));
    }

    private void assertTokenizedIndexSupportsMixedEqualityAndMatches()
    {
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick fox' OR v : 'Lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick fox' OR v : 'lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' OR v : 'Lazy'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' OR v : 'lazy'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v : 'fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v : 'fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' AND v : 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'quick' AND v : 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v : 'fox') OR v = 'dog'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v = 'quick' AND v : 'fox') OR v = 'Lazy'", row(1), row(2));

        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick fox' OR v = 'Lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick fox' OR v = 'lazy fox'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick' OR v = 'Lazy'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick' OR v = 'lazy'", row(1), row(2));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick' AND v = 'fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick' AND v = 'fox'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'Quick' AND v = 'Lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v : 'quick' AND v = 'lazy'");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v : 'quick' AND v = 'fox') OR v : 'dog'", row(1));
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE (v : 'quick' AND v = 'fox') OR v : 'Lazy'", row(1), row(2));

        // test mixed with another non-indexed column
        String errorMsg = ": restriction is only supported on properly indexed columns";
        assertInvalidMessage(errorMsg, "SELECT k FROM %s WHERE v : 'Quick' OR f : 'Lazy' ALLOW FILTERING");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v : 'Quick' OR f = 'Lazy' ALLOW FILTERING", row(1));
        assertInvalidMessage(errorMsg, "SELECT k FROM %s WHERE v = 'Quick' OR f : 'Lazy' ALLOW FILTERING");
        assertRowsWithSelectWarning("SELECT k FROM %s WHERE v = 'Quick' OR f = 'Lazy' ALLOW FILTERING", row(1));
    }

    @Test
    public void testCompoundPrimaryKeyRestrictionsWithAnalyzerEqOperatorSupportUnsupported() throws Throwable
    {
        // Note that we test clustering columns, but they don't technically work quite right. I include them
        // in this test to cover their behavior and prevent unintentional changes.
        createTable("CREATE TABLE %s (x text, y text, z text, a set<text>, PRIMARY KEY ((x, y), z))");

        // Create case-insensitive index on all columns except y since it is essentially the same as x here
        createIndex(createCaseInsensitiveIndexString("x", AnalyzerEqOperatorSupport.Value.UNSUPPORTED));
        createIndex(createCaseInsensitiveIndexString("z", AnalyzerEqOperatorSupport.Value.UNSUPPORTED));
        createIndex(createCaseInsensitiveIndexString("values(a)", AnalyzerEqOperatorSupport.Value.UNSUPPORTED));

        // Set up two unique rows that will map to the same index terms
        execute("INSERT INTO %s (x, y, z, a) VALUES (?, ?, ?, ?)", "a", "b", "c", set("d", "e", "f"));
        execute("INSERT INTO %s (x, y, z, a) VALUES (?, ?, ?, ?)", "A", "B", "C", set("D", "E", "F"));
        execute("INSERT INTO %s (x, y, z, a) VALUES (?, ?, ?, ?)", "z", "z", "z", set("z", "z", "z"));

        beforeAndAfterFlush(
        () -> {
            // Fully qualified partition key and primary key
            assertRows(execute("SELECT x FROM %s WHERE x = 'a' AND y = 'b'"), row("a"));
            assertRows(execute("SELECT x FROM %s WHERE x = 'a' AND y = 'b' AND z = 'c'"), row("a"));
            assertRows(execute("SELECT x FROM %s WHERE x = 'A' AND y = 'B'"), row("A"));
            assertRows(execute("SELECT x FROM %s WHERE x = 'A' AND y = 'B' AND z = 'C'"), row("A"));
            assertRows(execute("SELECT * FROM %s WHERE x = 'A' AND y = 'b'"));

            // Index based query for x and a
            assertEquals(2, execute("SELECT * FROM %s WHERE x : 'a'").size());
            assertEquals(2, execute("SELECT * FROM %s WHERE a CONTAINS 'd'").size());

            // Setting this as a proper exception so that we get a good error back to the client. It has
            // been failing for a while, so this at least produces a nice error message.
            assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE z : 'c'"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.AnalyzerMatchesRestriction.CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, "z"));

            // Expect failure for eq on partition key column since it is interpreted as eq and forms an incomplete
            // partition key restriction.
            assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE x = 'a'"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Cannot execute this query as it might involve data filtering and thus may have unpredictable performance.");

            assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE z = 'c'"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Column 'z' has an index but does not support the operators specified in the query. " +
                                  "If you want to execute this query despite the performance unpredictability, use ALLOW FILTERING");
        });
    }

    @Test
    public void testCompoundPrimaryKeyRestrictionsWithAnalyzerEqOperatorSupportMatch() throws Throwable
    {
        createTable("CREATE TABLE %s (x text, y text, z text, a set<text>, PRIMARY KEY ((x, y), z))");

        // Create case-insensitive index on all columns except y since it is essentially the same as x here
        createIndex(createCaseInsensitiveIndexString("x", AnalyzerEqOperatorSupport.Value.MATCH));
        createIndex(createCaseInsensitiveIndexString("z", AnalyzerEqOperatorSupport.Value.MATCH));
        createIndex(createCaseInsensitiveIndexString("values(a)", AnalyzerEqOperatorSupport.Value.MATCH));

        // Set up two unique rows that will map to the same index terms
        execute("INSERT INTO %s (x, y, z, a) VALUES (?, ?, ?, ?)", "a", "b", "c", set("d", "e", "f"));
        execute("INSERT INTO %s (x, y, z, a) VALUES (?, ?, ?, ?)", "A", "B", "C", set("D", "E", "F"));

        beforeAndAfterFlush(
        () -> {
            // Fully qualified partition key
            assertRows(execute("SELECT x FROM %s WHERE x = 'a' AND y = 'b'"), row("a"));
            assertRows(execute("SELECT x FROM %s WHERE x = 'a' AND y = 'b' AND z = 'c'"), row("a"));
            assertRows(execute("SELECT x FROM %s WHERE x = 'A' AND y = 'B'"), row("A"));
            assertRows(execute("SELECT x FROM %s WHERE x = 'A' AND y = 'B' AND z = 'C'"), row("A"));
            assertRows(execute("SELECT * FROM %s WHERE x = 'A' AND y = 'b'"));

            // EQ gets interpreted as a match query here
            assertRows(execute("SELECT x FROM %s WHERE x = 'a'"), row("A"), row("a"));
            // This only gets 1 row instead of 2 because the index is on a clustering column and that applies post
            // filtering in surprising and problematic way.
            assertRows(execute("SELECT x FROM %s WHERE z = 'c'"), row("a"));

            // Index based query for x, z, and a
            assertRows(execute("SELECT x FROM %s WHERE x : 'a'"), row("A"), row("a"));
            assertRows(execute("SELECT x FROM %s WHERE a CONTAINS 'd'"), row("A"), row("a"));

            // Setting this as a proper exception so that we get a good error back to the client. It has
            // been failing for a while, so this at least produces a nice error message.
            assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE z : 'c'"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining(String.format(SingleColumnRestriction.AnalyzerMatchesRestriction.CANNOT_BE_RESTRICTED_BY_CLUSTERING_ERROR, "z"));
        });
    }

    /**
     * A materialized view's filter compares raw values with = and IN, also on a column with an analyzed index.
     */
    @Test
    public void testMaterializedViewFilter()
    {
        boolean enabled = DatabaseDescriptor.getMaterializedViewsEnabled();
        DatabaseDescriptor.setMaterializedViewsEnabled(true);
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            // the index before the views, with a row the view builder adds
            execute("INSERT INTO %s (k, v) VALUES (1, 'Quick fox')");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'case_sensitive': false}");
            String keyView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                        "WHERE k IS NOT NULL AND v = 'Quick fox' PRIMARY KEY (v, k)");
            String eqView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                       "WHERE k IS NOT NULL AND v = 'Quick fox' PRIMARY KEY (k)");
            String inView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                       "WHERE k IS NOT NULL AND v IN ('Quick fox', 'Lazy fox') PRIMARY KEY (k)");
            assertViewFilter(keyView, eqView, inView);

            // the index after the views
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            keyView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v = 'Quick fox' PRIMARY KEY (v, k)");
            eqView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                "WHERE k IS NOT NULL AND v = 'Quick fox' PRIMARY KEY (k)");
            inView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                "WHERE k IS NOT NULL AND v IN ('Quick fox', 'Lazy fox') PRIMARY KEY (k)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'case_sensitive': false}");
            execute("INSERT INTO %s (k, v) VALUES (1, 'Quick fox')");
            assertViewFilter(keyView, eqView, inView);
        }
        finally
        {
            DatabaseDescriptor.setMaterializedViewsEnabled(enabled);
        }
    }

    /**
     * A materialized view whose restrictions an index on a clustering column could serve, IN on part of the partition
     * key and = on that column, keeps its base writes and rows when the index is created after or before it.
     */
    @Test
    public void testMaterializedViewWithIndexOnRestrictedClustering()
    {
        boolean enabled = DatabaseDescriptor.getMaterializedViewsEnabled();
        DatabaseDescriptor.setMaterializedViewsEnabled(true);
        try
        {
            createTable("CREATE TABLE %s (a int, b int, c int, v int, PRIMARY KEY ((a, b), c))");
            String view = "CREATE MATERIALIZED VIEW %s AS SELECT a, b, c FROM %s WHERE a IN (1, 2) AND b IS NOT NULL " +
                          "AND c = 7 PRIMARY KEY (c, a, b)";
            String before = createView(view);
            execute("INSERT INTO %s (a, b, c, v) VALUES (1, 1, 7, 0)");
            execute("INSERT INTO %s (a, b, c, v) VALUES (1, 1, 8, 0)");
            createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
            String after = createView(view);
            execute("INSERT INTO %s (a, b, c, v) VALUES (2, 1, 7, 0)");
            execute("INSERT INTO %s (a, b, c, v) VALUES (3, 1, 7, 0)");
            for (String name : new String[]{ before, after })
                assertRowsIgnoringOrder(execute(format("SELECT a, b FROM %s.%s", KEYSPACE, name)),
                                        row(1, 1),
                                        row(2, 1));
        }
        finally
        {
            DatabaseDescriptor.setMaterializedViewsEnabled(enabled);
        }
    }

    /**
     * A materialized view's build and its filter on a clustering column compare raw values, also values that an index
     * analyzer makes no terms of.
     */
    @Test
    public void testMaterializedViewFilterWithStopWord()
    {
        boolean enabled = DatabaseDescriptor.getMaterializedViewsEnabled();
        DatabaseDescriptor.setMaterializedViewsEnabled(true);
        try (WithProperties properties = new WithProperties().set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
        {
            createTable("CREATE TABLE %s (k int, b int, c text, v text, PRIMARY KEY (k, b, c))");
            createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'index_analyzer': 'english'}");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'index_analyzer': 'english'}");
            execute("INSERT INTO %s (k, b, c, v) VALUES (1, 1, 'a', 'the')");
            execute("INSERT INTO %s (k, b, c, v) VALUES (2, 1, 'the', 'a')");
            String regularView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, b, c, v FROM %s " +
                                            "WHERE k IS NOT NULL AND b IS NOT NULL AND c IS NOT NULL AND v = 'the' " +
                                            "PRIMARY KEY (k, b, c)");
            String clusteringView = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, b, c FROM %s " +
                                               "WHERE k IS NOT NULL AND b IS NOT NULL AND c = 'the' " +
                                               "PRIMARY KEY (k, b, c)");
            execute("INSERT INTO %s (k, b, c, v) VALUES (3, 1, 'a', 'the')");
            execute("INSERT INTO %s (k, b, c, v) VALUES (4, 1, 'the', 'a')");

            assertRowsIgnoringOrder(execute(format("SELECT k FROM %s.%s", KEYSPACE, regularView)), row(1), row(3));
            assertRowsIgnoringOrder(execute(format("SELECT k FROM %s.%s", KEYSPACE, clusteringView)), row(2), row(4));
        }
        finally
        {
            DatabaseDescriptor.setMaterializedViewsEnabled(enabled);
        }
    }

    private void assertViewFilter(String keyView, String eqView, String inView)
    {
        execute("INSERT INTO %s (k, v) VALUES (2, 'quick fox')");
        execute("INSERT INTO %s (k, v) VALUES (3, 'Lazy fox')");
        execute("INSERT INTO %s (k, v) VALUES (4, 'lazy fox')");

        assertRows(execute(format("SELECT k FROM %s.%s", KEYSPACE, keyView)), row(1));
        assertRows(execute(format("SELECT k FROM %s.%s", KEYSPACE, eqView)), row(1));
        assertRowsIgnoringOrder(execute(format("SELECT k FROM %s.%s", KEYSPACE, inView)), row(1), row(3));

        // the base table's queries keep their analyzed =
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v = 'quick fox'"), row(1), row(2));
    }

    private String createCaseInsensitiveIndexString(String column, AnalyzerEqOperatorSupport.Value eqBehaviour)
    {
        return "CREATE CUSTOM INDEX ON %s(" + column + ") " +
               "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
               "WITH OPTIONS = { 'case_sensitive': false, 'equals_behaviour_when_analyzed': '" + eqBehaviour + "'}";
    }

    private void assertIndexDoesNotSupportEquals()
    {
        // the EQ query should not be supported by the index
        String query = "SELECT k FROM %s WHERE v = 'Quick fox'";
        assertInvalidMessage("Column 'v' has an index but does not support the operators specified in the query", query);

        // the EQ query should stil be supported with filtering without index intervention
        assertRowsWithoutWarning(query + " ALLOW FILTERING", row(1));

        // the EQ query should not use any kind of transformation when filtered without index intervention
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'quick fox' ALLOW FILTERING");
        assertRowsWithoutWarning("SELECT k FROM %s WHERE v = 'fox' ALLOW FILTERING");
    }

    private void assertIndexDoesNotSupportMatches()
    {
        String query = "SELECT k FROM %s WHERE v : 'Quick fox'";
        String errorMessage = "Index on column v does not support ':' restrictions.";
        assertInvalidMessage(errorMessage, query);
        assertInvalidMessage(errorMessage, query + " ALLOW FILTERING");
    }

    private void assertIndexThrowsNotAnalyzedError(String indexOptions)
    {
        assertInvalidMessage(AnalyzerEqOperatorSupport.NOT_ANALYZED_ERROR,
                             "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS =" + indexOptions);
    }

    private void assertIndexThrowsUnrecognizedOptionError(String indexOptions)
    {
        assertInvalidMessage(AnalyzerEqOperatorSupport.WRONG_OPTION_ERROR,
                             "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS =" + indexOptions);
    }

    private void assertIndexQueries(String indexOptions, Runnable queries)
    {
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " + indexOptions);
        populateTable();

        queries.run();
        flush();
        queries.run();
    }

    private void assertRowsWithoutWarning(String query, Object[]... rows)
    {
        assertRows(query, rows).isNullOrEmpty();
    }

    private void assertRowsWithSelectWarning(String query, Object[]... rows)
    {
        assertRows(query, rows).hasSize(1).contains(format(EQ_RESTRICTION_ON_ANALYZED_WARNING, 'v', currentIndex()));
    }

    private void assertRowsWithLWTWarning(String query, Object[]... rows)
    {
        assertRows(query, rows).hasSize(1).contains(format(LWT_CONDITION_ON_ANALYZED_WARNING, 'v'));
    }

    private ListAssert<String> assertRows(String query, Object[]... rows)
    {
        ClientWarn.instance.captureWarnings();
        CQLTester.disablePreparedReuseForTest();
        assertRows(execute(query), rows);
        ListAssert<String> assertion = Assertions.assertThat(ClientWarn.instance.getWarnings());
        ClientWarn.instance.resetWarnings();
        return assertion;
    }
}
