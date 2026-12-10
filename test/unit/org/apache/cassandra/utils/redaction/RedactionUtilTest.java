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

package org.apache.cassandra.utils.redaction;

import java.nio.ByteBuffer;
import java.util.Locale;

import javax.annotation.Nullable;

import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.assertj.core.api.Assertions;

public class RedactionUtilTest
{
    @Test
    public void testRedactByteBuffer()
    {
        assertRedactByteBuffer(null, "?");
        assertRedactByteBuffer(ByteBuffer.allocate(0), "?");
        assertRedactByteBuffer(ByteBuffer.allocate(1), "?");
        assertRedactByteBuffer(ByteBuffer.allocate(100), "?");
        assertRedactByteBuffer(ByteBuffer.allocate(101), "?[>100B]");
        assertRedactByteBuffer(ByteBuffer.allocate(1024), "?[>100B]");
        assertRedactByteBuffer(ByteBuffer.allocate(1025), "?[>1KiB]");
        assertRedactByteBuffer(ByteBuffer.allocate(10 * 1024), "?[>1KiB]");
        assertRedactByteBuffer(ByteBuffer.allocate(10 * 1024 + 1), "?[>10KiB]");
        // we don't want to keep testing allocating giant buffers, the test for the size alone should get us covered
    }

    @Test
    public void testBytesToHex()
    {
        for (Redaction redaction : Redaction.values())
            Assertions.assertThat(RedactionUtil.bytesToHex(redaction, null)).isEqualTo("null");

        ByteBuffer small = ByteBuffer.wrap(new byte[]{ 0x0a, 0x1b });
        Assertions.assertThat(RedactionUtil.bytesToHex(Redaction.NONE, small)).isEqualTo("0a1b");
        Assertions.assertThat(RedactionUtil.bytesToHex(Redaction.REDACT, small)).isEqualTo("?");

        ByteBuffer large = ByteBuffer.allocate(1025);
        Assertions.assertThat(RedactionUtil.bytesToHex(Redaction.NONE, large)).hasSize(2 * 1025).matches("0+");
        Assertions.assertThat(RedactionUtil.bytesToHex(Redaction.REDACT, large)).isEqualTo("?[>1KiB]");

        // the buffer position should not be altered
        Assertions.assertThat(small.position()).isEqualTo(0);
    }

    private static void assertRedactByteBuffer(ByteBuffer bytes, String expectedForVariableLength)
    {
        Assertions.assertThat(RedactionUtil.redact(bytes, true)).isEqualTo("?");
        Assertions.assertThat(RedactionUtil.redact(bytes, false)).isEqualTo(expectedForVariableLength);
    }

    @Test
    public void testRedactSize()
    {
        // invalid size
        Assertions.assertThatThrownBy(() -> RedactionUtil.redact(-1)).isInstanceOf(AssertionError.class);

        // byte range
        assertRedactSize(0, "?");
        assertRedactSize(1, "?");
        assertRedactSize(100, "?");
        assertRedactSize(101, "?[>100B]");

        // KiB range
        int unit = 1024;
        assertRedactSize(unit, "?[>100B]");
        assertRedactSize(unit + 1, "?[>1KiB]");
        assertRedactSize(10 * unit, "?[>1KiB]");
        assertRedactSize(10 * unit + 1, "?[>10KiB]");
        assertRedactSize(100 * unit, "?[>10KiB]");
        assertRedactSize(100 * unit + 1, "?[>100KiB]");

        // MiB range
        unit *= 1024;
        assertRedactSize(unit, "?[>100KiB]");
        assertRedactSize(unit + 1, "?[>1MiB]");
        assertRedactSize(10 * unit, "?[>1MiB]");
        assertRedactSize(10 * unit + 1, "?[>10MiB]");
        assertRedactSize(100 * unit, "?[>10MiB]");
        assertRedactSize(100 * unit + 1, "?[>100MiB]");

        // GiB range
        unit *= 1024;
        assertRedactSize(unit, "?[>100MiB]");
        assertRedactSize(unit + 1, "?[>1GiB]");
        assertRedactSize(Integer.MAX_VALUE, "?[>1GiB]");
    }

    private static void assertRedactSize(int size, String expected)
    {
        Assertions.assertThat(RedactionUtil.redact(size)).isEqualTo(expected);
    }

    @Test
    public void testRedactUnparsedCQL()
    {
        assertRedactUnparsedCQL("SELECT * FROM k.t WHERE v = 'secret'", "SELECT ...");
        assertRedactUnparsedCQL("INSERT INTO k.t (k) VALUES ('secret')", "INSERT INTO ...");
        assertRedactUnparsedCQL("UPDATE k.t SET v = v + 1 WHERE pk = 'secret'", "UPDATE ...");
        assertRedactUnparsedCQL("DELETE FROM k.t WHERE k='secret'",  "DELETE FROM ...");
        assertRedactUnparsedCQL("CREATE TABLE k.t(k PRIMARY KEY, v int)", "CREATE TABLE ...");
        assertRedactUnparsedCQL("DROP TABLE k.t", "DROP TABLE ...");
        assertRedactUnparsedCQL("ALTER TABLE k.t WITH default_time_to_live=10", "ALTER TABLE ...");
        assertRedactUnparsedCQL("CREATE INDEX idx ON k.t(v)", "CREATE INDEX ...");
        assertRedactUnparsedCQL("CREATE CUSTOM INDEX idx ON k.t(v)", "CREATE ..."); // CUSTOM is not reserved
        assertRedactUnparsedCQL("CREATE TYPE k.udt (txt text, i int)", "CREATE ..."); // TYPE is not reserved
        assertRedactUnparsedCQL("CREATE MATERIALIZED VIEW mv AS SELECT * FROM t " +
                                "WHERE a IS NOT NULL AND b IS NOT NULL PRIMARY KEY (a, b)",
                                "CREATE MATERIALIZED VIEW ...");
        assertRedactUnparsedCQL("BEGIN BATCH " +
                                "INSERT INTO k.t (k) VALUES ('secret'); " +
                                "UPDATE k.t SET v = 'secret' WHERE k = 'secret'; " +
                                "APPLY BATCH;",
                                "BEGIN BATCH INSERT INTO ...");

        assertRedactUnparsedCQL(null, "");
        assertRedactUnparsedCQL("", "");
        assertRedactUnparsedCQL("   ", "...");
        assertRedactUnparsedCQL("I typed my password by mistake", "...");
        assertRedactUnparsedCQL("  insert \t\n  into\n\n   k.t (k) VALUES ('secret')", "INSERT INTO ...");
        assertRedactUnparsedCQL("'SELECT secret'", "...");
        assertRedactUnparsedCQL("\"select\" * FROM k.t", "...");
    }

    private void assertRedactUnparsedCQL(@Nullable String cql, String expected)
    {
        Assertions.assertThat(RedactionUtil.redactUnparsedCQL(cql)).isEqualTo(expected);
        if (cql != null)
        {
            Assertions.assertThat(RedactionUtil.redactUnparsedCQL(cql.toLowerCase())).isEqualTo(expected);
            Assertions.assertThat(RedactionUtil.redactUnparsedCQL(cql.toUpperCase())).isEqualTo(expected);
        }
    }

    @Test
    public void testRedactUnparsedCQLWithAvailableLocales()
    {
        Locale defaultLocale = Locale.getDefault();
        try
        {
            for (Locale locale : Locale.getAvailableLocales())
            {
                Locale.setDefault(locale);

                Assertions.assertThat(RedactionUtil.redactUnparsedCQL("insert into k.t (k) values ('secret')"))
                          .isEqualTo("INSERT INTO ...");
                Assertions.assertThat(RedactionUtil.redactUnparsedCQL("select * from k.t where v = 'secret'"))
                          .isEqualTo("SELECT ...");
                Assertions.assertThat(RedactionUtil.redactUnparsedCQL("create index idx on k.t(v)"))
                          .isEqualTo("CREATE INDEX ...");
            }
        }
        finally
        {
            Locale.setDefault(defaultLocale);
        }
    }

    @Test
    public void testRedactThrowable()
    {
        // exceptions with a redacted message
        Assertions.assertThat(RedactionUtil.redact(new InvalidRequestException("Invalid constant (secret)", "Invalid constant (?)")))
                  .isEqualTo("InvalidRequestException: Invalid constant (?)");

        // exceptions without a redacted message, the message is not included since it might contain sensitive data
        Assertions.assertThat(RedactionUtil.redact(new InvalidRequestException("Invalid constant (secret)")))
                  .isEqualTo("InvalidRequestException");
        Assertions.assertThat(RedactionUtil.redact(new InvalidRequestException("Invalid constant (secret)", new RuntimeException("secret"))))
                  .isEqualTo("InvalidRequestException");
        Assertions.assertThat(RedactionUtil.redact(new SyntaxException("Invalid input (secret)")))
                  .isEqualTo("SyntaxException");

        // exceptions that are not Cassandra exceptions
        Assertions.assertThat(RedactionUtil.redact(new NumberFormatException("For input string: \"secret\"")))
                  .isEqualTo("NumberFormatException");
        Assertions.assertThat(RedactionUtil.redact(new RuntimeException()))
                  .isEqualTo("RuntimeException");
        Assertions.assertThat(RedactionUtil.redact(new AssertionError("secret")))
                  .isEqualTo("AssertionError");
    }

    private static Redactable secret(String value)
    {
        return redaction -> redaction.shouldRedact() ? "?" : value;
    }

    @Test
    public void testFormatWithArguments()
    {
        Redactable a = secret("a");
        Redactable b = secret("b");
        Redactable c = secret("c");

        // single argument, with and without static redactable type
        Object object = a;
        Assertions.assertThat(RedactionUtil.format(Redaction.NONE, "x={}", a)).isEqualTo("x=a");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "x={}", a)).isEqualTo("x=?");
        Assertions.assertThat(RedactionUtil.format(Redaction.NONE, "x={}", object)).isEqualTo("x=a");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "x={}", object)).isEqualTo("x=?");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "x={}", 1)).isEqualTo("x=1");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "x={}", (Redactable) null)).isEqualTo("x=null");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "x={}", (Object) null)).isEqualTo("x=null");

        // two arguments
        Assertions.assertThat(RedactionUtil.format(Redaction.NONE, "{} {}", a, 1)).isEqualTo("a 1");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {}", a, 1)).isEqualTo("? 1");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {}", 1, b)).isEqualTo("1 ?");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {}", 1, 2)).isEqualTo("1 2");

        // three arguments
        Assertions.assertThat(RedactionUtil.format(Redaction.NONE, "{} {} {}", a, 1, c)).isEqualTo("a 1 c");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {} {}", a, 1, c)).isEqualTo("? 1 ?");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {} {}", 1, 2, 3)).isEqualTo("1 2 3");

        // varargs
        Assertions.assertThat(RedactionUtil.format(Redaction.NONE, "{} {} {} {}", a, 1, b, 2)).isEqualTo("a 1 b 2");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {} {} {}", a, 1, b, 2)).isEqualTo("? 1 ? 2");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "{} {} {} {}", 1, 2, 3, 4)).isEqualTo("1 2 3 4");
        Assertions.assertThat(RedactionUtil.format(Redaction.REDACT, "no args")).isEqualTo("no args");

        // the arguments array should not be modified
        Object[] args = { a, 1, b, 2 };
        RedactionUtil.format(Redaction.REDACT, "{} {} {} {}", args);
        Assertions.assertThat(args).containsExactly(a, 1, b, 2);
    }
}
