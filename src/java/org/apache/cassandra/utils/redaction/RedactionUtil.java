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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.helpers.MessageFormatter;

import org.apache.cassandra.cql3.ReservedKeywords;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Utility class for redacting sensitive data values while preserving some orientative size information.
 * <p>
 * This class provides methods to replace actual data values with a redacted placeholder ("?"), occasionally including
 * size hints to help with debugging and troubleshooting without exposing the actual data content. No size hints will be
 * included for values smaller than 100 bytes, or for values of fixed-size data types (e.g., int, UUID, timestamp).
 * <p>
 * Size hints are provided in logarithmic buckets (e.g., ">100B", ">1KiB", ">10KiB", ">100KiB") to give a rough
 * indication of data size while maintaining privacy:
 * <ul>
 *   <li>Up to 100B: no size hint (just "?")</li>
 *   <li>(100 B, 1 KiB]: "?[>100B]"</li>
 *   <li>(1 KiB, 10 KiB]: "?[>1KiB]"</li>
 *   <li>(10 KiB, 100 KiB]: "?[>10KiB]"</li>
 *   <li>(100 KiB, 1 MiB]: "?[>100KiB]"</li>
 *   <li>(1 MiB, 10 MiB]: "?[>1MiB]"</li>
 *   <li>(10 MiB, 100 MiB]: "?[>10MiB]"</li>
 *   <li>(100 MiB, 1 GiB]: "?[>100MiB]"</li>
 *   <li>Over 1 GiB: "?[>1GiB]"</li>
 * </ul>
 */
public final class RedactionUtil
{
    // Pre-computed redacted values for each size bucket
    private static final String REDACTED = "?";
    private static final String REDACTED_100B = "?[>100B]";
    private static final String REDACTED_1KIB = "?[>1KiB]";
    private static final String REDACTED_10KIB = "?[>10KiB]";
    private static final String REDACTED_100KIB = "?[>100KiB]";
    private static final String REDACTED_1MIB = "?[>1MiB]";
    private static final String REDACTED_10MIB = "?[>10MiB]";
    private static final String REDACTED_100MIB = "?[>100MiB]";
    private static final String REDACTED_1GIB = "?[>1GiB]";

    // Pre-computed size thresholds for each size bucket
    private static final int B_100 = 100;
    private static final int KIB = 1024;
    private static final int KIB_10 = 10 * KIB;
    private static final int KIB_100 = 100 * KIB;
    private static final int MIB = 1024 * KIB;
    private static final int MIB_10 = 10 * MIB;
    private static final int MIB_100 = 100 * MIB;
    private static final int GIB = 1024 * MIB;

    private static final Pattern WORD = Pattern.compile("[^\\p{javaWhitespace}]+");

    private RedactionUtil()
    {
    }

    @SuppressWarnings("unused")
    public static String redact(Object o)
    {
        return REDACTED;
    }

    /**
     * Redacts a byte buffer value, optionally including size information.
     * <p>
     * If the value is null, it's not greater than 100B, or has a fixed length (where size information would not be
     * useful), returns a simple "?" placeholder. Otherwise, returns a placeholder with a size hint indicating the
     * approximate size of the data, according to {@link #redact(int)}.
     *
     * @param bytes the value to redact
     * @param isValueLengthFixed whether the value has a fixed length (e.g., int, UUID, timestamp)
     * @return a redacted string representation, either "?" or "?[size_hint]"
     */
    public static String redact(@Nullable ByteBuffer bytes, boolean isValueLengthFixed)
    {
        if (bytes == null || isValueLengthFixed)
            return REDACTED;

        int remaining = bytes.remaining();
        // Early return for small values to avoid method call overhead
        if (remaining <= B_100)
            return REDACTED;

        return redact(remaining);
    }

    /**
     * Generates a redacted string with a size hint based on the provided size.
     * <p>
     * The size hint uses logarithmic buckets to provide a rough indication of size:
     * <ul>
     *   <li>Up to 100B: no size hint (just "?")</li>
     *   <li>(100 B, 1 KiB]: "?[>100B]"</li>
     *   <li>(1 KiB, 10 KiB]: "?[>1KiB]"</li>
     *   <li>(10 KiB, 100 KiB]: "?[>10KiB]"</li>
     *   <li>(100 KiB, 1 MiB]: "?[>100KiB]"</li>
     *   <li>And so on, up to "?[>1GiB]" for very large values</li>
     * </ul>
     *
     * @param size the size in bytes
     * @return a redacted string with an appropriate size hint
     */
    public static String redact(int size)
    {
        assert size >= 0 : "Size must be non-negative";

        // Byte range, don't include size information for the values in the smallest bucket
        if (size <= B_100)
            return REDACTED;
        if (size <= KIB)
            return REDACTED_100B;

        // KiB range
        if (size <= KIB_10)
            return REDACTED_1KIB;
        if (size <= KIB_100)
            return REDACTED_10KIB;
        if (size <= MIB)
            return REDACTED_100KIB;

        // MiB range
        if (size <= MIB_10)
            return REDACTED_1MIB;
        if (size <= MIB_100)
            return REDACTED_10MIB;
        if (size <= GIB)
            return REDACTED_100MIB;

        // above 1 GiB
        return REDACTED_1GIB;
    }

    /**
     * Returns the string representation of the specified bytes, in hexadecimal unless they should be redacted.
     *
     * @param redaction whether the bytes should be redacted
     * @param bytes the bytes to be represented, possibly {@code null}
     * @return {@code "null"} for null bytes, the redacted representation if {@code redaction} requires it, or the
     * hexadecimal representation otherwise
     */
    public static String bytesToHex(Redaction redaction, @Nullable ByteBuffer bytes)
    {
        if (bytes == null)
            return "null";

        return redaction.shouldRedact() ? redact(bytes, false) : ByteBufferUtil.bytesToHex(bytes);
    }

    /**
     * Formats a message with a single argument, using the {@code {}} placeholder syntax of SLF4J.
     * If the argument is {@link Redactable}, it is represented as indicated by {@code redaction}.
     *
     * @param redaction whether the {@link Redactable} arguments should be redacted
     * @param format the message format
     * @param arg the argument, possibly {@link Redactable}
     * @return the formatted message
     */
    public static String format(Redaction redaction, String format, @Nullable Object arg)
    {
        return MessageFormatter.format(format, unwrap(arg, redaction)).getMessage();
    }

    /**
     * Same as {@link #format(Redaction, String, Object)}, for an argument statically known to be {@link Redactable}.
     * This overload skips the type check of the generic one.
     */
    public static String format(Redaction redaction, String format, @Nullable Redactable arg)
    {
        return MessageFormatter.format(format, arg == null ? null : arg.toString(redaction)).getMessage();
    }

    /**
     * Formats a message with two arguments.
     *
     * @see #format(Redaction, String, Object)
     */
    public static String format(Redaction redaction, String format, @Nullable Object arg1, @Nullable Object arg2)
    {
        return MessageFormatter.format(format, unwrap(arg1, redaction), unwrap(arg2, redaction)).getMessage();
    }

    /**
     * Formats a message with three arguments.
     *
     * @see #format(Redaction, String, Object)
     */
    public static String format(Redaction redaction, String format, @Nullable Object arg1, @Nullable Object arg2, @Nullable Object arg3)
    {
        return MessageFormatter.arrayFormat(format, new Object[]{ unwrap(arg1, redaction),
                                                                  unwrap(arg2, redaction),
                                                                  unwrap(arg3, redaction) }).getMessage();
    }

    /**
     * Formats a message with any number of arguments.
     *
     * @see #format(Redaction, String, Object)
     */
    public static String format(Redaction redaction, String format, Object... args)
    {
        if (args == null)
            return MessageFormatter.arrayFormat(format, null).getMessage();

        Object[] unwrapped = new Object[args.length];
        for (int i = 0; i < args.length; i++)
            unwrapped[i] = unwrap(args[i], redaction);
        return MessageFormatter.arrayFormat(format, unwrapped).getMessage();
    }

    private static Object unwrap(@Nullable Object arg, Redaction redaction)
    {
        return arg instanceof Redactable ? ((Redactable) arg).toString(redaction) : arg;
    }

    /**
     * Redacts a CQL string that has not been parsed, so we can't know where its sensitive data is.
     * Only the leading consecutive CQL reserved keywords are kept, followed by an ellipsis.
     * For example, {@code INSERT  INTO k.t (k) VALUES (1)} is redacted as {@code INSERT INTO ...}.
     *
     * @param cql a CQL query
     * @return the redacted CQL query
     */
    public static String redactUnparsedCQL(String cql)
    {
        if (cql == null || cql.isEmpty())
            return StringUtils.EMPTY;

        StringBuilder redacted = new StringBuilder();
        Matcher words = WORD.matcher(cql);
        boolean reserved = true;
        while (reserved && words.find())
        {
            String word = words.group().toUpperCase(Locale.ROOT);
            reserved = ReservedKeywords.isReserved(word);
            if (reserved)
                redacted.append(word).append(' ');
        }

        return redacted.append("...").toString();
    }

    /**
     * Describes an exception in a way that is safe to be written to logs. Messages of exceptions can contain sensitive
     * data, so only the class of the exception is included, plus the redacted message if the exception provides one.
     *
     * @param t an exception
     * @return a description of the exception without sensitive data
     * @see CassandraException#getRedactedMessage()
     */
    public static String redact(Throwable t)
    {
        String redactedMessage = t instanceof WithRedactedMessage ? ((WithRedactedMessage) t).getRedactedMessage() : null;
        return redactedMessage == null
               ? t.getClass().getSimpleName()
               : t.getClass().getSimpleName() + ": " + redactedMessage;
    }

    /**
     * Something providing a redacted message suitable to be printed in logs or any other unsafe place.
     */
    public interface WithRedactedMessage
    {
        @Nullable
        String getRedactedMessage();
    }
}
