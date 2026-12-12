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

package org.apache.cassandra.hints;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

/**
 * The hints file compressions DSE 5.1.51 can build: it resolves a class name without a dot in
 * {@code org.apache.cassandra.io.compress}, and never delivers a file whose compressor it cannot build (an unknown
 * class, an unsupported option or value). It builds {@code LZ4Compressor} with {@code lz4_compressor_type} fast or
 * high and {@code lz4_high_compressor_level} 1 to 17, {@code SnappyCompressor} and {@code DeflateCompressor} with no
 * option. Callers remove {@code crc_check_chance} first: DSE 5.1.51 removes it with a warning. DSE 6.8 and 6.9 have
 * the same compressors, for their hints files and commit log segments ({@link #refusal(String, Map, String)}): the
 * class serves the DSE 6 modes too, despite its name.
 */
public final class Dse51HintsCompression
{
    private static final String COMPRESSOR_PACKAGE = "org.apache.cassandra.io.compress.";
    private static final String LZ4 = "LZ4Compressor";
    private static final String SNAPPY = "SnappyCompressor";
    private static final String DEFLATE = "DeflateCompressor";
    private static final String LZ4_COMPRESSOR_TYPE = "lz4_compressor_type";
    private static final String LZ4_HIGH_COMPRESSOR_LEVEL = "lz4_high_compressor_level";
    public static final String CRC_CHECK_CHANCE = "crc_check_chance";
    private static final Set<String> LZ4_TYPES = Set.of("fast", "high");
    private static final int LZ4_MIN_LEVEL = 1;
    private static final int LZ4_MAX_LEVEL = 17;

    private Dse51HintsCompression()
    {
    }

    /**
     * Why DSE 5.1.51 cannot build this compressor, null when it can. A null value is the option's default; of several
     * refused options, the first by name is named.
     */
    @Nullable
    public static String refusal(@Nullable String className, @Nullable Map<String, ?> options)
    {
        return refusal(className, options, "DSE 5.1");
    }

    /** As {@link #refusal(String, Map)}, for the DSE release {@code release} names in the text. */
    @Nullable
    public static String refusal(@Nullable String className, @Nullable Map<String, ?> options, String release)
    {
        if (className == null || className.isEmpty())
            return "it names no class";
        String simpleName = simpleName(className);
        if (!LZ4.equals(simpleName) && !SNAPPY.equals(simpleName) && !DEFLATE.equals(simpleName))
            return "the class " + className + " is not one " + release + " builds";
        if (options == null)
            return null;
        for (String name : options.keySet()) // not containsKey(null): immutable maps throw on it
            if (name == null)
                return "an option has no name";
        for (Map.Entry<String, ?> option : new TreeMap<String, Object>(options).entrySet())
        {
            String name = option.getKey();
            boolean lz4Option = LZ4_COMPRESSOR_TYPE.equals(name) || LZ4_HIGH_COMPRESSOR_LEVEL.equals(name);
            if (!LZ4.equals(simpleName) || !lz4Option)
                return "the option " + name + " is not one " + simpleName + " supports in " + release;
            String value = option.getValue() == null ? null : String.valueOf(option.getValue());
            if (value == null)
                continue;
            if (LZ4_COMPRESSOR_TYPE.equals(name) && !LZ4_TYPES.contains(value))
                return "the value " + value + " of " + name + " is not fast or high";
            if (LZ4_HIGH_COMPRESSOR_LEVEL.equals(name) && !isLevel(value))
                return "the value " + value + " of " + name + " is not a number from " + LZ4_MIN_LEVEL + " to " +
                       LZ4_MAX_LEVEL;
        }
        return null;
    }

    /** The class name as DSE resolves it in its compressor package; null for a class of another package. */
    @Nullable
    public static String simpleName(String className)
    {
        if (className.indexOf('.') < 0)
            return className;
        return className.startsWith(COMPRESSOR_PACKAGE) ? className.substring(COMPRESSOR_PACKAGE.length()) : null;
    }

    private static boolean isLevel(String value)
    {
        try
        {
            int level = Integer.parseInt(value);
            return level >= LZ4_MIN_LEVEL && level <= LZ4_MAX_LEVEL;
        }
        catch (NumberFormatException e)
        {
            return false;
        }
    }
}
