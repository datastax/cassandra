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

package org.apache.cassandra.tools;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.commons.io.FileUtils;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.tools.ToolRunner.ToolResult;
import org.apache.cassandra.utils.JsonUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * sstabledump of a view of DSE's format, whose hidden columns have cells with empty values of types that refuse them:
 * it prints them without failing.
 */
public class SSTableExportDseViewTest extends OfflineToolUtils
{
    @BeforeClass
    public static void loadConfiguration()
    {
        DatabaseDescriptor.toolInitialization();
    }

    @Test
    public void testHiddenColumns() throws IOException
    {
        for (DseViewsNode node : new DseViewsNode[]{ DseViewsNode.DSE_6_8_66, DseViewsNode.DSE_6_9_26 })
        {
            String data = copy(node, "t2_keyonly");
            ToolResult tool = ToolRunner.invokeClass(SSTableExport.class, data);
            tool.assertOnCleanExit();
            int udts = 0;
            int lists = 0;
            for (JsonNode partition : JsonUtils.JSON_OBJECT_MAPPER.readTree(tool.getStdout()))
            {
                for (JsonNode row : partition.get("rows"))
                {
                    for (JsonNode cell : row.get("cells"))
                    {
                        if (!cell.has("value"))
                            continue;
                        JsonNode value = cell.get("value");
                        // an empty value a type reads is printed as that type prints it, as a frozen UDT with null
                        // fields or a time as null; one it doesn't read as an empty string
                        String name = cell.get("name").textValue();
                        if (name.equals(ColumnIdentifier.maybeQuote(".fu")))
                        {
                            assertThat(value.get("street").isNull()).isTrue();
                            assertThat(value.get("since").isNull()).isTrue();
                            udts++;
                        }
                        else if (name.equals(ColumnIdentifier.maybeQuote(".fl")))
                        {
                            assertThat(value.textValue()).isEmpty();
                            lists++;
                        }
                        else if (value.isTextual())
                        {
                            assertThat(value.textValue()).describedAs(cell.toString()).isIn("", "null");
                        }
                    }
                }
            }
            assertThat(udts).isPositive();
            assertThat(lists).isPositive();

            ToolResult debug = ToolRunner.invokeClass(SSTableExport.class, data, "-d");
            debug.assertOnCleanExit();
            assertThat(debug.getStdout()).contains("[.d= ts=", "[.fl= ts=");
        }
    }

    private static String copy(DseViewsNode node, String view) throws IOException
    {
        Path source;
        try (Stream<Path> tables = Files.list(DseFixtures.viewsNodeDirectory(node).resolve("v")))
        {
            source = tables.filter(table -> table.getFileName().toString().startsWith(view + '-')).findFirst().get();
        }
        File target = new File("build/test/cassandra/data/dse_views/" + source.getFileName());
        if (target.exists())
            target.deleteRecursive();
        FileUtils.copyDirectory(source.toFile(), target.toJavaIOFile());
        try (Stream<Path> files = Files.list(target.toPath()))
        {
            return files.filter(file -> file.toString().endsWith("-Data.db")).findFirst().get().toString();
        }
    }
}
