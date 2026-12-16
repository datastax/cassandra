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

package org.apache.cassandra.config;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.runner.JUnitCore;
import org.junit.runner.Request;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CONFIG;
import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.JAVA_CLASS_PATH;
import static org.apache.cassandra.config.CassandraRelevantProperties.JAVA_HOME;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs a test class in a JVM of its own, where a node without a configured mode runs in the given one. The test runner
 * loads {@code DatabaseDescriptor}, which reads {@code -Dcassandra.test.storage_compatibility_mode}, before any test
 * class, so a test cannot set that property in its own JVM.
 */
final class StorageCompatibilityModeForks
{
    private StorageCompatibilityModeForks()
    {
    }

    static void run(Class<?> testClass, String nodeMode)
    {
        List<String> command = new ArrayList<>();
        command.add(Paths.get(JAVA_HOME.getString(), "bin", "java").toString());
        for (String argument : ManagementFactory.getRuntimeMXBean().getInputArguments())
        {
            // not the settings set here, a debugger or a coverage agent
            boolean skipped = argument.startsWith("-D" + TEST_STORAGE_COMPATIBILITY_MODE.getKey() + '=')
                              || argument.startsWith("-D" + CASSANDRA_CONFIG.getKey() + '=')
                              || argument.startsWith("-D" + CLIENT_STORAGE_COMPATIBILITY_MODE.getKey() + '=')
                              || argument.startsWith("-Dsuitename=")
                              || argument.startsWith("-agentlib:jdwp")
                              || argument.startsWith("-javaagent:") && !argument.contains("jamm");
            if (!skipped)
                command.add(argument);
        }
        command.add("-D" + TEST_STORAGE_COMPATIBILITY_MODE.getKey() + '=' + nodeMode);
        command.add("-Dsuitename=" + testClass.getSimpleName());
        command.add("-cp");
        command.add(JAVA_CLASS_PATH.getString());
        command.add(JUnitCore.class.getName());
        command.add(testClass.getName());

        Process process = null;
        Path output = null;
        try
        {
            output = Files.createTempFile(testClass.getSimpleName(), ".out");
            process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
            boolean exited = process.waitFor(120, TimeUnit.SECONDS);
            String text = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
            assertThat(exited).as(text).isTrue();
            assertThat(process.exitValue()).as(text).isZero();
            int tests = Request.aClass(testClass).getRunner().testCount();
            assertThat(text).contains("OK (" + tests + (tests == 1 ? " test)" : " tests)"));
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
        finally
        {
            if (process != null && process.isAlive())
                process.destroyForcibly();
            if (output != null)
                output.toFile().delete();
        }
    }
}
