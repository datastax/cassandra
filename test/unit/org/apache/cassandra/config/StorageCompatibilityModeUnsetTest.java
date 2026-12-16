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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.index.sai.disk.format.Version;

import static org.apache.cassandra.config.StorageCompatibilityModeForks.run;

/**
 * What a tool or client writes without a configured storage mode. The mode of a node whose cassandra.yaml has no
 * {@code storage_compatibility_mode} comes from {@code -Dcassandra.test.storage_compatibility_mode} (default
 * {@code HCD_1}): each case runs in a JVM of its own started with it, whatever the test target sets.
 */
public class StorageCompatibilityModeUnsetTest
{
    /** A tool reading a cassandra.yaml without the key writes as a node with that file, in {@code HCD_1}. */
    @Test
    public void toolWritesAsANodeInHcd1()
    {
        run(ToolInHcd1.class, "HCD_1");
    }

    /** The same tool, where a node with that file runs in {@code NONE}, as in the latest and oa test targets. */
    @Test
    public void toolWritesAsANodeInNone()
    {
        run(ToolInNone.class, "NONE");
    }

    /** A client reads no cassandra.yaml, so it has no node to follow: without its property it writes as in NONE. */
    @Test
    public void clientWritesAsInNone()
    {
        run(ClientWithoutMode.class, "HCD_1");
    }

    /** Runs only through {@link #toolWritesAsANodeInHcd1()}. */
    public static class ToolInHcd1 extends StorageCompatibilityModeWritersTester
    {
        @BeforeClass
        public static void initialize() throws Exception
        {
            toolInitialization(null, "big", true);
        }

        @Override
        protected String sstableVersion()
        {
            return "big-nb";
        }

        @Override
        protected Version saiVersion()
        {
            return Version.EC;
        }

        @Override
        protected String schemaMemtableType()
        {
            return "frozen<map<text, text>>";
        }

        @Override
        protected boolean compactionHistoryHasProperties()
        {
            return false;
        }
    }

    /** Runs only through {@link #toolWritesAsANodeInNone()}. */
    public static class ToolInNone extends StorageCompatibilityModeWritersTester
    {
        @BeforeClass
        public static void initialize() throws Exception
        {
            toolInitialization(null, "big", true);
        }

        @Override
        protected String sstableVersion()
        {
            return "big-oa";
        }

        @Override
        protected Version saiVersion()
        {
            return Version.GA;
        }

        @Override
        protected boolean limitsExpirationsTo2038()
        {
            return false;
        }

        @Override
        protected String schemaMemtableType()
        {
            return "text";
        }

        @Override
        protected boolean compactionHistoryHasProperties()
        {
            return true;
        }
    }

    /** Runs only through {@link #clientWritesAsInNone()}. */
    public static class ClientWithoutMode extends StorageCompatibilityModeWritersTester
    {
        @BeforeClass
        public static void initialize() throws Exception
        {
            clientInitialization(null);
        }

        @Override
        protected String sstableVersion()
        {
            return "bti-cc";
        }

        @Override
        protected Version saiVersion()
        {
            return Version.GA;
        }

        @Override
        protected boolean limitsExpirationsTo2038()
        {
            return false;
        }

        @Override
        protected String schemaMemtableType()
        {
            return "text";
        }

        @Override
        protected boolean compactionHistoryHasProperties()
        {
            return true;
        }
    }
}
