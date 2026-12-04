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

package org.apache.cassandra.index.sai.cql;

import java.util.Arrays;
import java.util.Collection;

import org.junit.After;
import org.junit.Before;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.validation.operations.FieldRestrictionsRandomizedTest;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;

/**
 * The random rows and restrictions of {@link FieldRestrictionsRandomizedTest}, with SAI indexes on a random subset of
 * the fields: the queries are served by the indexes, by the filtering, or by both, and must give the rows of the model
 * whatever the indexes.
 * <p>
 * It runs on several on-disk versions of SAI, from the first one (not row aware), and on SSTables of two versions.
 */
@RunWith(Parameterized.class)
public class UdtFieldIndexRandomizedTest extends FieldRestrictionsRandomizedTest
{
    @Parameterized.Parameter
    public Version version;

    /** The version of the SSTables written after the second flush, {@code null} for the same version. */
    @Parameterized.Parameter(1)
    public Version nextVersion;

    @Parameterized.Parameters(name = "{0} then {1}")
    public static Collection<Object[]> data()
    {
        return Arrays.asList(new Object[]{ Version.AA, null },
                             new Object[]{ Version.BA, null },
                             new Object[]{ Version.DC, null },
                             new Object[]{ Version.LATEST, null },
                             new Object[]{ Version.AA, Version.LATEST });
    }

    @Before
    public void setCurrentVersion()
    {
        SAIUtil.setCurrentVersion(version);
    }

    @After
    public void resetCurrentVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Override
    protected void afterTableCreated()
    {
        for (String path : fieldPaths())
        {
            // without index, the restrictions on the field are filtered
            if (getRandom().nextIntBetween(0, 3) == 0)
                continue;

            // an explicit name: the tester doesn't know the default name of an index on a field
            String name = currentTable() + '_' + path.replace('.', '_') + "_idx";
            createIndex("CREATE INDEX " + name + " ON %s(" + path + ") USING 'sai'");
        }
    }

    @Override
    protected void afterFlush(int count)
    {
        if (count == 2 && nextVersion != null)
            SAIUtil.setCurrentVersion(nextVersion);
    }
}
