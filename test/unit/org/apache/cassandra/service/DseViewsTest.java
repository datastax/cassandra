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

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ViewAbstractTest;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The start check of materialized views in the DSE modes: a view this node has built starts, one without its built
 * marker is refused, and nothing is checked outside the modes.
 */
public class DseViewsTest extends ViewAbstractTest
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void testBuiltMarker() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT k, v FROM %s " +
                                 "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertThat(refusal()).isNull();

        execute("DELETE FROM system.built_views WHERE keyspace_name = ? AND view_name = ?", keyspace(), view);
        assertThat(refusal()).isEqualTo("storage_compatibility_mode DSE_6_8 refuses starting with " +
                                        "these materialized views: this node can't maintain them; drop them on DSE, " +
                                        "or let an unfinished build end there, as the preflight report says; " +
                                        "found: [materialized view " + keyspace() + '.' + view +
                                        " is not built on this node]");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        assertThat(refusal()).isNull();
    }

    private static String refusal()
    {
        try
        {
            DseViews.verifyAtStartup();
            return null;
        }
        catch (StartupException e)
        {
            assertThat(e.returnCode).isEqualTo(StartupException.ERR_WRONG_CONFIG);
            return e.getMessage();
        }
    }
}
