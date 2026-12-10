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

import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The access-control check in {@code DSE_5_1} on the {@code role_permissions} table DSE 5.1 has, without the
 * {@code restricted} and {@code grantables} columns of DSE 6, with the grant and the table extension of the DSE 5.1.51
 * fixtures ({@code test/data/dse-compat/schema/dse-5.1.51}).
 */
public class DseAccessControlCheckDse51Test extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpAuth()
    {
        requireAuthentication();
    }

    @Before
    public void setUp()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        TableMetadata table = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                               AuthKeyspace.ROLE_PERMISSIONS);
        assertThat(table.getColumn(ColumnIdentifier.getInterned(DseAccessControlCheck.RESTRICTED_COLUMN, true)))
        .isNull();
        assertThat(table.getColumn(ColumnIdentifier.getInterned(DseAccessControlCheck.GRANTABLES_COLUMN, true)))
        .isNull();
    }

    @After
    public void tearDown() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        execute("DELETE FROM system_auth.role_permissions WHERE role = ?", "reader");
    }

    @Test
    public void theControlsOfDse51RefuseTheStart() throws Throwable
    {
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES (?, ?, ?)",
                "reader", "rows/EU/data/test_ks/rlac", Set.of("SELECT"));
        String table = createTable("CREATE TABLE %s (region text PRIMARY KEY) " +
                                   "WITH extensions = {'DSE_RLACA': 0x726567696f6e}");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatThrownBy(DseAccessControlCheck::verifyAtStartup)
        .isInstanceOf(StartupException.class)
        .hasMessage("storage_compatibility_mode DSE_5_1 refuses starting with DSE access controls: this software " +
                    "does not enforce them; found: [row-level grant role 'reader' on rows/EU/data/test_ks/rlac: " +
                    "[SELECT], table " + KEYSPACE + '.' + table + " restricted to rows]");
    }
}
