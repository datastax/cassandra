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

package org.apache.cassandra.db;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.db.ExpirationDateOverflowHandling.ExpirationDateOverflowPolicy;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The limit of deletion and expiration times per storage compatibility mode: 2106 only in NONE, 2038 in every other
 * mode, UPGRADING included, whatever the messaging version of the peers.
 */
public class ExpirationDateOverflowHandlingTest
{
    private static TableMetadata table;

    private StorageCompatibilityMode mode;
    private ExpirationDateOverflowPolicy policy;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        table = TableMetadata.builder("ks", "t").addPartitionKeyColumn("k", Int32Type.instance).build();
    }

    @Before
    public void saveSettings()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        policy = ExpirationDateOverflowHandling.policy;
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ExpirationDateOverflowHandling.policy = policy;
    }

    @Test
    public void testMaxDeletionTimePerMode()
    {
        for (StorageCompatibilityMode m : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(m);
            assertThat(CellData.getVersionedMaxDeletiontionTime())
            .describedAs("mode %s", m)
            .isEqualTo(m == StorageCompatibilityMode.NONE ? CellData.MAX_DELETION_TIME
                                                          : CellData.MAX_DELETION_TIME_2038_LEGACY_CAP);
        }
    }

    @Test
    public void testLongTtlRejectedBeforeNone()
    {
        ExpirationDateOverflowHandling.policy = ExpirationDateOverflowPolicy.REJECT;
        for (StorageCompatibilityMode m : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1,
                                                                          StorageCompatibilityMode.UPGRADING })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(m);
            assertThatThrownBy(() -> ExpirationDateOverflowHandling.maybeApplyExpirationDateOverflowPolicy(table,
                                                                                                           Attributes.MAX_TTL,
                                                                                                           false))
            .describedAs("mode %s", m)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("exceeds maximum supported expiration date of 2038-01-19T03:14:06+00:00");
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        ExpirationDateOverflowHandling.maybeApplyExpirationDateOverflowPolicy(table, Attributes.MAX_TTL, false);
        long now = currentTimeMillis() / 1000;
        assertThat(ExpirationDateOverflowHandling.computeLocalExpirationTime(now, Attributes.MAX_TTL))
        .isEqualTo(now + Attributes.MAX_TTL);
    }

    @Test
    public void testLongTtlCappedBeforeNone()
    {
        ExpirationDateOverflowHandling.policy = ExpirationDateOverflowPolicy.CAP_NOWARN;
        long now = currentTimeMillis() / 1000;
        for (StorageCompatibilityMode m : new StorageCompatibilityMode[]{ StorageCompatibilityMode.HCD_1,
                                                                          StorageCompatibilityMode.UPGRADING })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(m);
            ExpirationDateOverflowHandling.maybeApplyExpirationDateOverflowPolicy(table, Attributes.MAX_TTL, false);
            assertThat(ExpirationDateOverflowHandling.computeLocalExpirationTime(now, Attributes.MAX_TTL))
            .describedAs("mode %s", m)
            .isEqualTo(CellData.MAX_DELETION_TIME_2038_LEGACY_CAP);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertThat(ExpirationDateOverflowHandling.computeLocalExpirationTime(now, Attributes.MAX_TTL))
        .isEqualTo(now + Attributes.MAX_TTL);
    }
}
