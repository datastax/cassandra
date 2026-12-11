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

package org.apache.cassandra.repair.purge;

import java.util.List;

import com.google.common.collect.Iterables;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.utils.ByteBufferUtil.EMPTY_BYTE_BUFFER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Reads are not subject to the repair purge rule: they drop the tombstones past gc grace, and leave them out of the
 * repaired data digest, whatever repairs have covered.
 */
public class RepairCoveredPurgeReadTest extends CQLTester
{
    @Rule
    public final ExternalResource flag = flagOn();

    @Before
    public void replicateAtTwo()
    {
        // at replication factor 1 the table would be unrestricted
        schemaChange(alterReplicationFactor(KEYSPACE, 2));
    }

    @Test
    public void readsPurgeUncoveredTombstonesAsWithOptionOff() throws Throwable
    {
        readsPurgeTombstonesPastGcGrace(true);
        readsPurgeTombstonesPastGcGrace(false);
    }

    private void readsPurgeTombstonesPastGcGrace(boolean onlyPurgeRepairCovered) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0 AND " +
                    compaction(onlyPurgeRepairCovered));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        // with the option, this node, in no ring here, covers nothing, so compaction would purge none of the deletions
        if (onlyPurgeRepairCovered)
            assertEquals(RepairPurgeHistory.NEVER, cfs.repairPurgeBound().minCoveredBefore());
        else
            assertSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE FROM %s WHERE k = 2 AND c = 1");
        execute("DELETE FROM %s WHERE k = 3 AND c >= 1 AND c <= 5");
        Util.flush(cfs);
        // only repaired sstables contribute to the repaired data digest
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        sstable.descriptor.getMetadataSerializer().mutateRepairMetadata(sstable.descriptor, 111, null, false);
        sstable.reloadSSTableMetadata();

        // not yet past gc grace: the tombstones are read and digested
        ReadCommand command = Util.cmd(cfs).withNowInSeconds(sstable.getMinLocalDeletionTime()).build();
        try (ReadExecutionController controller = command.executionController(true))
        {
            List<Partition> partitions = Util.getAllUnfiltered(command, controller);
            assertEquals(3, partitions.size());
            assertNotEquals(EMPTY_BYTE_BUFFER, controller.getRepairedDataDigest());
        }

        // past gc grace, and covered by no repair: purged from the result and from the digest all the same
        command = Util.cmd(cfs).withNowInSeconds(sstable.getMaxLocalDeletionTime() + 60).build();
        try (ReadExecutionController controller = command.executionController(true))
        {
            List<Partition> partitions = Util.getAllUnfiltered(command, controller);
            assertTrue(partitions.isEmpty());
            assertEquals(EMPTY_BYTE_BUFFER, controller.getRepairedDataDigest());
        }
    }
}
