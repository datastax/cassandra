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

package org.apache.cassandra.tools.dsepreflight;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.schema.DseFlushedSystemTablesTestBase;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The check of the rollback in place takes the sstables of {@code system} and {@code system_schema} as a node in the
 * DSE 5.1 mode flushes them, after the writers of its local system tables ran, as DSE 5.1.51's: a node of DSE 5.1.51
 * whose {@code system} keyspace is that node's, and whose {@code system_schema} holds that node's sstables next to
 * DSE's, blocks only on the batch the writers left, and the files of this software's own tables are removed. A schema
 * change run in the mode with {@code allow_ddl} writes {@code system_schema.tables} as this software defines it, which
 * the check refuses.
 */
public class Dse51RollbackInPlaceOfAFlushedNodeTest extends DseFlushedSystemTablesTestBase
{
    /** Added to the generations of the node's sstables, above those of DSE's in the fixture. */
    private static final int GENERATION_OFFSET = 800000;

    private static final String REFUSED = "sstables of system and system_schema whose serialization header DSE " +
                                          "5.1.51's definition of their table does not match: ";

    private static WithProperties allowDdl;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void setUpClass()
    {
        // the schema is frozen in the mode: the table of the writers and its TRUNCATE need the property
        allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BigFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void clearAllowDdl()
    {
        allowDdl.close();
    }

    @Test
    public void theSystemTablesTheModeFlushesAreThoseDse51Reads() throws Throwable
    {
        List<ColumnFamilyStore> stores = new ArrayList<>();
        for (String keyspace : List.of(SchemaConstants.SYSTEM_KEYSPACE_NAME, SchemaConstants.SCHEMA_KEYSPACE_NAME))
            stores.addAll(Keyspace.open(keyspace).getColumnFamilyStores());
        // no compaction rewrites the sstables while they are copied
        for (ColumnFamilyStore cfs : stores)
            cfs.disableAutoCompaction();
        CompactionManager.instance.waitForCessation(stores, sstable -> true);
        runTheWriters();
        for (ColumnFamilyStore cfs : stores)
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath().toRealPath());
        // the node's system keyspace, and its system_schema sstables next to DSE's
        Dse51RollbackInspectionTest.deleteTree(node.data.resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME));
        List<String> copied = new ArrayList<>();
        for (ColumnFamilyStore cfs : stores)
            for (SSTableReader sstable : cfs.getLiveSSTables())
                copied.addAll(copy(sstable, node));
        // sstable_activity: a partition key of several columns
        for (String table : List.of("local", "peers", "paxos", "compaction_history", "batches", "peers_v2",
                                    "sstable_activity"))
            assertThat(copied).anyMatch(f -> f.contains("/system/" + table + '-') && f.endsWith("-Data.db"));
        assertThat(copied).anyMatch(f -> f.contains("/system_schema/") && f.endsWith("-Data.db"));
        Files.createDirectories(node.root.resolve("var").resolve("saved_caches"));
        Files.write(node.metadata.resolve(DseUpgradeMarker.FILE_NAME), new byte[0]);

        // the CREATE TABLE of the writers, run with allow_ddl, wrote system_schema.tables as this software defines it
        Path json = temporaryFolder.getRoot().toPath().resolve("rollback.json");
        DsePreflightTest.Run withDdl = DsePreflightTest.run(json, node.rollbackCheckArgs("--in-place"));
        assertThat(withDdl.codes(Finding.Severity.BLOCKING)).as("%s%s", withDdl.out, withDdl.err)
                                                            .containsExactlyInAnyOrder("SSTABLE_HEADER",
                                                                                       "PENDING_BATCHES");
        List<String> tables = copied.stream()
                                    .filter(f -> f.contains("/system_schema/tables-") && f.endsWith("-Data.db"))
                                    .map(f -> Path.of(f).getFileName().toString())
                                    .collect(Collectors.toList());
        // one sstable of system_schema.tables, so one entry in the message
        assertThat(tables).hasSize(1);
        assertThat(withDdl.messages("SSTABLE_HEADER"))
        .isEqualTo(REFUSED + "system_schema.tables " + tables.get(0) + " (column additional_write_policy, which DSE " +
                   "5.1.51 does not have)");

        // without the schema change, the node's system tables are DSE 5.1.51's
        for (String file : copied)
            if (file.contains("/system_schema/tables-"))
                Files.delete(Path.of(file));
        DsePreflightTest.Run run = DsePreflightTest.run(json, node.rollbackCheckArgs("--in-place"));
        assertThat(run.codes(Finding.Severity.BLOCKING)).as("%s%s", run.out, run.err)
                                                        .containsExactly("PENDING_BATCHES");
        assertThat(run.messages("PENDING_BATCHES"))
        .isEqualTo("batches in system.batches, which the drain does not replay: 1");
        // this software's own tables are removed
        List<String> toRemove = new ArrayList<>();
        for (Object file : (List<?>) run.report.inputs.get("to_remove"))
            toRemove.add(String.valueOf(file));
        assertThat(toRemove).anyMatch(f -> f.contains("/peers_v2-") && f.endsWith("-Data.db"));

        // a secondary index built in the mode: system.IndexInfo, which this software defines with a value blob where
        // DSE's compact table has an empty value, but whose rows the mode writes without a value
        ColumnFamilyStore builtIndexes = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                                                 .getColumnFamilyStore(SystemKeyspace.BUILT_INDEXES);
        Set<SSTableReader> before = new HashSet<>(builtIndexes.getLiveSSTables());
        SystemKeyspace.setIndexBuilt(KEYSPACE, "an_index");
        // the tests do not flush the system tables themselves
        builtIndexes.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        List<String> built = new ArrayList<>();
        for (SSTableReader sstable : builtIndexes.getLiveSSTables())
        {
            if (!before.contains(sstable))
            {
                assertThat(sstable.header.columns().regulars).isEmpty();
                built.addAll(copy(sstable, node));
            }
        }
        assertThat(built).anyMatch(f -> f.contains("/system/IndexInfo-") && f.endsWith("-Data.db"));
        DsePreflightTest.Run withIndex = DsePreflightTest.run(json, node.rollbackCheckArgs("--in-place"));
        assertThat(withIndex.codes(Finding.Severity.BLOCKING)).as("%s%s", withIndex.out, withIndex.err)
                                                              .containsExactly("PENDING_BATCHES");

        // the writers' Paxos rows carry the TTL of paxos_state_purging legacy; a proposal saved without it, as the
        // Paxos paths save one under the other settings, is refused
        ColumnFamilyStore paxos = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                                          .getColumnFamilyStore(SystemKeyspace.PAXOS);
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 8)
                                                               .timestamp(FBUtilities.timestampMicros());
        builder.row(8).add("v", 8);
        PartitionUpdate update = builder.build();
        Ballot ballot = Ballot.atUnixMicrosWithLsb(FBUtilities.timestampMicros(), 0, Ballot.Flag.GLOBAL);
        SystemKeyspace.savePaxosProposal(new Commit.Proposal(ballot, update));
        copyFlushed(paxos, node);
        DsePreflightTest.Run withoutTtl = DsePreflightTest.run(json, node.rollbackCheckArgs("--in-place"));
        assertThat(withoutTtl.codes(Finding.Severity.BLOCKING)).as("%s%s", withoutTtl.out, withoutTtl.err)
                                                               .containsExactlyInAnyOrder("PENDING_BATCHES",
                                                                                          "PAXOS_WITHOUT_TTL");
        assertThat(withoutTtl.messages("PAXOS_WITHOUT_TTL"))
        .isEqualTo("system.paxos holds cells written without a TTL, which DSE 5.1.51 never purges");
        // the rollback from the snapshot replaces system.paxos
        DsePreflightTest.Run fromTheSnapshot = DsePreflightTest.run(json, node.rollbackCheckArgs());
        assertThat(fromTheSnapshot.codes(Finding.Severity.BLOCKING))
        .as("%s%s", fromTheSnapshot.out, fromTheSnapshot.err)
        .containsExactlyInAnyOrder("SNAPSHOT_MISSING", "PENDING_BATCHES");

        // deleted, the row is no longer read
        QueryProcessor.executeInternal("DELETE FROM system." + SystemKeyspace.PAXOS + " WHERE row_key = ? AND " +
                                       "cf_id = ?", update.partitionKey().getKey(), update.metadata().id.asUUID());
        copyFlushed(paxos, node);
        DsePreflightTest.Run deleted = DsePreflightTest.run(json, node.rollbackCheckArgs("--in-place"));
        assertThat(deleted.codes(Finding.Severity.BLOCKING)).as("%s%s", deleted.out, deleted.err)
                                                            .containsExactly("PENDING_BATCHES");
    }

    /** Flushes {@code cfs} and copies its new sstables to {@code node}. */
    private static void copyFlushed(ColumnFamilyStore cfs, Dse51NodeFixture node) throws IOException
    {
        Set<SSTableReader> before = new HashSet<>(cfs.getLiveSSTables());
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            if (!before.contains(sstable))
                copy(sstable, node);
    }

    /** Copies the components of {@code sstable} to the same table of {@code node}, under a generation above DSE's. */
    private static List<String> copy(SSTableReader sstable, Dse51NodeFixture node) throws IOException
    {
        Path directory = sstable.descriptor.directory.toPath();
        Path target = Files.createDirectories(node.data.resolve(sstable.getKeyspaceName())
                                                       .resolve(directory.getFileName()));
        String prefix = sstable.descriptor.baseFile().name() + '-';
        int generation = GENERATION_OFFSET + Integer.parseInt(sstable.descriptor.id.toString());
        String renamed = prefix.replace("-" + sstable.descriptor.id + "-", "-" + generation + "-");
        List<String> copied = new ArrayList<>();
        try (Stream<Path> files = Files.list(directory))
        {
            for (Path file : files.filter(f -> f.getFileName().toString().startsWith(prefix))
                                  .collect(Collectors.toList()))
                copied.add(Files.copy(file, target.resolve(file.getFileName().toString().replace(prefix, renamed)))
                                .toString());
        }
        return copied;
    }

    /** The tables of this software DSE 5.1.51 does not have are those the rollback in place removes. */
    @Test
    public void theOwnTablesAreThoseDse51DoesNotHave()
    {
        Set<String> own = new TreeSet<>();
        for (TableMetadata table : SystemKeyspace.metadata().tables)
            own.add(table.name);
        // a directory of files, not a table
        own.add(SystemKeyspace.PAXOS_REPAIR_STATE);
        own.removeAll(Dse51RollbackInspection.DSE_51_SYSTEM_TABLES);
        assertThat(own).isEqualTo(Dse51RollbackInspection.OWN_SYSTEM_TABLES);
        Set<String> ownSchema = new TreeSet<>(SchemaKeyspaceTables.ALL);
        ownSchema.removeAll(Dse51RollbackInspection.DSE_51_SCHEMA_TABLES);
        assertThat(ownSchema).isEqualTo(Dse51RollbackInspection.OWN_SCHEMA_TABLES);
    }
}
