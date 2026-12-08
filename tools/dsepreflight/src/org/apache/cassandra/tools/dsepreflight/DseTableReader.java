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
import java.nio.ByteBuffer;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Reads the rows of one table from a node's sstables, offline and read-only: those of the data directories or of a
 * snapshot, or one sstable on its own ({@link #readSSTable}). Only trie sstables of committed transactions
 * ({@link LifecycleTransaction#getFiles}) are opened, without validation, which neither rebuilds nor saves any
 * component; the big sstables of a DSE 5.1 node are opened from scratch copies ({@link #readBig}). The table is
 * described by the serialization headers of its sstables (the union of their columns, with the types they were
 * written with), so that a column DSE has and this software does not, such as the {@code restricted} set of DSE's
 * {@code system_auth.role_permissions}, is read too; the primary key columns are named by the caller.
 * Sstables read together are merged as a node merges them, so rows deleted later are not returned.
 */
final class DseTableReader
{
    private static final Logger logger = LoggerFactory.getLogger(DseTableReader.class);

    /** The table id at the end of the name of a table directory. */
    private static final Pattern TABLE_ID = Pattern.compile("[0-9a-f]{32}");
    /** The components of a big sstable a scratch copy copies; the others it links. */
    private static final List<Component> COPIED = List.of(Components.TOC, Components.STATS,
                                                          BigFormat.Components.SUMMARY, Components.FILTER,
                                                          Components.COMPRESSION_INFO, Components.DIGEST,
                                                          Components.CRC);
    private static final List<Component> LINKED = List.of(Components.DATA, BigFormat.Components.PRIMARY_INDEX);

    private DseTableReader()
    {
    }

    /** The rows of a table, and the sstables they were read from. */
    static final class TableRows
    {
        final List<UntypedResultSet.Row> rows;
        final List<String> sstables;
        /** whether a directory of the table, or its snapshot directory when one is given, exists */
        final boolean found;

        TableRows(List<UntypedResultSet.Row> rows, List<String> sstables, boolean found)
        {
            this.rows = rows;
            this.sstables = sstables;
            this.found = found;
        }
    }

    /**
     * Reads every live row of {@code keyspace.table} from the data directories.
     *
     * @param clustering the clustering columns; more in an sstable are named {@code clustering<n>}
     * @throws IOException when an sstable cannot be read or is not in a trie format; RuntimeException, not decoded
     */
    static TableRows read(List<File> dataDirectories, String keyspace, String table, List<String> partitionKey,
                          List<String> clustering) throws IOException
    {
        return read(dataDirectories, null, keyspace, table, partitionKey, clustering);
    }

    /**
     * As {@link #read(List, String, String, List, List)}, from the snapshot {@code snapshot} of the table instead when
     * it is not null; the table is {@link TableRows#found} when its snapshot directory exists.
     */
    static TableRows read(List<File> dataDirectories, @Nullable String snapshot, String keyspace, String table,
                          List<String> partitionKey, List<String> clustering) throws IOException
    {
        return read(dataDirectories, snapshot, keyspace, table, partitionKey, clustering, false);
    }

    /**
     * As {@link #read(List, String, String, List, List)}, from the big sstables of a DSE 5.1 node: each is opened from
     * a scratch copy ({@link #scratchCopy}), deleted once read; an sstable of another format is refused.
     */
    static TableRows readBig(List<File> dataDirectories, String keyspace, String table, List<String> partitionKey,
                             List<String> clustering) throws IOException
    {
        return read(dataDirectories, null, keyspace, table, partitionKey, clustering, true);
    }

    /** As {@link #read(List, String, String, String, List, List)}; of big sstables, as {@link #readBig}, if big. */
    static TableRows read(List<File> dataDirectories, @Nullable String snapshot, String keyspace, String table,
                          List<String> partitionKey, List<String> clustering, boolean big) throws IOException
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        TableRows read = read(dataDirectories, snapshot, keyspace, table, partitionKey, clustering, big,
                              (row, cells) -> rows.add(row));
        return new TableRows(rows, read.sstables, read.found);
    }

    /**
     * As {@link #readBig(List, String, String, List, List)}, passing each live row to {@code consumer} instead of
     * keeping it.
     */
    static void readBig(List<File> dataDirectories, String keyspace, String table, List<String> partitionKey,
                        List<String> clustering, BiConsumer<UntypedResultSet.Row, Row> consumer) throws IOException
    {
        read(dataDirectories, null, keyspace, table, partitionKey, clustering, true, consumer);
    }

    private static TableRows read(List<File> dataDirectories, @Nullable String snapshot, String keyspace, String table,
                                  List<String> partitionKey, List<String> clustering, boolean big,
                                  BiConsumer<UntypedResultSet.Row, Row> consumer) throws IOException
    {
        List<Descriptor> descriptors = new ArrayList<>();
        boolean found = descriptors(dataDirectories, snapshot, keyspace, table, descriptors);
        List<String> names = new ArrayList<>(descriptors.size());
        for (Descriptor descriptor : descriptors)
            names.add(descriptor.baseFile().toString());
        if (descriptors.isEmpty())
            return new TableRows(List.of(), names, found);
        Path scratch = null;
        try
        {
            List<Descriptor> readable = new ArrayList<>(descriptors.size());
            for (Descriptor descriptor : descriptors)
            {
                if (!big)
                {
                    checkTrieFormat(descriptor);
                    readable.add(descriptor);
                    continue;
                }
                checkBigFormat(descriptor);
                if (scratch == null)
                    scratch = Files.createTempDirectory("dsepreflight-");
                readable.add(scratchCopy(descriptor, scratch.resolve(Integer.toString(readable.size()))));
            }
            TableMetadata metadata = metadataFromHeaders(keyspace, table, readable, partitionKey, clustering);
            rows(readable, metadata, consumer);
            return new TableRows(List.of(), names, found);
        }
        finally
        {
            if (scratch != null)
                deleteScratch(scratch);
        }
    }

    /** Deletes a scratch directory without following its links; what is left is logged, the rows are kept. */
    private static void deleteScratch(Path scratch)
    {
        // the readers released are tidied asynchronously, and the tidy opens their files
        LifecycleTransaction.waitForDeletions();
        try
        {
            Files.walkFileTree(scratch, new SimpleFileVisitor<>()
            {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException
                {
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path directory, IOException e) throws IOException
                {
                    Files.delete(directory);
                    return FileVisitResult.CONTINUE;
                }
            });
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("Could not delete the scratch directory {}: {}", scratch, e.toString());
        }
    }

    /**
     * A copy of a big sstable in {@code directory}: opening one in place can delete its {@code Summary.db} or write
     * its {@code TOC.txt}. The small components are copied, {@code Data.db} and {@code Index.db} linked.
     */
    private static Descriptor scratchCopy(Descriptor descriptor, Path directory) throws IOException
    {
        Path tableDirectory = Files.createDirectories(directory.resolve(descriptor.ksname)
                                                               .resolve(descriptor.directory.name()));
        Descriptor copy = new Descriptor(descriptor.version, new File(tableDirectory), descriptor.ksname,
                                         descriptor.cfname, descriptor.id);
        for (Component component : COPIED)
        {
            Path source = descriptor.fileFor(component).toPath();
            if (Files.isRegularFile(source))
                Files.copy(source, copy.fileFor(component).toPath());
        }
        for (Component component : LINKED)
        {
            Path source = descriptor.fileFor(component).toPath();
            if (Files.isRegularFile(source))
                Files.createSymbolicLink(copy.fileFor(component).toPath(), source.toAbsolutePath());
        }
        return copy;
    }

    /**
     * Passes every live row of one sstable, described by its own serialization header, to {@code consumer} with its
     * live cells, one at a time; a big one ({@code big}) is read from a scratch copy, as {@link #readBig} reads.
     *
     * @throws IOException when the sstable cannot be read or is not in the format; RuntimeException, not decoded
     */
    static void readSSTable(Descriptor descriptor, boolean big, List<String> partitionKey, List<String> clustering,
                            BiConsumer<UntypedResultSet.Row, Row> consumer) throws IOException
    {
        if (!big)
        {
            checkTrieFormat(descriptor);
            rows(List.of(descriptor), metadataFromHeaders(descriptor.ksname, descriptor.cfname, List.of(descriptor),
                                                          partitionKey, clustering), consumer);
            return;
        }
        checkBigFormat(descriptor);
        Path scratch = Files.createTempDirectory("dsepreflight-");
        try
        {
            Descriptor copy = scratchCopy(descriptor, scratch.resolve("0"));
            rows(List.of(copy), metadataFromHeaders(descriptor.ksname, descriptor.cfname, List.of(copy), partitionKey,
                                                    clustering), consumer);
        }
        finally
        {
            deleteScratch(scratch);
        }
    }

    private static void checkBigFormat(Descriptor descriptor) throws IOException
    {
        if (!BigFormat.is(descriptor.version.format))
            throw new IOException(descriptor.baseFile() + " is in the " + descriptor.version.format.name() +
                                  " format, which DSE 5.1 does not write");
    }

    /** Only trie sstables are opened in place: opening a big one may delete its Summary.db or rewrite its TOC.txt. */
    private static void checkTrieFormat(Descriptor descriptor) throws IOException
    {
        if (!(descriptor.version.format instanceof BtiFormat))
            throw new IOException(descriptor.baseFile() + " is in the " + descriptor.version.format.name() +
                                  " format, which this tool does not read");
    }

    /** The descriptors of the sstables of committed transactions in one directory: of a table, or a snapshot. */
    static List<Descriptor> sstablesIn(File directory)
    {
        List<Descriptor> descriptors = new ArrayList<>();
        // an unreadable transaction log fails the read: the schema must be exact, and HCD 2.0 would fail on it too
        for (File dataFile : committedFiles(directory, DseTableReader::isFinalDataFile))
            descriptors.add(Descriptor.fromFileWithComponent(dataFile, false).left);
        return descriptors;
    }

    /**
     * The files of the committed transactions of a directory that {@code filter} accepts; throws for a log it cannot
     * use. The logs are verified as a node in a DSE mode verifies them ({@link DseCompat#writesForDse}: the checks are
     * the same in {@code DSE_5_1} and the DSE 6 modes): the tool runs in {@code NONE}, which refuses remove records DSE
     * writes and the node accepts. The tool runs on one thread, so the configured mode is set around the read only.
     */
    static List<File> committedFiles(File directory, BiPredicate<File, Directories.FileType> filter)
    {
        Config conf = DatabaseDescriptor.getRawConfig();
        StorageCompatibilityMode configured = conf.storage_compatibility_mode;
        conf.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
        try
        {
            return LifecycleTransaction.getFiles(directory.toPath(), filter, Directories.OnTxnErr.THROW);
        }
        finally
        {
            conf.storage_compatibility_mode = configured;
        }
    }

    static boolean isFinalDataFile(File file, Directories.FileType type)
    {
        return type == Directories.FileType.FINAL && file.name().endsWith("-" + Components.DATA.name);
    }

    /** Passes the live rows of the sstables given, merged as a node merges them, to {@code consumer}. */
    private static void rows(List<Descriptor> descriptors, TableMetadata metadata,
                             BiConsumer<UntypedResultSet.Row, Row> consumer) throws IOException
    {
        List<SSTableReader> readers = new ArrayList<>(descriptors.size());
        List<UnfilteredPartitionIterator> scanners = new ArrayList<>(descriptors.size());
        try
        {
            for (Descriptor descriptor : descriptors)
            {
                // components given, so no TOC.txt is written for an sstable without one; no validation, nothing rebuilt
                Set<Component> components = descriptor.fileFor(Components.TOC).exists()
                                            ? TOCComponent.loadTOC(descriptor, false)
                                            : descriptor.discoverComponents();
                readers.add(SSTableReader.open(null, descriptor, components, TableMetadataRef.forOfflineTools(metadata),
                                               false, true));
            }
            for (SSTableReader reader : readers)
                scanners.add(reader.getScanner());
            UnfilteredPartitionIterators.MergeListener noop = UnfilteredPartitionIterators.MergeListener.NOOP;
            // from here the merge owns the scanners, and closes them
            try (UnfilteredPartitionIterator merged =
                 UnfilteredPartitionIterators.merge(new ArrayList<>(scanners), noop))
            {
                scanners.clear();
                PartitionIterator partitions = UnfilteredPartitionIterators.filter(merged, FBUtilities.nowInSeconds());
                while (partitions.hasNext())
                {
                    try (RowIterator partition = partitions.next())
                    {
                        while (partition.hasNext())
                        {
                            Row row = partition.next();
                            consumer.accept(UntypedResultSet.Row.fromInternalRow(metadata, partition.partitionKey(),
                                                                                 row), row);
                        }
                    }
                }
            }
        }
        finally
        {
            for (UnfilteredPartitionIterator scanner : scanners)
                FileUtils.closeQuietly(scanner);
            for (SSTableReader reader : readers)
                reader.selfRef().release();
        }
    }

    /**
     * The table as {@link #read} describes it from the serialization headers of its sstables.
     *
     * @throws IllegalStateException when the data directories hold no sstable of the table
     */
    @VisibleForTesting
    static TableMetadata metadataFromSSTables(List<File> dataDirectories, String keyspace, String table,
                                              List<String> partitionKey, List<String> clustering) throws IOException
    {
        List<Descriptor> descriptors = new ArrayList<>();
        descriptors(dataDirectories, null, keyspace, table, descriptors);
        if (descriptors.isEmpty())
            throw new IllegalStateException("no sstable of " + keyspace + '.' + table + " in " + dataDirectories);
        return metadataFromHeaders(keyspace, table, descriptors, partitionKey, clustering);
    }

    /** Adds the committed sstables of {@code keyspace.table} (of its snapshot); whether such a directory exists. */
    private static boolean descriptors(List<File> dataDirectories, @Nullable String snapshot, String keyspace,
                                       String table, List<Descriptor> descriptors)
    {
        boolean found = false;
        for (File dataDirectory : dataDirectories)
        {
            File keyspaceDirectory = new File(dataDirectory, keyspace);
            if (!keyspaceDirectory.isDirectory())
                continue;
            for (File tableDirectory : keyspaceDirectory.listUnchecked(f -> f.isDirectory() &&
                                                                             (isDirectoryOf(f.name(), table) ||
                                                                              f.name().equals(table))))
            {
                File directory = snapshot == null ? tableDirectory
                                                  : new File(new File(tableDirectory, Directories.SNAPSHOT_SUBDIR),
                                                             snapshot);
                if (!directory.isDirectory())
                    continue;
                found = true;
                descriptors.addAll(sstablesIn(directory));
            }
        }
        return found;
    }

    /**
     * Whether a directory named {@code name} is one of the directories of {@code table} named with its id,
     * {@code <table>-<table id>}; a table created before Cassandra 2.1 has a directory named {@code <table>}.
     */
    static boolean isDirectoryOf(String name, String table)
    {
        return name.length() == table.length() + 33 && name.startsWith(table + '-') &&
               TABLE_ID.matcher(name.substring(table.length() + 1)).matches();
    }

    private static ColumnIdentifier columnName(ByteBuffer name)
    {
        return ColumnIdentifier.getInterned(UTF8Type.instance.getString(name), true);
    }

    /** Key, clustering types and partitioner from the first sstable; static and regular columns from all of them. */
    private static TableMetadata metadataFromHeaders(String keyspace, String table, List<Descriptor> descriptors,
                                                     List<String> partitionKey, List<String> clustering)
    throws IOException
    {
        Map<ByteBuffer, AbstractType<?>> statics = new LinkedHashMap<>();
        Map<ByteBuffer, AbstractType<?>> regulars = new LinkedHashMap<>();
        SerializationHeader.Component first = null;
        IPartitioner partitioner = null;
        for (Descriptor descriptor : descriptors)
        {
            StatsComponent stats = StatsComponent.load(descriptor, MetadataType.VALIDATION, MetadataType.HEADER);
            SerializationHeader.Component header = stats.serializationHeader();
            if (first == null)
            {
                first = header;
                partitioner = FBUtilities.newPartitioner(descriptor);
            }
            header.getStaticColumns().forEach(statics::putIfAbsent);
            header.getRegularColumns().forEach(regulars::putIfAbsent);
        }

        TableMetadata.Builder builder = TableMetadata.builder(keyspace, table).partitioner(partitioner);
        AbstractType<?> keyType = first.getKeyType();
        if (partitionKey.size() > 1 && keyType instanceof CompositeType)
        {
            List<AbstractType<?>> components = keyType.subTypes();
            for (int i = 0; i < components.size(); i++)
                builder.addPartitionKeyColumn(i < partitionKey.size() ? partitionKey.get(i) : "key" + i,
                                              components.get(i));
        }
        else
        {
            builder.addPartitionKeyColumn(partitionKey.get(0), keyType);
        }
        List<AbstractType<?>> clusteringTypes = first.getClusteringTypes();
        for (int i = 0; i < clusteringTypes.size(); i++)
            builder.addClusteringColumn(i < clustering.size() ? clustering.get(i) : "clustering" + i,
                                        clusteringTypes.get(i));
        statics.forEach((name, type) -> builder.addStaticColumn(columnName(name), type));
        regulars.forEach((name, type) -> builder.addRegularColumn(columnName(name), type));
        return builder.build();
    }
}
