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

package org.apache.cassandra.nodes;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.SyncUtil;

/**
 * In the DSE 6 mode, copies this node's truncation records into the {@code truncated_at} map of DSE's
 * {@code nodes/local}, which the DSE 6 import leaves in place: DSE 6 reads its truncation records only from there, so
 * a node rolled back to DSE drops the commit log mutations, hints and batches from before a truncation made here.
 * <p>
 * Each record is copied when it is saved ({@link #tryMirror()}, which logs a failure), at the start once the commit log
 * is replayed and at the drain ({@link #mirror()}, whose failure fails the start or leaves the drain short of
 * {@code DRAINED}). A crash between the save and the copy, or a failed copy, leaves DSE's file without the record until
 * the next start or drain; {@code dsepreflight --truncation-records} copies them offline from the {@code system.local}
 * sstables ({@link #write(Path, Map)}).
 * <p>
 * DSE's entry is {@code [truncated at in ms, segment id, position]} under the table id as a string. An entry takes
 * the later time and the later position of itself and the record; records this node removes (a dropped table) stay.
 * The other keys keep their values.
 * The file is written to {@code local.txn} with the owner, group and permissions of {@code local}, forced and renamed
 * over {@code local}, then the directory is synced (a sync that fails, or a directory that cannot be opened, fails the
 * write, and a retry that finds the file current syncs it again); an import marker that matched the file before is
 * rewritten for the new file, so that the next start does not import DSE's file again (a crash between the rename and
 * that rewrite, or a failed sync, makes the next start import DSE's file again, as after a change made by DSE).
 */
public final class Dse6TruncationRecords
{
    private static final Logger logger = LoggerFactory.getLogger(Dse6TruncationRecords.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    static final String TRUNCATED_AT = "truncated_at";
    /** The start of the ERROR a failed copy logs. */
    public static final String FAILED = "Failed to write the truncation records into DSE's node metadata file";

    private Dse6TruncationRecords()
    {
    }

    /** In the DSE 6 mode, writes this node's records into DSE's {@code nodes/local}; nothing without that file. */
    public static void mirror()
    {
        if (DseCompat.isDse6())
            mirror(Nodes.local().get().getTruncationRecords());
    }

    /** As {@link #mirror()}, logging a failure instead of throwing: the drain and the next start write them again. */
    public static void tryMirror()
    {
        try
        {
            mirror();
        }
        catch (RuntimeException | FSError e)
        {
            JVMStabilityInspector.inspectThrowable(e);
            logger.error(FAILED + " ({}); the drain and the next start write them again", e.getMessage(), e);
        }
    }

    /** @return whether {@code nodes/local} was written */
    @VisibleForTesting
    static synchronized boolean mirror(Map<UUID, TruncationRecord> records)
    {
        // an import in progress writes its marker for the files as they were: let it end first; its failure stays
        // for the next load of the node metadata to rethrow
        try
        {
            Dse6UpgradeNodesPersistence.awaitPendingCompletionKeepingFailure();
        }
        catch (RuntimeException e)
        {
            throw new IllegalStateException("the DSE node metadata import did not complete", e);
        }
        Path nodes = DatabaseDescriptor.getMetadataDirectory().toPath().resolve("nodes");
        Path local = nodes.resolve("local");
        if (!Files.isRegularFile(local))
        {
            if (!records.isEmpty())
                noSpamLogger.warn("DSE 6 compatibility mode: no {}, so DSE does not see this node's truncation " +
                                  "records after a rollback", local);
            return false;
        }

        ImportState before = Dse6UpgradeNodesPersistence.importState(false);
        if (!write(nodes, records))
            return false;
        if (before == ImportState.DONE)
        {
            try
            {
                Dse6UpgradeNodesPersistence.refreshImportMarker();
            }
            catch (RuntimeException e)
            {
                logger.warn("Wrote the truncation records into {} but could not rewrite the import marker: the next " +
                            "start imports DSE's node metadata files again", local, e);
            }
        }
        logger.info("Wrote the truncation records into {}", local);
        return true;
    }

    /**
     * Merges {@code records} into the {@code nodes/local} of {@code nodes}, as {@link #mirror()} does; the import
     * marker is left as it is.
     * @return whether the file was written: false when there is no record, when the file holds every record already
     * (the directory is then still synced, for a write whose sync failed before), or when an interrupted DSE write
     * left {@code local.old} (DSE recovers that file first; the records then come from the system tables at the next
     * start of this software)
     * @throws FSError if the file cannot be read or written, or the directory cannot be synced
     * @throws IllegalStateException if the file is not a map with a map {@code truncated_at}
     */
    public static boolean write(Path nodes, Map<UUID, TruncationRecord> records)
    {
        Path local = nodes.resolve("local");
        if (Files.exists(nodes.resolve("local.old")))
        {
            logger.warn("Not writing the truncation records into {}: an interrupted write left local.old", local);
            return false;
        }
        ObjectMapper mapper = CC4NodesFileReader.createCC4ObjectMapper();
        JsonNode tree;
        try (InputStream in = Files.newInputStream(local))
        {
            tree = mapper.readTree(in);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, local);
        }
        if (!merge(tree, records, local))
        {
            // a file that holds every record: synced again, for a write whose directory sync failed
            if (!records.isEmpty())
                syncDirectory(nodes);
            return false;
        }
        write(nodes, local, mapper, tree);
        return true;
    }

    /**
     * Syncs the directory {@code nodes}, so that a rename of {@code local} in it survives a power loss.
     * @throws FSWriteError if the directory cannot be opened or synced
     */
    public static void syncDirectory(Path nodes)
    {
        if (!SyncUtil.SKIP_SYNC)
            forceDirectory(nodes);
    }

    @VisibleForTesting
    static void forceDirectory(Path nodes)
    {
        try (FileChannel directory = FileChannel.open(nodes, StandardOpenOption.READ))
        {
            directory.force(true);
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, nodes);
        }
    }

    /**
     * Completes, as DSE does at its start, a write of {@code nodes/local} that DSE did not finish: {@code local.old}
     * replaces {@code local}, and {@code local.txn} is deleted.
     * @return whether there was such a write
     * @throws RuntimeException if the files cannot be moved or deleted
     */
    public static boolean recoverInterruptedDseWrite(Path nodes)
    {
        if (!Files.exists(nodes.resolve("local.old")))
            return false;
        CC4NodesFileReader.maybeRecoverTransaction(nodes.resolve("local"), nodes.resolve("local.old"),
                                                   nodes.resolve("local.txn"));
        return true;
    }

    /** The records of the {@code truncated_at} map of a {@code nodes/local} file, by table id. */
    public static Map<UUID, TruncationRecord> read(Path local)
    {
        JsonNode tree;
        try (InputStream in = Files.newInputStream(local))
        {
            tree = CC4NodesFileReader.createCC4ObjectMapper().readTree(in);
        }
        catch (IOException e)
        {
            throw new FSReadError(e, local);
        }
        JsonNode map = tree.isObject() ? tree.get(TRUNCATED_AT) : null;
        if (!tree.isObject() || (map != null && !map.isObject()))
            throw new IllegalStateException("Unexpected layout of " + local + ": a map with a map " + TRUNCATED_AT +
                                            " expected");
        Map<UUID, TruncationRecord> records = new HashMap<>();
        if (map != null)
            map.fields().forEachRemaining(e -> records.put(UUID.fromString(e.getKey()), record(e.getValue())));
        return records;
    }

    private static TruncationRecord record(JsonNode entry)
    {
        return new TruncationRecord(new CommitLogPosition(entry.path(1).asLong(), entry.path(2).asInt()),
                                    entry.path(0).asLong());
    }

    /**
     * Puts each record into {@code truncated_at} unless the map holds the table at its time and position or later; an
     * entry is replaced by the later time and the later position of the two ({@link #merged}).
     * @return whether {@code tree} changed
     */
    private static boolean merge(JsonNode tree, Map<UUID, TruncationRecord> records, Path local)
    {
        JsonNode map = tree.isObject() ? tree.get(TRUNCATED_AT) : null;
        if (!tree.isObject() || (map != null && !map.isObject()))
            throw new IllegalStateException("Unexpected layout of " + local + ": a map with a map " + TRUNCATED_AT +
                                            " expected");
        if (records.isEmpty())
            return false;
        ObjectNode truncatedAt = map == null ? ((ObjectNode) tree).putObject(TRUNCATED_AT) : (ObjectNode) map;

        boolean changed = false;
        for (Map.Entry<UUID, TruncationRecord> entry : records.entrySet())
        {
            String table = entry.getKey().toString();
            TruncationRecord record = entry.getValue();
            JsonNode current = truncatedAt.get(table);
            if (current != null)
            {
                TruncationRecord inFile = record(current);
                if (covers(inFile, record))
                    continue;
                record = merged(inFile, record);
            }
            ArrayNode value = truncatedAt.putArray(table);
            value.add(record.truncatedAt).add(record.position.segmentId).add(record.position.position);
            changed = true;
        }
        return changed;
    }

    /**
     * Whether {@code current} is at the time of {@code record} or later and at its commit log position or later: the
     * replay of the commit log filters by the position, hints and batches by the time.
     */
    public static boolean covers(TruncationRecord current, TruncationRecord record)
    {
        return current.truncatedAt >= record.truncatedAt && current.position.compareTo(record.position) >= 0;
    }

    /**
     * The later time and the later position of the two records: a record at an earlier time but a later position (the
     * clock stepped back, or a time raised to an sstable's future maximum data age) keeps both filters.
     */
    public static TruncationRecord merged(TruncationRecord a, TruncationRecord b)
    {
        if (covers(a, b))
            return a;
        if (covers(b, a))
            return b;
        CommitLogPosition position = a.position.compareTo(b.position) >= 0 ? a.position : b.position;
        return new TruncationRecord(position, Math.max(a.truncatedAt, b.truncatedAt));
    }

    /**
     * Gives {@code temp} the owner, group and POSIX permissions of {@code local}, so that DSE, running as another user
     * than a tool run as root, still reads and rewrites the file after the rename.
     */
    private static void keepOwnerAndPermissions(Path local, Path temp) throws IOException
    {
        PosixFileAttributeView view = Files.getFileAttributeView(local, PosixFileAttributeView.class);
        PosixFileAttributeView target = Files.getFileAttributeView(temp, PosixFileAttributeView.class);
        if (view == null || target == null)
            return;
        PosixFileAttributes attributes = view.readAttributes();
        PosixFileAttributes current = target.readAttributes();
        // only when they differ: a change to the owner or group of the user running is refused without root
        if (!attributes.owner().equals(current.owner()))
            target.setOwner(attributes.owner());
        if (!attributes.group().equals(current.group()))
            target.setGroup(attributes.group());
        target.setPermissions(attributes.permissions());
    }

    private static void write(Path nodes, Path local, ObjectMapper mapper, JsonNode tree)
    {
        Path temp = nodes.resolve("local.txn");
        try
        {
            ByteBuffer bytes = ByteBuffer.wrap(mapper.writeValueAsBytes(tree));
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE,
                                                        StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
            {
                while (bytes.hasRemaining())
                    channel.write(bytes);
                SyncUtil.force(channel, true);
            }
            keepOwnerAndPermissions(local, temp);
            Files.move(temp, local, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
        catch (IOException e)
        {
            FSWriteError failure = new FSWriteError(e, local);
            try
            {
                Files.deleteIfExists(temp);
            }
            catch (IOException | RuntimeException cleanup)
            {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        // the rename is published: a failed sync fails the write, and a retry that finds the file current syncs again
        syncDirectory(nodes);
    }
}
