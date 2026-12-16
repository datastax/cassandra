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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.SyncUtil;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * Imports DataStax Enterprise's node metadata files, {@code nodes/local} and {@code nodes/peers}, into the system
 * tables, in place of {@link CC4UpgradeNodesPersistence}, in the DSE 6 mode or while {@code nodes/} holds the marker
 * of an import made in it. In the mode DSE's files stay in place for a rollback; the marker records their size, time
 * and CRC32, and a start whose files do not match imports them again (DSE's files are authoritative). The marker is
 * written by a completion scheduled by {@link #loadPeers()} after a flush of the imported rows, which cannot run while
 * {@link Nodes} is initialised; the next load waits for it and rethrows its failure. Without the mode a start with a
 * matching marker archives the directory to {@code nodes.migrated}.
 */
public class Dse6UpgradeNodesPersistence extends NodesPersistence
{
    private static final Logger logger = LoggerFactory.getLogger(Dse6UpgradeNodesPersistence.class);

    public static final String IMPORT_MARKER_NAME = ".imported-by-hcd";
    private static final String MARKER_TEMP_NAME = ".hcd-import-marker.tmp";
    /** The files of the nodes directory the marker fingerprints. */
    private static final String[] COVERED_FILES = { "local", "peers" };
    /** The backups DSE leaves after an interrupted write of a covered file. */
    private static final String[] RECOVERY_FILES = { "local.old", "peers.old" };

    /** The completion of the last import in the DSE 6 mode, until it is waited for. */
    private static final AtomicReference<Future<?>> pendingCompletion = new AtomicReference<>();

    enum ImportState
    {
        /** no marker (no regular file of its name): import (first start, or a crash before the marker was written) */
        NOT_IMPORTED,
        /** a marker for these very files: the system tables are authoritative */
        DONE,
        /** a marker exists but does not match the files: DSE's files are authoritative again */
        STALE
    }

    /** Set by {@link #loadLocal()} when it found the import stale: {@link #loadPeers()} then imports again too. */
    private boolean localStale;

    /** Set by {@link #loadLocal()} when it wrote the local row of an import: the completion flushes it. */
    private boolean localImported;

    @Override
    public LocalInfo loadLocal()
    {
        // a reload after an import: the marker of that import must be on disk before the state is read
        if (DseCompat.isDse6())
            awaitPendingCompletion();
        ImportState state = importState(true);
        localStale = false;
        localImported = false;
        if (state == ImportState.DONE)
        {
            LocalInfo fromTables = super.loadLocal();
            UUID fileHostId = CC4NodesFileReader.readLocalHostId();
            if (fileHostId == null || (fromTables != null && fileHostId.equals(fromTables.getHostId())))
            {
                logger.info("DSE node metadata already imported (marker matches nodes/local and nodes/peers), loading from the system tables");
                return fromTables;
            }
            // the system keyspace was lost, or nodes/ is another node's copy: import rather than start with a new
            // identity, or with this node's identity next to another node's files
            logger.warn("DSE node metadata import marker present but the system tables hold host id {} instead of {} " +
                        "from nodes/local: importing DSE's files again", fromTables == null ? null : fromTables.getHostId(), fileHostId);
            state = ImportState.STALE;
        }
        localStale = state == ImportState.STALE;
        LocalInfo migrated = CC4NodesFileReader.tryReadLocalInfo();
        if (migrated != null)
        {
            logger.info("Migrating local node metadata from DSE6 file-based store (host_id={})", migrated.getHostId());
            // a re-import, or an import after a rollback in place (the marker removed) that left the tables
            keepLaterTruncationRecords(migrated, super.loadLocal());
            saveLocal(migrated);
            // outside the mode never flushed (as by the CC4 import); in the DSE 6 mode flushed by the completion
            // scheduled by loadPeers, never here (see the class javadoc)
            localImported = DseCompat.isDse6();
            return migrated;
        }
        logger.debug("No DSE6 local metadata found to migrate, falling back to system tables");
        return super.loadLocal();
    }

    @Override
    public Stream<PeerInfo> loadPeers()
    {
        if (DseCompat.isDse6())
            awaitPendingCompletion();
        ImportState state = localStale ? ImportState.STALE : importState(false);
        boolean flushLocal = localImported;
        localStale = false;
        localImported = false;
        if (state == ImportState.DONE)
        {
            // the node has left the mode after an import done in the DSE 6 mode: archive now, as a CC4 import
            // would have
            if (!DseCompat.isDse6())
                CC4NodesFileReader.archiveCC4NodesDirectory();
            return super.loadPeers();
        }

        List<PeerInfo> migrated = new ArrayList<>();
        for (Iterator<PeerInfo> peers = CC4NodesFileReader.tryReadPeers().iterator(); peers.hasNext(); )
            migrated.add(peers.next());
        // DSE always keeps a peers file once it wrote one (an empty map without peers): an absent file was
        // removed by someone else and says nothing about which peers are gone. Without a marker the tables can still
        // hold peers: those of an import before a rollback in place, which DSE may have removed or replaced since.
        boolean written = Files.exists(markerDirectory().resolve("peers"))
                          && deletePeersMissingFrom(migrated);
        if (!migrated.isEmpty())
        {
            logger.info("Migrating {} peer entries from DSE6 file-based store", migrated.size());
            for (PeerInfo peer : migrated)
                savePeer(peer);
            written = true;
        }
        if (DseCompat.isDse6())
            scheduleMarker(flushLocal, written);
        else
            CC4NodesFileReader.archiveCC4NodesDirectory();

        if (migrated.isEmpty())
        {
            if (DseCompat.isDse6())
                // a single DSE 6.9 node writes an empty peers map: the normal case, not a warning
                logger.info("No DSE peer metadata found to import, falling back to system tables");
            else
                logger.warn("No DSE6 peer metadata found to migrate, falling back to system tables");
            return super.loadPeers();
        }

        return migrated.stream();
    }

    /**
     * Whether {@link Nodes} imports {@code nodes/} with this class rather than {@link CC4UpgradeNodesPersistence}: in
     * the DSE 6 mode, or while the directory holds the import marker.
     * @throws RuntimeException if the directory cannot be read, or the attributes of the marker cannot be read
     */
    static boolean handlesNodesDirectory()
    {
        if (DseCompat.isDse6())
            return true;
        Path nodes = markerDirectory();
        return Files.isDirectory(nodes) && hasMarker(nodes);
    }

    /**
     * Schedules the flush of the imported rows followed by the marker; its content is taken now, from the files just
     * imported. The thread of the completion ends with it.
     */
    private void scheduleMarker(boolean flushLocal, boolean flushPeers)
    {
        Path nodes = markerDirectory();
        Path marker = nodes.resolve(IMPORT_MARKER_NAME);
        String content = markerContent(nodes);
        ExecutorPlus executor = executorFactory().sequential("DseNodesImportMarker");
        try
        {
            pendingCompletion.set(executor.submit(() -> {
                try
                {
                    flushImported(flushLocal, flushPeers);
                    writeImportMarker(nodes, marker, content, false);
                }
                catch (RuntimeException e)
                {
                    // an Error passes through unwrapped on purpose: JVMStabilityInspector must see it as it is
                    throw new RuntimeException("Failed to complete the node metadata import: flushing the system tables, " +
                                               "then writing the import marker " + marker, e);
                }
            }));
        }
        finally
        {
            executor.shutdown();
        }
    }

    /**
     * Flushes the imported tables; unlike {@link #syncLocal()} and {@link #syncPeers()}, a flush that cannot run
     * (flush executor shut down) fails, so that no marker certifies rows that are not on disk (except with
     * {@code cassandra.unsafesystem}, where the system tables are never flushed).
     */
    @VisibleForTesting
    protected void flushImported(boolean local, boolean peers)
    {
        if (local)
            SystemKeyspace.forceBlockingFlush(SystemKeyspace.LOCAL);
        if (peers)
            SystemKeyspace.forceBlockingFlush(SystemKeyspace.LEGACY_PEERS, SystemKeyspace.PEERS_V2);
    }

    /**
     * Waits for the completion of the last import (flush, then marker) and rethrows its failure once; afterwards
     * nothing is pending. It never blocks while {@link Nodes} is initialised: the first load has nothing pending; at
     * the reload it waits inside the local metadata update, so other local metadata updates wait too.
     */
    @VisibleForTesting
    static void awaitPendingCompletion()
    {
        Future<?> pending = pendingCompletion.getAndSet(null);
        if (pending == null)
            return;
        if (!pending.isDone())
            logger.info("Waiting for the DSE node metadata import to be flushed and its marker written");
        FBUtilities.waitOnFuture(pending);
    }

    /**
     * Waits for the completion of the last import, as {@link #awaitPendingCompletion()}, but leaves it pending: its
     * failure is thrown here and again by the next load of the node metadata.
     */
    static void awaitPendingCompletionKeepingFailure()
    {
        Future<?> pending = pendingCompletion.get();
        if (pending != null)
            FBUtilities.waitOnFuture(pending);
    }

    /**
     * The DSE workload fields of {@code nodes/local}, read without recovering an interrupted DSE write.
     * @return the fields, or null if there is no {@code nodes/local}
     * @throws RuntimeException if the file exists but cannot be read or parsed
     */
    public static DseNodeWorkloads localWorkloadsInNodesDirectory()
    {
        return CC4NodesFileReader.readLocalWorkloads();
    }

    /**
     * On an import over tables of the same host id, keeps per table the later time and the later position of the two
     * truncation records, as {@link Dse6TruncationRecords} does.
     */
    private static void keepLaterTruncationRecords(LocalInfo migrated, LocalInfo fromTables)
    {
        if (fromTables == null || fromTables.getTruncationRecords().isEmpty())
            return;
        if (migrated.getHostId() == null || !migrated.getHostId().equals(fromTables.getHostId()))
            return;
        Map<UUID, TruncationRecord> merged = new HashMap<>(migrated.getTruncationRecords());
        for (Map.Entry<UUID, TruncationRecord> entry : fromTables.getTruncationRecords().entrySet())
        {
            TruncationRecord fromFile = merged.get(entry.getKey());
            merged.put(entry.getKey(), fromFile == null ? entry.getValue()
                                                        : Dse6TruncationRecords.merged(fromFile, entry.getValue()));
        }
        migrated.setTruncationRecords(merged);
    }

    /**
     * On a re-import, or an import after a rollback in place, the system tables still hold the peers of the previous
     * import and of what this node learnt afterwards; DSE's file is authoritative, so the peers it does not list are
     * removed.
     *
     * @return true if a peer was removed
     */
    private boolean deletePeersMissingFrom(List<PeerInfo> migrated)
    {
        Set<InetAddressAndPort> kept = new HashSet<>();
        for (PeerInfo peer : migrated)
            kept.add(peer.getPeerAddressAndPort());
        List<InetAddressAndPort> removed = new ArrayList<>();
        for (Iterator<PeerInfo> peers = super.loadPeers().iterator(); peers.hasNext(); )
        {
            InetAddressAndPort peer = peers.next().getPeerAddressAndPort();
            if (!kept.contains(peer))
                removed.add(peer);
        }
        for (InetAddressAndPort peer : removed)
        {
            logger.info("Removing peer {} from the system tables: DSE's peers file does not list it", peer);
            deletePeer(peer);
        }
        return !removed.isEmpty();
    }

    private static Path markerDirectory()
    {
        return DatabaseDescriptor.getMetadataDirectory().toPath().resolve("nodes");
    }

    @VisibleForTesting
    static ImportState importState(boolean logStale)
    {
        Path nodes = markerDirectory();
        if (!Files.isDirectory(nodes) || !hasMarker(nodes))
            return ImportState.NOT_IMPORTED;
        Path marker = nodes.resolve(IMPORT_MARKER_NAME);

        // checked before nodes/local is read: an interrupted write may have left it damaged, and the import recovers
        // it from the backup; a marker never lists a backup (it is written after the import recovered them)
        for (String name : RECOVERY_FILES)
        {
            Path backup = nodes.resolve(name);
            if (Files.exists(backup))
            {
                if (logStale)
                    logger.warn("The DSE node metadata import marker {} does not match the files in {}: DSE was interrupted " +
                                "while writing them ({} present); recovering and importing DSE's files again",
                                marker.getFileName(), nodes, backup.getFileName());
                return ImportState.STALE;
            }
        }

        String recorded = readFingerprint(marker);
        String current = fingerprint(nodes);
        if (!current.equals(recorded))
        {
            if (logStale)
                logger.warn("The DSE node metadata files in {} changed since the import recorded by {}: importing " +
                            "DSE's files again. Recorded: [{}], now: [{}]",
                            nodes, marker.getFileName(), recorded.replace('\n', ' ').trim(), current.replace('\n', ' ').trim());
            return ImportState.STALE;
        }
        return ImportState.DONE;
    }

    /**
     * Whether {@code nodes} holds the import marker as a regular file; fails closed.
     * @throws RuntimeException if the directory cannot be read, or the attributes of the marker cannot be read
     */
    private static boolean hasMarker(Path nodes)
    {
        if (!Files.isReadable(nodes))
            throw new RuntimeException("Failed to read " + nodes + ": whether it holds the import marker cannot be told");
        Path marker = nodes.resolve(IMPORT_MARKER_NAME);
        try
        {
            return Files.readAttributes(marker, BasicFileAttributes.class).isRegularFile();
        }
        catch (NoSuchFileException e)
        {
            return false;
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to read the attributes of " + marker, e);
        }
    }

    /**
     * One line per covered file: {@code name=size:modification time in ms:CRC32 in hex}, or {@code name=absent}. The
     * {@code .old} files of an interrupted DSE write are not covered: {@link #importState} finds the import stale then.
     */
    @VisibleForTesting
    static String fingerprint(Path nodes)
    {
        StringBuilder sb = new StringBuilder();
        for (String name : COVERED_FILES)
            sb.append(name).append('=').append(describe(nodes.resolve(name))).append('\n');
        return sb.toString();
    }

    private static String describe(Path file)
    {
        try
        {
            long size = Files.size(file);
            long modified = Files.getLastModifiedTime(file).toMillis();
            CRC32 crc = new CRC32();
            crc.update(Files.readAllBytes(file));
            return size + ":" + modified + ':' + Long.toHexString(crc.getValue());
        }
        catch (NoSuchFileException e)
        {
            return "absent";
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to read the size, modification time and content of " + file, e);
        }
    }

    private static String readFingerprint(Path marker)
    {
        try
        {
            // decoded leniently: a damaged marker does not match, it does not fail the start
            StringBuilder sb = new StringBuilder();
            for (String line : new String(Files.readAllBytes(marker), StandardCharsets.UTF_8).split("\r\n|\r|\n"))
            {
                if (!line.startsWith("#") && !line.isEmpty())
                    sb.append(line).append('\n');
            }
            return sb.toString();
        }
        catch (IOException e)
        {
            throw new RuntimeException("Failed to read the import marker " + marker, e);
        }
    }

    /**
     * Rewrites the marker for the files as they are now: after this node changed {@code nodes/local} itself
     * ({@link Dse6TruncationRecords}), which leaves the import done.
     */
    static void refreshImportMarker()
    {
        Path nodes = markerDirectory();
        writeImportMarker(nodes, nodes.resolve(IMPORT_MARKER_NAME), markerContent(nodes), true);
    }

    private static String markerContent(Path nodes)
    {
        return "# DSE node metadata imported into the system tables at " + FBUtilities.now() + '\n' +
               "# the import is skipped while nodes/local and nodes/peers keep this size:modification time:CRC32\n" +
               fingerprint(nodes);
    }

    /**
     * Writes the marker durably after the flush; a failure fails the start, as without the marker the next start would
     * import DSE's files again over what this node learnt since. A refresh after a copy of the truncation records
     * ({@code refresh}) is logged at DEBUG.
     */
    private static void writeImportMarker(Path nodes, Path marker, String content, boolean refresh)
    {
        Path temp = nodes.resolve(MARKER_TEMP_NAME);
        try
        {
            if (Files.exists(marker) && !Files.isRegularFile(marker))
                throw new IOException(marker + " is not a regular file, so it cannot be the import marker: remove it");
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
            {
                ByteBuffer buffer = StandardCharsets.UTF_8.encode(content);
                while (buffer.hasRemaining())
                    channel.write(buffer);
                SyncUtil.force(channel, true);
            }
            Files.move(temp, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            SyncUtil.trySyncDir(new File(nodes));
            if (refresh)
                logger.debug("Rewrote the DSE node metadata import marker {} for the new nodes/local", marker);
            else
                logger.info("Wrote the DSE node metadata import marker {}; the nodes/ files stay in place for a " +
                            "rollback", marker);
        }
        catch (IOException e)
        {
            RuntimeException failure = new RuntimeException("Failed to write the import marker " + marker, e);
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
    }
}
