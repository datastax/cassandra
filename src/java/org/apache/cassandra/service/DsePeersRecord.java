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

import java.io.IOException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.net.HostAndPort;
import com.google.common.net.InetAddresses;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.SyncUtil;

/**
 * The peers this node knows to speak the pre-4.0 dialect (DSE 6 peers, or DSE 5.1 peers in the DSE 5.1 compatibility
 * mode, see below), kept in memory and persisted to {@code <metadata_directory>/dse-peers-seen}, one address with port
 * per line.
 * <p>
 * The startup checks run before gossip and before any connection, so the messaging versions the node knows at that time
 * are only those it persisted itself: this file is what lets a start outside the DSE 6 compatibility mode be refused
 * while a DSE 6 peer was still in the cluster the last time this node ran (the second source of
 * {@code StartupChecks.checkDsePeersWithoutFlag}, next to the upgrade marker). No release-version heuristics are
 * involved. A peer enters the record when the node's own messaging version map ({@code MessagingService.versions}) puts
 * it at a pre-4.0 version: an inbound handshake, or a gossip {@code NET_VERSION}, which the storage service stores in
 * DSE 6 compatibility mode as the dialect when DSE gossips its own relative version (256 or more; the record also reads
 * such a raw value as the dialect, through {@link DseCompat#messagingVersionFromGossip}), or an answer in the dialect
 * to this node's 4.0-style first handshake message, which the node's map records too
 * ({@code DseDialectVersions.answeredInTheDialect}). Otherwise an outbound handshake records the version in the copy of
 * the map its connection works from, not in the node's map: a DSE peer this node has only connected to with the pre-4.0
 * first message is recorded when it connects back or its gossip state arrives, as in any cluster where both sides
 * gossip. The dialect the node's map assumes for a peer stored with a DSE 6 release before any connection
 * ({@code DseDialectVersions.seed}, {@code EndpointMessagingVersions.assume}) is not a sighting and is not recorded. A
 * peer leaves the record only when it is seen at 4.0 or later (it was upgraded) or its version is forgotten (it left
 * the ring). At a {@code DSE_6} start the persisted record is loaded first ({@code StartupChecks.loadDsePeersRecord}),
 * so a DSE peer that stays down during a whole run of this node is not forgotten, and a peer upgraded while this node
 * was down leaves the record when it is seen.
 * <p>
 * The file is rewritten off the calling thread (the version is recorded on event loops and the gossip stage),
 * atomically and synced, and once more, synchronously, when the node drains ({@link #persistAtDrain}). Only maintained
 * while a DSE compatibility mode is on; with {@code NONE} nothing is recorded and nothing is written.
 * <p>
 * The upgrade from DataStax Enterprise 5.1 has a record of its own, {@code <metadata_directory>/dse51-peers-seen}, with
 * a header naming DSE 5.1 ({@link #path(InternodeCompatibilityMode)}, {@link #content}), maintained the same way in
 * {@code storage_compatibility_mode: DSE_5_1} ({@link DseCompat#enabled()} is true in both modes): a peer enters it
 * when the node's messaging version map puts it at 10 or 11, which only a DSE 5.1 node speaks in such a cluster (an
 * inbound handshake, its gossiped {@code NET_VERSION}, an answer in the dialect), the rule by which {@code DsePeers}
 * identifies a DSE 5.1 node, and leaves it when it is seen at 4.0 or later. It is loaded at a {@code DSE_5_1} start,
 * and the check of a start in another storage mode reads it ({@code StartupChecks.checkDsePeersWithoutFlag}), which
 * refuses the start while it lists a peer, as for the DSE 6 record, which also refuses a start in {@code DSE_5_1}. The
 * methods without a mode are those of the DSE 6 record, whose file and bytes do not depend on the DSE 5.1 one.
 */
public final class DsePeersRecord
{
    private static final Logger logger = LoggerFactory.getLogger(DsePeersRecord.class);

    /** The record of the upgrade from DSE 6. */
    public static final String FILE_NAME = "dse-peers-seen";
    /** The record of the upgrade from DSE 5.1. */
    public static final String DSE_51_FILE_NAME = "dse51-peers-seen";
    private static final String TEMPORARY_SUFFIX = ".tmp";
    private static final String HEADER = "# peers known to speak the pre-4.0 dialect (DSE 6); maintained by the node, one address with port per line";
    private static final String DSE_51_HEADER = "# peers known to speak the pre-4.0 dialect (DSE 5.1); maintained by " +
                                                "the node, one address with port per line";

    private static final Set<InetAddressAndPort> PRE40_PEERS = ConcurrentHashMap.newKeySet();
    /** Lines of the persisted file that did not parse as an address: kept as they are, never silently dropped. */
    private static final Set<String> UNPARSED_LINES = ConcurrentHashMap.newKeySet();
    private static final AtomicBoolean LOADED = new AtomicBoolean();
    /** Whether a peer entered or left the record in this process. */
    private static final AtomicBoolean CHANGED = new AtomicBoolean();
    private static volatile Future<?> lastPersist;
    /** How long the final write of a drain waits for a pending asynchronous write. */
    private static final long DRAIN_WAIT_SECONDS = 10;

    private DsePeersRecord()
    {
    }

    public static Path path()
    {
        return path(InternodeCompatibilityMode.DSE_6);
    }

    /** The record of the upgrade of {@code mode}, {@code DSE_6} or {@code DSE_5_1}. */
    public static Path path(InternodeCompatibilityMode mode)
    {
        Preconditions.checkArgument(mode.isDse(), "no record of DSE peers for %s", mode);
        String name = mode.isDse51() ? DSE_51_FILE_NAME : FILE_NAME;
        return DatabaseDescriptor.getMetadataDirectory().toPath().resolve(name);
    }

    /**
     * The upgrade whose record the node maintains: {@code DSE_5_1} in that mode, otherwise {@code DSE_6}, the record of
     * the DSE 6 compatibility mode.
     */
    static InternodeCompatibilityMode source()
    {
        return DseCompat.textMode();
    }

    /**
     * Loads the persisted record into memory, once per process; called at a {@code DSE_6} or {@code DSE_5_1} start
     * before any connection. A no-op with {@code NONE}. A load that fails can be made again.
     */
    public static void loadAtStartup() throws IOException
    {
        if (!DseCompat.enabled() || !LOADED.compareAndSet(false, true))
            return;
        List<String> persisted;
        try
        {
            persisted = persistedPeers(source());
        }
        catch (IOException | RuntimeException e)
        {
            LOADED.set(false);
            throw e;
        }
        for (String line : persisted)
        {
            InetAddressAndPort peer = parseEntry(line);
            if (peer == null)
            {
                logger.error("Entry '{}' of the record of {} peers {} is not an address with port (<ip>:<port>); it " +
                             "is kept in the file",
                             line, source().source(), path(source()));
                UNPARSED_LINES.add(line);
            }
            else
            {
                PRE40_PEERS.add(peer);
            }
        }
        if (!PRE40_PEERS.isEmpty())
            logger.info("{} peers on record from the previous run: {}", source().source(), peers());
    }

    /**
     * The address of an entry of the record, an IP address with port as this node writes them, or null when the entry
     * is not one. A host name is not an entry: it is not resolved, so that reading the record never waits on DNS.
     */
    public static InetAddressAndPort parseEntry(String entry)
    {
        try
        {
            HostAndPort hostAndPort = HostAndPort.fromString(entry);
            if (!hostAndPort.hasPort() || !InetAddresses.isInetAddress(hostAndPort.getHost()))
                return null;
            return InetAddressAndPort.getByName(entry);
        }
        catch (UnknownHostException | RuntimeException e)
        {
            return null;
        }
    }

    /**
     * Called whenever a peer's messaging version is recorded, with the raw value; a no-op unless the DSE 6 or DSE 5.1
     * compatibility mode is on. Persists the record when the peer enters or leaves it.
     */
    public static void versionRecorded(InetAddressAndPort peer, int version)
    {
        if (!DseCompat.enabled())
            return;
        boolean pre40 = DseCompat.messagingVersionFromGossip(version) < MessagingService.VERSION_40;
        boolean changed = pre40 ? PRE40_PEERS.add(peer) : PRE40_PEERS.remove(peer);
        if (changed)
            persistLater();
    }

    /**
     * Called when a peer's messaging version is forgotten (it left the ring); a no-op unless the DSE 6 or DSE 5.1
     * compatibility mode is on.
     */
    public static void versionForgotten(InetAddressAndPort peer)
    {
        if (!DseCompat.enabled())
            return;
        if (PRE40_PEERS.remove(peer))
            persistLater();
    }

    /** The peers currently on record, sorted. */
    public static Set<InetAddressAndPort> peers()
    {
        return Collections.unmodifiableSet(new TreeSet<>(PRE40_PEERS));
    }

    /**
     * The lines of the persisted record that are not addresses with port, trimmed and sorted: kept in the file, they
     * keep a start without the mode of the upgrade ({@code NONE}, or {@code DSE_6} for the DSE 5.1 record) refused
     * until they are removed by hand.
     */
    public static Set<String> unparsedEntries()
    {
        return Collections.unmodifiableSet(new TreeSet<>(UNPARSED_LINES));
    }

    /**
     * The addresses persisted by the last run of this node, sorted; empty when the file is absent. Read by
     * the startup checks, before any version is known.
     */
    public static List<String> persistedPeers() throws IOException
    {
        return persistedPeers(InternodeCompatibilityMode.DSE_6);
    }

    /** The addresses persisted in the record of the upgrade of {@code mode}, as {@link #persistedPeers()}. */
    public static List<String> persistedPeers(InternodeCompatibilityMode mode) throws IOException
    {
        Path path = path(mode);
        // Files.exists is false when the check itself fails: only a file known to be absent is an empty record, anything
        // else is read, and a failure to read it is reported (the check of a start without the mode of the upgrade
        // then refuses it: fail closed)
        if (Files.notExists(path))
            return Collections.emptyList();
        List<String> peers = new ArrayList<>();
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8))
        {
            String trimmed = line.trim();
            if (!trimmed.isEmpty() && !trimmed.startsWith("#"))
                peers.add(trimmed);
        }
        Collections.sort(peers);
        return peers;
    }

    /**
     * Writes the record off the calling thread, on the non-periodic tasks executor; the final write of a drain
     * ({@link #persistAtDrain}) covers the writes that executor drops when the drain shuts it down. Once the executor is
     * shut down, or when it rejects the write, the write is made in place, on the calling thread, which may hold the lock
     * of the node's version map ({@code EndpointMessagingVersions}); messaging and gossip have stopped by then, so no
     * other update waits on that lock.
     */
    private static void persistLater()
    {
        CHANGED.set(true);
        lastPersist = persistOn(ScheduledExecutors.nonPeriodicTasks);
    }

    /**
     * The final write of the record, on the calling thread: called by {@code StorageService.drain} (a
     * {@code nodetool drain} or the shutdown of the node) once it has stopped gossip and messaging, which record the
     * versions. The drain shuts the non-periodic tasks executor down only at its end, dropping the writes still queued
     * and interrupting a running one; this write makes sure that a change recorded in the last moments before messaging
     * stopped reaches the file. It first waits, for up to {@link #DRAIN_WAIT_SECONDS} seconds, for an asynchronous
     * write still pending, so that the end of the drain does not interrupt it halfway (an interrupted write would log a
     * failure and leave its temporary file). A no-op unless the DSE 6 or DSE 5.1 compatibility mode is on, and when no
     * peer entered or left the record in this process: the file, if any, then already holds the record.
     */
    public static void persistAtDrain()
    {
        if (!DseCompat.enabled() || !CHANGED.get())
            return;
        Future<?> pending = lastPersist;
        boolean interrupted = false;
        if (pending != null)
        {
            try
            {
                pending.get(DRAIN_WAIT_SECONDS, TimeUnit.SECONDS);
            }
            catch (InterruptedException e)
            {
                interrupted = true;
            }
            catch (ExecutionException | TimeoutException | CancellationException e)
            {
                // the write below replaces it
            }
        }
        // the interrupt is restored only after the write, which an interrupted thread could not make
        persist();
        if (interrupted)
            Thread.currentThread().interrupt();
    }

    /** Writes the record on {@code executor}, or in place when it is shut down or rejects the write; returns the pending write, if any. */
    @VisibleForTesting
    static Future<?> persistOn(ExecutorService executor)
    {
        if (!executor.isShutdown())
        {
            try
            {
                return executor.submit(DsePeersRecord::persist);
            }
            catch (RejectedExecutionException e)
            {
                // shut down meanwhile: write in place below
            }
        }
        persist();
        return null;
    }

    /**
     * Writes the current record, replacing the file atomically and syncing it, or deletes the file when the record
     * is empty. The record is snapshotted at write time, so the last write always reflects the latest state. A failure,
     * including the unchecked ones of the file utilities, is logged at ERROR and does not reach the executor's failure
     * handling (the disk failure policy is not meant for this metadata file): a start with {@code NONE}, or for the
     * DSE 5.1 record also with {@code DSE_6}, would then not know about the peers.
     */
    private static synchronized void persist()
    {
        InternodeCompatibilityMode source = source();
        Path path = path(source);
        try
        {
            Set<String> lines = new TreeSet<>(UNPARSED_LINES);
            for (InetAddressAndPort peer : PRE40_PEERS)
                lines.add(peer.getHostAddressAndPort());
            if (lines.isEmpty())
            {
                Files.deleteIfExists(path);
                Files.deleteIfExists(temporary(path));
                SyncUtil.trySyncDir(new File(path.getParent()));
                return;
            }
            Files.createDirectories(path.getParent());
            File temp = new File(temporary(path));
            try (FileOutputStreamPlus out = temp.newOutputStream(File.WriteMode.OVERWRITE))
            {
                out.write(content(source, lines).getBytes(StandardCharsets.UTF_8));
                out.sync();
            }
            temp.move(new File(path)); // atomic where the file system allows it (PathUtils.atomicMoveWithFallback)
            SyncUtil.trySyncDir(new File(path.getParent()));
        }
        catch (IOException | RuntimeException | FSError e)
        {
            logger.error("Unable to persist the record of {} peers to {}; a later start without " +
                         "storage_compatibility_mode {} will not know about them", source.source(), path,
                         source.isDse6() ? "DSE_6_8 or DSE_6_9" : "DSE_5_1", e);
        }
    }

    /**
     * The content of the record of the upgrade of {@code mode} listing {@code lines}: its header, naming the DSE
     * release, then one line each, in their order.
     */
    @VisibleForTesting
    static String content(InternodeCompatibilityMode mode, Iterable<String> lines)
    {
        StringBuilder content = new StringBuilder(mode.isDse51() ? DSE_51_HEADER : HEADER).append('\n');
        for (String line : lines)
            content.append(line).append('\n');
        return content.toString();
    }

    private static Path temporary(Path record)
    {
        return record.resolveSibling(record.getFileName() + TEMPORARY_SUFFIX);
    }

    /** Waits for the pending write, if any. */
    @VisibleForTesting
    public static void awaitPersisted() throws ExecutionException, InterruptedException
    {
        Future<?> pending = lastPersist;
        if (pending != null)
            pending.get();
    }

    /** Forgets every peer, allows a new load and deletes the files of both records. */
    @VisibleForTesting
    public static void clear() throws IOException
    {
        try
        {
            awaitPersisted();
        }
        catch (ExecutionException | InterruptedException e)
        {
            throw new IOException(e);
        }
        synchronized (DsePeersRecord.class)
        {
            PRE40_PEERS.clear();
            UNPARSED_LINES.clear();
            LOADED.set(false);
            CHANGED.set(false);
            for (InternodeCompatibilityMode mode : List.of(InternodeCompatibilityMode.DSE_6,
                                                           InternodeCompatibilityMode.DSE_5_1))
            {
                Files.deleteIfExists(path(mode));
                Files.deleteIfExists(temporary(path(mode)));
            }
        }
    }
}
