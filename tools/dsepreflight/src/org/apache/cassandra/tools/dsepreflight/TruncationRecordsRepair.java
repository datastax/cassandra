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
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.nodes.Dse6TruncationRecords;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.nodes.TruncationRecord;

/**
 * {@code dsepreflight --truncation-records}: on a node of HCD 2.0 to roll back to DSE 6, stopped, copies the truncation
 * records HCD 2.0 keeps in {@code system.local} into the {@code truncated_at} map of DSE's {@code nodes/local}, from
 * which DSE reads them, as HCD 2.0 does itself in the DSE 6 mode when a table is truncated, at its start and at its
 * drain ({@link Dse6TruncationRecords}): a crash or a failed write may have left DSE's file without a record, and a
 * start of HCD 2.0 outside the mode never writes it. Without the record DSE applies the commit log mutations, hints
 * and batches from before the truncation. An entry takes the later time and the later position of the two records,
 * the other keys of the file are kept; the import marker of HCD 2.0 is left as it is (the next start of HCD 2.0
 * imports DSE's files again). A write of {@code nodes/local} DSE did not finish ({@code local.old}) is completed first
 * as DSE completes it at its start.
 * <p>
 * The records are read from the sstables only: a {@code TRUNCATE} HCD 2.0 had not acknowledged when it stopped may
 * be only in its commit log, which this copy does not read; it is to be run again on DSE after the rollback.
 */
final class TruncationRecordsRepair
{
    private TruncationRecordsRepair()
    {
    }

    /** Why the records of a node cannot be compared, as the inspection and the copy report it. */
    static final class Refusal extends IllegalStateException
    {
        Refusal(String message)
        {
            super(message);
        }
    }

    /** The records of {@code system.local} and of {@code nodes/local}, and those {@code nodes/local} lacks. */
    static final class Comparison
    {
        final Map<UUID, TruncationRecord> systemLocal;
        final Map<UUID, TruncationRecord> nodesLocal;
        /**
         * The records to write, by table id: those of {@code system.local} at a later time or position than those of
         * {@code nodes/local}, merged with them ({@link Dse6TruncationRecords#merged}).
         */
        final Map<UUID, TruncationRecord> missing = new TreeMap<>();

        private Comparison(Map<UUID, TruncationRecord> systemLocal, Map<UUID, TruncationRecord> nodesLocal)
        {
            this.systemLocal = systemLocal;
            this.nodesLocal = nodesLocal;
            systemLocal.forEach((table, record) -> {
                TruncationRecord current = nodesLocal.get(table);
                if (current == null || !Dse6TruncationRecords.covers(current, record))
                    missing.put(table, current == null ? record : Dse6TruncationRecords.merged(current, record));
            });
        }
    }

    /**
     * Compares the records of the {@code system.local} sstables of the data directories with those of
     * {@code <metadata directory>/nodes/local}.
     *
     * When an interrupted write of DSE left {@code local.old}, that file is the one compared: DSE puts it back in
     * place of {@code local} at its start.
     *
     * @throws Refusal when {@code nodes/local} is missing, when the data directories hold no
     *                  {@code system.local} or no live row of key {@code 'local'} in it, when a host id is missing or
     *                  when the host ids of {@code nodes/local} and {@code system.local} differ
     * @throws IOException when an sstable of {@code system.local} cannot be read
     */
    static Comparison compare(List<File> dataDirectories, File metadataDirectory) throws IOException
    {
        Path nodes = metadataDirectory.toPath().resolve("nodes");
        Path local = Files.exists(nodes.resolve("local.old")) ? nodes.resolve("local.old") : nodes.resolve("local");
        if (!Files.isRegularFile(local))
            throw new Refusal("no " + local);
        NodesEntry entry = NodesEntry.readLocalFile(local);
        UUID fileHostId = entry == null ? null : entry.hostId;
        if (fileHostId == null)
            throw new Refusal(local + " holds no host id: cannot check that it is the file of this node");
        DseTableReader.TableRows rows = DseTableReader.read(dataDirectories, "system", "local", List.of("key"),
                                                            List.of());
        if (!rows.found)
            throw new Refusal("no directory of system.local in " + dataDirectories);
        Map<UUID, TruncationRecord> systemLocal = new HashMap<>();
        boolean localRow = false;
        for (UntypedResultSet.Row row : rows.rows)
        {
            if (!"local".equals(row.getString("key")))
                continue;
            localRow = true;
            UUID hostId = row.has("host_id") ? row.getUUID("host_id") : null;
            if (hostId == null)
                throw new Refusal("system.local holds no host id: cannot check that it is of the node " +
                                  "of " + local);
            if (!hostId.equals(fileHostId))
                throw new Refusal("system.local holds host id " + hostId + " and " + local + ' ' +
                                  fileHostId + ": the files of two nodes");
            if (row.has("truncated_at"))
                for (Map.Entry<UUID, ByteBuffer> e : row.getMap("truncated_at", UUIDType.instance,
                                                                 BytesType.instance).entrySet())
                    systemLocal.put(e.getKey(), NodesPersistence.truncationRecordFromBlob(e.getValue()));
        }
        // a data directory left out of the list, for example
        if (!localRow)
            throw new Refusal("the system.local sstables of " + dataDirectories + " hold no live row of " +
                              "key 'local'");
        return new Comparison(systemLocal, Dse6TruncationRecords.read(local));
    }

    /** Copies the records {@code nodes/local} lacks into it; prints what it did. */
    static void repair(List<File> dataDirectories, File metadataDirectory, PrintStream out) throws IOException
    {
        Path nodes = metadataDirectory.toPath().resolve("nodes");
        Comparison comparison = compare(dataDirectories, metadataDirectory);
        if (Dse6TruncationRecords.recoverInterruptedDseWrite(nodes))
            out.println("An interrupted write of DSE left " + nodes.resolve("local.old") + ": put back in place of " +
                        nodes.resolve("local") + ", " + nodes.resolve("local.txn") + " deleted, as DSE does at its " +
                        "start");
        out.println("Truncation records: " + comparison.systemLocal.size() + " in system.local, " +
                    comparison.nodesLocal.size() + " in " + nodes.resolve("local"));
        if (comparison.missing.isEmpty())
        {
            // a copy whose directory sync failed may have left the records in the file, not yet durable
            Dse6TruncationRecords.syncDirectory(nodes);
            out.println("Nothing to copy: " + nodes.resolve("local") + " holds every record of system.local");
            return;
        }
        if (!Dse6TruncationRecords.write(nodes, comparison.missing))
            throw new IOException("the records were not written into " + nodes.resolve("local"));
        out.println("Copied " + comparison.missing.size() + " record(s) into " + nodes.resolve("local") + ':');
        print(comparison.missing, out);
    }

    /** One line a record: the table id, the time of the truncation and its commit log position. */
    static void print(Map<UUID, TruncationRecord> records, PrintStream out)
    {
        records.forEach((table, record) -> out.println("  table id " + table + ", truncated at " +
                                                       Instant.ofEpochMilli(record.truncatedAt) + ", position " +
                                                       record.position));
    }

    /**
     * The addresses DSE or HCD 2.0 would listen on with this {@code cassandra.yaml}: {@code storage_port} (7000) on
     * {@code listen_address}, {@code native_transport_port} (9042) on {@code native_transport_address} or
     * {@code rpc_address}; an unset address is that of the host name, as the node takes it, a wildcard one the loopback
     * one. An address that does not resolve is left out.
     */
    static List<InetSocketAddress> nodeAddresses(Map<String, Object> yaml)
    {
        List<InetSocketAddress> addresses = new ArrayList<>();
        add(addresses, yaml.get("listen_address"), yaml.get("storage_port"), 7000);
        Object nativeAddress = yaml.get("native_transport_address");
        add(addresses, nativeAddress != null ? nativeAddress : yaml.get("rpc_address"),
            yaml.get("native_transport_port"), 9042);
        return addresses;
    }

    private static void add(List<InetSocketAddress> addresses, Object host, Object port, int defaultPort)
    {
        int number;
        try
        {
            number = port == null ? defaultPort : Integer.parseInt(port.toString().trim());
        }
        catch (NumberFormatException e)
        {
            return;
        }
        try
        {
            InetAddress address = host == null ? InetAddress.getLocalHost()
                                               : InetAddress.getByName(host.toString().trim());
            if (address.isAnyLocalAddress())
                address = InetAddress.getLoopbackAddress();
            addresses.add(new InetSocketAddress(address, number));
        }
        catch (UnknownHostException e)
        {
            // not checked
        }
    }

    /** Whether something accepts connections at an address: replaced in tests. */
    @VisibleForTesting
    static Predicate<InetSocketAddress> listening = TruncationRecordsRepair::acceptsConnections;

    private static boolean acceptsConnections(InetSocketAddress address)
    {
        try (Socket socket = new Socket())
        {
            socket.connect(address, 1000);
            return true;
        }
        catch (IOException e)
        {
            return false;
        }
    }

    /** The first address of {@link #nodeAddresses} that accepts connections, null if none does. */
    @Nullable
    static InetSocketAddress running(Map<String, Object> yaml)
    {
        for (InetSocketAddress address : nodeAddresses(yaml))
            if (listening.test(address))
                return address;
        return null;
    }

    /** The commit log segments of HCD 2.0 in the DSE 6 mode ({@code CommitLog-6-<id>.log}) in {@code directory}. */
    static int hcdSegments(@Nullable File directory)
    {
        if (directory == null || !directory.isDirectory())
            return 0;
        File[] segments = directory.tryList(file -> file.name().matches("CommitLog-6-\\d+\\.log"));
        return segments == null ? 0 : segments.length;
    }
}
