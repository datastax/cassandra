/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.db;

import java.io.*;
import java.nio.ByteBuffer;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.*;
import org.apache.cassandra.db.rows.*;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

public abstract class ReadResponse
{
    // Serializer for single partition read response
    public static final IVersionedSerializer<ReadResponse> serializer = new Serializer();

    protected ReadResponse()
    {
    }

    public static ReadResponse createDataResponse(UnfilteredPartitionIterator data, ReadCommand command, RepairedDataInfo rdi)
    {
        return createDataResponse(data, command, rdi, MessagingService.current_version);
    }

    static ReadResponse createDataResponse(UnfilteredPartitionIterator data,
                                           ReadCommand command,
                                           RepairedDataInfo rdi,
                                           int version)
    {
        return new LocalDataResponse(data, command, rdi, version);
    }

    /**
     * The data response of a coordinator's own single partition read. DSE 6.8 and 6.9 digest a coordinator's own data
     * as read, with the type each cell was read with (see SerializationHeader#columnAsWritten), which the data built
     * from it doesn't keep, so in the DSE 6 modes the response of a table with a frozen UDT column keeps that digest.
     */
    static ReadResponse createLocalDataResponse(UnfilteredPartitionIterator data, ReadCommand command, RepairedDataInfo rdi)
    {
        if (!StorageCompatibilityMode.current().isDse6() || !hasFrozenUdtColumn(command.metadata()))
            return createDataResponse(data, command, rdi);

        Digest digest = Digest.forReadResponse();
        return new LocalDataResponse(digesting(data, digest), command, rdi, MessagingService.current_version, digest);
    }

    private static boolean hasFrozenUdtColumn(TableMetadata metadata)
    {
        for (ColumnMetadata column : metadata.regularAndStaticColumns())
        {
            if (column.type.isUDT() && !column.type.isMultiCell())
                return true;
        }
        return false;
    }

    /**
     * {@code iterator}, digesting its partitions into {@code digest} as they are read, as
     * {@link UnfilteredPartitionIterators#digest} does in the DSE 6 modes.
     */
    private static UnfilteredPartitionIterator digesting(UnfilteredPartitionIterator iterator, Digest digest)
    {
        return Transformation.apply(iterator, new Transformation<UnfilteredRowIterator>()
        {
            @Override
            protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
            {
                if (partition.isEmpty())
                    return partition;
                UnfilteredRowIterators.digestBeforeRows(partition, digest);
                return Transformation.apply(partition, this);
            }

            @Override
            protected Row applyToRow(Row row)
            {
                row.digest(digest);
                return row;
            }

            @Override
            protected RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
            {
                marker.digest(digest);
                return marker;
            }
        });
    }

    public static ReadResponse createSimpleDataResponse(UnfilteredPartitionIterator data, ColumnFilter selection)
    {
        return new LocalDataResponse(data, selection);
    }

    @VisibleForTesting
    public static ReadResponse createRemoteDataResponse(UnfilteredPartitionIterator data,
                                                        ByteBuffer repairedDataDigest,
                                                        boolean isRepairedDigestConclusive,
                                                        ReadCommand command,
                                                        int version)
    {
        return new RemoteDataResponse(LocalDataResponse.build(data, command.columnFilter()),
                                      repairedDataDigest,
                                      isRepairedDigestConclusive,
                                      version);
    }


    public static ReadResponse createDigestResponse(UnfilteredPartitionIterator data, ReadCommand command)
    {
        return new DigestResponse(makeDigest(data, command));
    }

    public abstract UnfilteredPartitionIterator makeIterator(ReadCommand command);
    public abstract ByteBuffer digest(ReadCommand command);
    public abstract ByteBuffer repairedDataDigest();
    public abstract boolean isRepairedDigestConclusive();
    public abstract boolean mayIncludeRepairedDigest();

    public abstract boolean isDigestResponse();

    /**
     * Indicates whether this response type supports response size tracking for metrics.
     * Some response types (like MultiRangeReadResponse) may not support payload size calculation
     * and will throw UnsupportedOperationException when attempting to serialize for size calculation.
     * 
     * @return true if this response supports size tracking, false otherwise
     */
    public boolean supportsResponseSizeTracking()
    {
        return true;
    }

    /**
     * Creates a string of the requested partition in this read response suitable for debugging.
     */
    public String toDebugString(ReadCommand command, DecoratedKey key)
    {
        if (isDigestResponse())
            return "Digest:0x" + ByteBufferUtil.bytesToHex(digest(command));

        try (UnfilteredPartitionIterator iter = makeIterator(command))
        {
            while (iter.hasNext())
            {
                try (UnfilteredRowIterator partition = iter.next())
                {
                    if (partition.partitionKey().equals(key))
                        return toDebugString(partition, command.metadata());
                }
            }
        }
        return String.format("<key %s not found (repaired_digest=%s repaired_digest_conclusive=%s)>",
                             key, ByteBufferUtil.bytesToHex(repairedDataDigest()), isRepairedDigestConclusive());
    }

    private String toDebugString(UnfilteredRowIterator partition, TableMetadata metadata)
    {
        StringBuilder sb = new StringBuilder();

        sb.append(String.format("[%s] key=%s partition_deletion=%s columns=%s repaired_digest=%s repaired_digest_conclusive==%s",
                                metadata,
                                metadata.partitionKeyType.getString(partition.partitionKey().getKey()),
                                partition.partitionLevelDeletion(),
                                partition.columns(),
                                ByteBufferUtil.bytesToHex(repairedDataDigest()),
                                isRepairedDigestConclusive()
                                ));

        if (partition.staticRow() != Rows.EMPTY_STATIC_ROW)
            sb.append("\n    ").append(partition.staticRow().toString(metadata, true));

        while (partition.hasNext())
            sb.append("\n    ").append(partition.next().toString(metadata, true));

        return sb.toString();
    }

    protected static ByteBuffer makeDigest(UnfilteredPartitionIterator iterator, ReadCommand command)
    {
        Digest digest = Digest.forReadResponse();
        UnfilteredPartitionIterators.digest(iterator, digest, command.digestVersion());
        return ByteBuffer.wrap(digest.digest());
    }

    private static class DigestResponse extends ReadResponse
    {
        private final ByteBuffer digest;

        private DigestResponse(ByteBuffer digest)
        {
            super();
            assert digest.hasRemaining();
            this.digest = digest;
        }

        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            throw new UnsupportedOperationException();
        }

        public boolean mayIncludeRepairedDigest()
        {
            return false;
        }

        public ByteBuffer repairedDataDigest()
        {
            throw new UnsupportedOperationException();
        }

        public boolean isRepairedDigestConclusive()
        {
            throw new UnsupportedOperationException();
        }

        public ByteBuffer digest(ReadCommand command)
        {
            // We assume that the digest is in the proper version, which bug excluded should be true since this is called with
            // ReadCommand.digestVersion() as argument and that's also what we use to produce the digest in the first place.
            // Validating it's the proper digest in this method would require sending back the digest version along with the
            // digest which would waste bandwith for little gain.
            return digest;
        }

        public boolean isDigestResponse()
        {
            return true;
        }
    }

    // built on the owning node responding to a query
    private static class LocalDataResponse extends DataResponse
    {
        /**
         * In DSE 6 compatibility mode only, null without it and for data built at a pre-4.0 version: serializes the
         * data again for a pre-4.0 peer.
         */
        private final Pre40Data pre40;

        // the digest of the data as read, if made then
        @Nullable
        private final ByteBuffer digest;

        private LocalDataResponse(UnfilteredPartitionIterator iter,
                                  ReadCommand command,
                                  RepairedDataInfo rdi,
                                  int version)
        {
            this(iter, command, rdi, version, null);
        }

        private LocalDataResponse(UnfilteredPartitionIterator iter,
                                  ReadCommand command,
                                  RepairedDataInfo rdi,
                                  int version,
                                  @Nullable Digest digest)
        {
            // the repaired data digest and the digest are complete only once build() has consumed the iterator
            super(build(iter, command.columnFilter(), version),
                  rdi.getDigest(), rdi.isConclusive(),
                  version,
                  DeserializationHelper.Flag.LOCAL);
            // data built at a pre-4.0 version is sent as built at every version: readDeletionTime reads LIVE from the
            // timestamp alone
            pre40 = version < MessagingService.VERSION_40 ? null : newPre40Data(iter, command.columnFilter());
            this.digest = digest == null ? null : ByteBuffer.wrap(digest.digest());
        }

        private LocalDataResponse(UnfilteredPartitionIterator iter, ColumnFilter selection)
        {
            super(build(iter, selection), null, false, MessagingService.current_version,
                  DeserializationHelper.Flag.LOCAL);
            pre40 = newPre40Data(iter, selection);
            digest = null;
        }

        @Override
        public ByteBuffer digest(ReadCommand command)
        {
            return digest == null ? super.digest(command) : digest;
        }

        private static Pre40Data newPre40Data(UnfilteredPartitionIterator iter, ColumnFilter selection)
        {
            // the data is read again with the very table and filter it was built with (the table of the iterator,
            // which build() has consumed, is still at hand)
            return DseCompat.enabled() ? new Pre40Data(iter.metadata(), selection) : null;
        }

        @Override
        ByteBuffer pre40Data(int version)
        {
            return pre40 == null ? super.pre40Data(version) : pre40.at(version, super.pre40Data(version));
        }

        private static ByteBuffer build(UnfilteredPartitionIterator iter, ColumnFilter selection)
        {
            return build(iter, selection, MessagingService.current_version);
        }

        private static ByteBuffer build(UnfilteredPartitionIterator iter, ColumnFilter selection, int version)
        {
            try (DataOutputBuffer buffer = new DataOutputBuffer())
            {
                UnfilteredPartitionIterators.serializerForIntraNode().serialize(iter, selection, buffer, version);
                return buffer.buffer();
            }
            catch (IOException e)
            {
                // We're serializing in memory so this shouldn't happen
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * The data of a local response serialized again at a pre-4.0 version, for a DSE 6 peer. It is built at the current
     * version, whose layout of the partitions is that of 3.0 but for the encoding of a LIVE deletion time, which a
     * 32-bit reader takes for a deletion
     * ({@link SerializationHeader#writeDeletionTime(DeletionTime, DataOutputPlus, int)}). The message is sized, then
     * written: the last serialization is kept for the second call. The data is read again with the column filter it
     * was built with, so that it is serialized again as built. The cost, in DSE 6 compatibility mode only: one more
     * small object per local data response not built at a pre-4.0 version, and for such a response sent to a DSE 6
     * peer (one whose version was not known when it was built) one more deserialization and serialization of its data,
     * and a second copy of it, kept as long as the response.
     */
    private static final class Pre40Data
    {
        private final TableMetadata metadata;
        private final ColumnFilter selection;
        private volatile Serialized last;

        /** The data serialized at {@link #version}. */
        private static final class Serialized
        {
            private final int version;
            private final ByteBuffer data;

            private Serialized(int version, ByteBuffer data)
            {
                this.version = version;
                this.data = data;
            }
        }

        private Pre40Data(TableMetadata metadata, ColumnFilter selection)
        {
            this.metadata = metadata;
            this.selection = selection;
        }

        /** {@code data}, serialized at the current version, serialized at {@code version}. */
        private ByteBuffer at(int version, ByteBuffer data)
        {
            Serialized serialized = last;
            if (serialized != null && serialized.version == version)
                return serialized.data;

            try (DataInputBuffer in = new DataInputBuffer(data, true);
                 UnfilteredPartitionIterator iterator =
                     UnfilteredPartitionIterators.serializerForIntraNode().deserialize(in,
                                                                                      MessagingService.current_version,
                                                                                      metadata,
                                                                                      selection,
                                                                                      DeserializationHelper.Flag.LOCAL);
                 DataOutputBuffer out = new DataOutputBuffer())
            {
                UnfilteredPartitionIterators.serializerForIntraNode().serialize(iterator, selection, out, version);
                ByteBuffer atVersion = out.buffer();
                last = new Serialized(version, atVersion);
                return atVersion;
            }
            catch (IOException e)
            {
                // We're serializing in memory so this shouldn't happen
                throw new RuntimeException(e);
            }
        }
    }

    // built on the coordinator node receiving a response
    private static class RemoteDataResponse extends DataResponse
    {
        protected RemoteDataResponse(ByteBuffer data,
                                     ByteBuffer repairedDataDigest,
                                     boolean isRepairedDigestConclusive,
                                     int version)
        {
            super(data, repairedDataDigest, isRepairedDigestConclusive, version, DeserializationHelper.Flag.FROM_REMOTE);
        }
    }

    static abstract class DataResponse extends ReadResponse
    {
        // TODO: can the digest be calculated over the raw bytes now?
        // The response, serialized in the current messaging version (in DSE 6 compatibility mode, at a pre-4.0 one when
        // built for such a coordinator)
        private final ByteBuffer data;
        private final ByteBuffer repairedDataDigest;
        private final boolean isRepairedDigestConclusive;
        private final int dataSerializationVersion;
        private final DeserializationHelper.Flag flag;

        protected DataResponse(ByteBuffer data,
                               ByteBuffer repairedDataDigest,
                               boolean isRepairedDigestConclusive,
                               int dataSerializationVersion,
                               DeserializationHelper.Flag flag)
        {
            super();
            this.data = data;
            this.repairedDataDigest = repairedDataDigest;
            this.isRepairedDigestConclusive = isRepairedDigestConclusive;
            this.dataSerializationVersion = dataSerializationVersion;
            this.flag = flag;
        }

        public UnfilteredPartitionIterator makeIterator(ReadCommand command)
        {
            try (DataInputBuffer in = new DataInputBuffer(data, true))
            {
                // Note that the command parameter shadows the 'command' field and this is intended because
                // the later can be null (for RemoteDataResponse as those are created in the serializers and
                // those don't have easy access to the command). This is also why we need the command as parameter here.
                return UnfilteredPartitionIterators.serializerForIntraNode().deserialize(in,
                                                                                         dataSerializationVersion,
                                                                                         command.metadata(),
                                                                                         command.columnFilter(),
                                                                                         flag);
            }
            catch (IOException e)
            {
                // We're deserializing in memory so this shouldn't happen
                throw new RuntimeException(e);
            }
        }

        /**
         * The data as sent at {@code version}, a pre-4.0 version (DSE 6 compatibility mode): that of a local response
         * serialized again at that version, as built otherwise.
         */
        ByteBuffer pre40Data(int version)
        {
            return data;
        }

        public boolean mayIncludeRepairedDigest()
        {
            return dataSerializationVersion >= MessagingService.VERSION_40;
        }

        public ByteBuffer repairedDataDigest()
        {
            return repairedDataDigest;
        }

        public boolean isRepairedDigestConclusive()
        {
            return isRepairedDigestConclusive;
        }

        public ByteBuffer digest(ReadCommand command)
        {
            try (UnfilteredPartitionIterator iterator = makeIterator(command))
            {
                return makeDigest(iterator, command);
            }
        }

        public boolean isDigestResponse()
        {
            return false;
        }
    }

    private static class Serializer implements IVersionedSerializer<ReadResponse>
    {
        public void serialize(ReadResponse response, DataOutputPlus out, int version) throws IOException
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= MessagingService.VERSION_40;
            boolean isDigest = response instanceof DigestResponse;
            ByteBuffer digest = isDigest ? ((DigestResponse)response).digest : ByteBufferUtil.EMPTY_BYTE_BUFFER;
            ByteBufferUtil.writeWithVIntLength(digest, out);
            if (!isDigest)
            {
                // From 4.0, a coordinator may request additional info about the repaired data that
                // makes up the response, namely a digest generated from the repaired data and a
                // flag indicating our level of confidence in that digest. The digest may be considered
                // inconclusive if it may have been affected by some unrepaired data during read.
                // e.g. some sstables read during this read were involved in pending but not yet
                // committed repair sessions or an unrepaired partition tombstone meant that not all
                // repaired sstables were read (but they might be on other replicas).
                // If the coordinator did not request this info, the response contains an empty digest
                // and a true for the isConclusive flag.
                // The pre-4.0 layout (the DSE 6 dialect, which has no repaired-data tracking) omits them altogether.
                if (!pre40)
                {
                    ByteBufferUtil.writeWithVIntLength(response.repairedDataDigest(), out);
                    out.writeBoolean(response.isRepairedDigestConclusive());
                }

                // a pre-4.0 peer (DSE 6) gets the data serialized at its version (see DataResponse#pre40Data)
                ByteBuffer data = pre40 ? ((DataResponse) response).pre40Data(version) : ((DataResponse) response).data;
                ByteBufferUtil.writeWithVIntLength(data, out);
            }
        }

        public ReadResponse deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= MessagingService.VERSION_40;
            ByteBuffer digest = ByteBufferUtil.readWithVIntLength(in);
            if (digest.hasRemaining())
                return new DigestResponse(digest);

            // A data response may also contain a digest of the portion of its payload
            // that comes from the replica's repaired set, along with a flag indicating
            // whether or not the digest may be influenced by unrepaired/pending
            // repaired data; a pre-4.0 peer (DSE 6) sends neither
            boolean repairedDigestConclusive;
            if (!pre40)
            {
                digest = ByteBufferUtil.readWithVIntLength(in);
                repairedDigestConclusive = in.readBoolean();
            }
            else
            {
                digest = ByteBufferUtil.EMPTY_BYTE_BUFFER;
                repairedDigestConclusive = true;
            }

            ByteBuffer data = ByteBufferUtil.readWithVIntLength(in);
            return new RemoteDataResponse(data, digest, repairedDigestConclusive, version);
        }

        public long serializedSize(ReadResponse response, int version)
        {
            boolean pre40 = DseCompat.isPre40Layout(version);
            assert pre40 || version >= MessagingService.VERSION_40;
            boolean isDigest = response instanceof DigestResponse;
            ByteBuffer digest = isDigest ? ((DigestResponse)response).digest : ByteBufferUtil.EMPTY_BYTE_BUFFER;
            long size = ByteBufferUtil.serializedSizeWithVIntLength(digest);

            if (!isDigest)
            {
                // From 4.0, a coordinator may request an additional info about the repaired data
                // that makes up the response.
                if (!pre40)
                {
                    size += ByteBufferUtil.serializedSizeWithVIntLength(response.repairedDataDigest());
                    size += 1;
                }

                // In theory, we should deserialize/re-serialize if the version asked is different from the current
                // version as the content could have a different serialization format. So far though, we haven't made
                // change to partition iterators serialization since 3.0 so we skip this, except for a pre-4.0 peer
                // (DSE 6), which reads a LIVE deletion time only in its own encoding (see DataResponse#pre40Data).
                ByteBuffer data = pre40 ? ((DataResponse) response).pre40Data(version) : ((DataResponse) response).data;
                size += ByteBufferUtil.serializedSizeWithVIntLength(data);
            }
            return size;
        }
    }
}
