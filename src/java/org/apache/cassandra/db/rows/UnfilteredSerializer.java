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
package org.apache.cassandra.db.rows;

import java.io.IOException;

import net.nicoulaj.compilecommand.annotations.Inline;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringBoundOrBoundary;
import org.apache.cassandra.db.ClusteringBoundary;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.view.DseViewHiddenColumns;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.TrackedDataInputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.db.rows.Row.Deletion;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.SearchIterator;
import org.apache.cassandra.utils.WrappedException;

/**
 * Serialize/deserialize a single Unfiltered (both on-wire and on-disk).
 * <p>
 *
 * The encoded format for an unfiltered is {@code <flags>(<row>|<marker>)} where:
 * <ul>
 *   <li>
 *     {@code <flags>} is a byte (or two) whose bits are flags used by the rest
 *     of the serialization. Each flag is defined/explained below as the
 *     "Unfiltered flags" constants. One of those flags is an extension flag,
 *     and if present, indicates the presence of a 2ndbyte that contains more
 *     flags. If the extension is not set, defaults are assumed for the flags
 *     of that 2nd byte.
 *   </li>
 *   <li>
 *     {@code <row>} is
 *        {@code <clustering><sizes>[<pkliveness>][<deletion>][<columns>]<columns_data>}
 *     where:
 *     <ul>
 *       <li>{@code <clustering>} is the row clustering as serialized by
 *           {@link org.apache.cassandra.db.Clustering.Serializer} (note that static row are an
 *           exception and don't have this). </li>
 *       <li>{@code <sizes>} are the sizes of the whole unfiltered on disk and
 *           of the previous unfiltered. This is only present for sstables and
 *           is used to efficiently skip rows (both forward and backward).</li>
 *       <li>{@code <pkliveness>} is the row primary key liveness infos, and it
 *           contains the timestamp, ttl and local deletion time of that info,
 *           though some/all of those can be absent based on the flags. </li>
 *       <li>{@code deletion} is the row deletion. It's presence is determined
 *           by the flags and if present, it conists of both the deletion
 *           timestamp and local deletion time.</li>
 *       <li>{@code <columns>} are the columns present in the row  encoded by
 *           {@link org.apache.cassandra.db.Columns.Serializer#serializeSubset}. It is absent if the row
 *           contains all the columns of the {@code SerializationHeader} (which
 *           is then indicated by a flag). </li>
 *       <li>{@code <columns_data>} is the data for each of the column present
 *           in the row. The encoding of each data depends on whether the data
 *           is for a simple or complex column:
 *           <ul>
 *              <li>Simple columns are simply encoded as one {@code <cell>}</li>
 *              <li>Complex columns are encoded as {@code [<delTime>]<n><cell1>...<celln>}
 *                  where {@code <delTime>} is the deletion for this complex
 *                  column (if flags indicates its presence), {@code <n>} is the
 *                  vint encoded value of n, i.e. {@code <celln>}'s 1-based
 *                  inde and {@code <celli>} are the {@code <cell>} for this
 *                  complex column</li>
 *           </ul>
 *       </li>
 *     </ul>
 *   </li>
 *   <li>
 *     {@code <marker>} is {@code <bound><deletion>} where {@code <bound>} is
 *     the marker bound as serialized by {@link org.apache.cassandra.db.ClusteringBoundOrBoundary.Serializer}
 *     and {@code <deletion>} is the marker deletion time.
 *   </li>
 * </ul>
 * <p>
 * The serialization of a {@code <cell>} is defined by {@link Cell.Serializer}.
 */
public class UnfilteredSerializer
{
    public static final UnfilteredSerializer serializer = new UnfilteredSerializer();

    /*
     * Unfiltered flags constants.
     */
    private final static int END_OF_PARTITION     = 0x01; // Signal the end of the partition. Nothing follows a <flags> field with that flag.
    private final static int IS_MARKER            = 0x02; // Whether the encoded unfiltered is a marker or a row. All following markers applies only to rows.
    public final static int HAS_TIMESTAMP        = 0x04; // Whether the encoded row has a timestamp (i.e. if row.partitionKeyLivenessInfo().hasTimestamp() == true).
    public final static int HAS_TTL              = 0x08; // Whether the encoded row has some expiration info (i.e. if row.partitionKeyLivenessInfo().hasTTL() == true).
    public final static int HAS_DELETION         = 0x10; // Whether the encoded row has some deletion info.
    public final static int HAS_ALL_COLUMNS      = 0x20; // Whether the encoded row has all of the columns from the header present.
    public final static int HAS_COMPLEX_DELETION = 0x40; // Whether the encoded row has some complex deletion for at least one of its columns.
    private final static int EXTENSION_FLAG       = 0x80; // If present, another byte is read containing the "extended flags" above.

    /*
     * Extended flags
     */
    private final static int IS_STATIC               = 0x01; // Whether the encoded row is a static. If there is no extended flag, the row is assumed not static.
    /**
     * A shadowable tombstone cannot replace a previous row deletion otherwise it could resurrect a
     * previously deleted cell not updated by a subsequent update, SEE CASSANDRA-11500
     *
     * @deprecated See CASSANDRA-11500
     */
    @Deprecated(since = "4.0")
    private final static int HAS_SHADOWABLE_DELETION = 0x02; // Whether the row deletion is shadowable. If there is no extended flag (or no row deletion), the deletion is assumed not shadowable.

    public void serialize(Unfiltered unfiltered, SerializationHelper helper, DataOutputPlus out, int version)
    throws IOException
    {
        assert !helper.header.isForSSTable();
        serialize(unfiltered, helper, out, 0, version);
    }

    public void serialize(Unfiltered unfiltered, SerializationHelper helper, DataOutputPlus out, long previousUnfilteredSize, int version)
    throws IOException
    {
        if (unfiltered.kind() == Unfiltered.Kind.RANGE_TOMBSTONE_MARKER)
        {
            serialize((RangeTombstoneMarker) unfiltered, helper, out, previousUnfilteredSize, version);
        }
        else
        {
            serialize((Row) unfiltered, helper, out, previousUnfilteredSize, version);
        }
    }

    public void serializeStaticRow(Row row, SerializationHelper helper, DataOutputPlus out, int version)
    throws IOException
    {
        assert row.isStatic();
        serialize(row, helper, out, 0, version);
    }

    private void serialize(Row row, SerializationHelper helper, DataOutputPlus out, long previousUnfilteredSize, int version)
    throws IOException
    {
        if (DseCompat.isPre40Layout(version) && !helper.header.isForSSTable())
            checkPre40DeletionTimes(row, version);

        int flags = 0;
        int extendedFlags = 0;

        boolean isStatic = row.isStatic();
        SerializationHeader header = helper.header;
        LivenessInfo pkLiveness = row.primaryKeyLivenessInfo();
        Row.Deletion deletion = row.deletion();
        boolean hasComplexDeletion = row.hasComplexDeletion();
        boolean hasAllColumns = row.columnCount() == header.columns(isStatic).size();
        boolean hasExtendedFlags = hasExtendedFlags(row);

        if (isStatic)
            extendedFlags |= IS_STATIC;

        if (!pkLiveness.isEmpty())
            flags |= HAS_TIMESTAMP;
        if (pkLiveness.isExpiring())
            flags |= HAS_TTL;
        if (!deletion.isLive())
        {
            flags |= HAS_DELETION;
            if (deletion.isShadowable())
                extendedFlags |= HAS_SHADOWABLE_DELETION;
        }
        if (hasComplexDeletion)
            flags |= HAS_COMPLEX_DELETION;
        if (hasAllColumns)
            flags |= HAS_ALL_COLUMNS;

        if (hasExtendedFlags)
            flags |= EXTENSION_FLAG;

        out.writeByte((byte)flags);
        if (hasExtendedFlags)
            out.writeByte((byte)extendedFlags);

        if (!isStatic)
            Clustering.serializer.serialize(row.clustering(), out, version, header.clusteringTypes());

        if (header.isForSSTable())
        {
            try (DataOutputBuffer dob = DataOutputBuffer.scratchBuffer.get())
            {
                serializeRowBody(row, flags, helper, dob, version);

                out.writeUnsignedVInt(dob.position() + TypeSizes.sizeofUnsignedVInt(previousUnfilteredSize));
                // We write the size of the previous unfiltered to make reverse queries more efficient (and simpler).
                // This is currently not used however and using it is tbd.
                out.writeUnsignedVInt(previousUnfilteredSize);
                out.write(dob.unsafeGetBufferAndFlip());
            }
        }
        else
        {
            serializeRowBody(row, flags, helper, out, version);
        }
    }

    @Inline
    private void serializeRowBody(Row row, int flags, SerializationHelper helper, DataOutputPlus out, int version)
    throws IOException
    {
        boolean isStatic = row.isStatic();

        SerializationHeader header = helper.header;
        Columns headerColumns = header.columns(isStatic);
        LivenessInfo pkLiveness = row.primaryKeyLivenessInfo();
        Row.Deletion deletion = row.deletion();

        if ((flags & HAS_TIMESTAMP) != 0)
            header.writeTimestamp(pkLiveness.timestamp(), out);
        if ((flags & HAS_TTL) != 0)
        {
            header.writeTTL(pkLiveness.ttl(), out);
            header.writeLocalDeletionTime(pkLiveness.localExpirationTime(), out);
        }
        if ((flags & HAS_DELETION) != 0)
            header.writeDeletionTime(deletion.time(), out, version);

        if ((flags & HAS_ALL_COLUMNS) == 0)
            Columns.serializer.serializeSubset(row.columns(), headerColumns, out);

        SearchIterator<ColumnMetadata, ColumnMetadata> si = helper.iterator(isStatic);

        try
        {
            row.apply(cd -> {
                // We can obtain the column for data directly from data.column(). However, if the cell/complex data
                // originates from a sstable, the column we'll get will have the type used when the sstable was serialized,
                // and if that type have been recently altered, that may not be the type we want to serialize the column
                // with. So we use the ColumnMetadata from the "header" which is "current". Also see #11810 for what
                // happens if we don't do that.
                ColumnMetadata column = si.next(cd.column());
                assert column != null : cd.column.toString();

                try
                {
                    if (cd.column.isSimple())
                        Cell.serializer.serialize((Cell<?>) cd, column, out, pkLiveness, header);
                    else
                        writeComplexColumn((ComplexColumnData) cd, column, (flags & HAS_COMPLEX_DELETION) != 0,
                                           pkLiveness, header, out, version);
                }
                catch (IOException e)
                {
                    throw new WrappedException(e);
                }
            });
        }
        catch (WrappedException e)
        {
            if (e.getCause() instanceof IOException)
                throw (IOException) e.getCause();

            throw e;
        }
    }

    private void writeComplexColumn(ComplexColumnData data,
                                    ColumnMetadata column,
                                    boolean hasComplexDeletion,
                                    LivenessInfo rowLiveness,
                                    SerializationHeader header,
                                    DataOutputPlus out,
                                    int version)
    throws IOException
    {
        if (hasComplexDeletion)
            header.writeDeletionTime(data.complexDeletion(), out, version);

        out.writeUnsignedVInt32(data.cellsCount());
        for (Cell<?> cell : data)
            Cell.serializer.serialize(cell, column, out, rowLiveness, header);
    }

    private void serialize(RangeTombstoneMarker marker, SerializationHelper helper, DataOutputPlus out, long previousUnfilteredSize, int version)
    throws IOException
    {
        SerializationHeader header = helper.header;
        if (DseCompat.isPre40Layout(version) && !header.isForSSTable())
            checkPre40DeletionTimes(marker, version);
        out.writeByte((byte)IS_MARKER);
        ClusteringBoundOrBoundary.serializer.serialize(marker.clustering(), out, version, header.clusteringTypes());

        if (header.isForSSTable())
        {
            out.writeUnsignedVInt(serializedMarkerBodySize(marker, header, previousUnfilteredSize, version));
            out.writeUnsignedVInt(previousUnfilteredSize);
        }

        if (marker.isBoundary())
        {
            RangeTombstoneBoundaryMarker bm = (RangeTombstoneBoundaryMarker)marker;
            header.writeDeletionTime(bm.endDeletionTime(), out, version);
            header.writeDeletionTime(bm.startDeletionTime(), out, version);
        }
        else
        {
            header.writeDeletionTime(((RangeTombstoneBoundMarker)marker).deletionTime(), out, version);
        }
    }

    /**
     * DSE 6 and DSE 5.1 compatibility modes: the pre-4.0 dialect has 32-bit local deletion times, the last one early in
     * 2038, and a DSE peer would read a later one as a negative, invalid, time. The text names the DSE release of the
     * mode ({@link DseCompat#source()}). The storage modes of the modes stay before 5.0 ({@code DSE_6_8} and
     * {@code DSE_6_9} as {@code HCD_1}, {@code DSE_5_1} of major 3), under which no deletion time goes past that cap
     * (in {@code DSE_5_1} for the tools and clients too, see {@code CellData.getVersionedMaxDeletiontionTime}), so this
     * never fires; it fails fast, before anything is written, if one ever does. {@link Cell#NO_DELETION_TIME} (live) is
     * never written as a deletion time. It covers what is serialized at the peer's version: mutations, hints, batches,
     * Paxos commits, and the data of a read response, which the replica builds at the current version and serializes
     * again at the peer's.
     */
    public static void checkPre40DeletionTime(long localDeletionTime, int version)
    {
        checkPre40DeletionTime(localDeletionTime, version, null);
    }

    /**
     * The DSE 5.1 compatibility mode: big {@code me} ({@code version}, a version with
     * {@link Version#hasPre40Encoding()}, which this software writes in that mode only, by the node or by a tool) holds
     * 32-bit local deletion times, as DSE 5.1 reads them, and a deletion or expiration time past 2038 written there is
     * one DSE 5.1 reads wrong (a cell's or a row's as a delta that wraps in its 32-bit arithmetic, a partition deletion
     * capped). An {@code oa} sstable written outside the storage mode can hold one (up to 2106), which
     * {@code sstableupgrade}, run with the node's configuration, would rewrite at {@code me}: {@code Upgrader} calls
     * this for the static row and each row and marker of such a rewrite, and {@link #checkPre40SSTableDeletionTime} for
     * its partition deletions, before they are written, so that the rewrite fails ({@code sstableupgrade} prints "Error
     * upgrading" for the sstable and keeps it). Not called for anything else written at {@code me}: what the node
     * computes in the mode never goes past the cap ({@code CellData.getVersionedMaxDeletiontionTime}), while the 3.x
     * sstables DSE 5.1 wrote can hold the overflowed expiration times of CASSANDRA-14092, which this software reads as
     * times past the cap and the writer of {@code me} writes back as it reads them.
     */
    public static void checkPre40SSTableDeletionTimes(Unfiltered unfiltered, Version version)
    {
        // the messaging version is not in the text of an sstable's refusal, which names the sstable version
        checkPre40DeletionTimes(unfiltered, version.correspondingMessagingVersion(), version);
    }

    /** The partition deletion of {@link #checkPre40SSTableDeletionTimes}. */
    public static void checkPre40SSTableDeletionTime(DeletionTime partitionDeletion, Version version)
    {
        // the messaging version is not in the text of an sstable's refusal, which names the sstable version
        checkPre40DeletionTime(partitionDeletion.localDeletionTime(), version.correspondingMessagingVersion(),
                               version);
    }

    private static void checkPre40DeletionTimes(Unfiltered unfiltered, int version, Version sstableVersion)
    {
        if (unfiltered.isRow())
        {
            checkPre40DeletionTimes((Row) unfiltered, version, sstableVersion);
        }
        else if (((RangeTombstoneMarker) unfiltered).isBoundary())
        {
            RangeTombstoneBoundaryMarker marker = (RangeTombstoneBoundaryMarker) unfiltered;
            checkPre40DeletionTime(marker.endDeletionTime().localDeletionTime(), version, sstableVersion);
            checkPre40DeletionTime(marker.startDeletionTime().localDeletionTime(), version, sstableVersion);
        }
        else
        {
            RangeTombstoneBoundMarker marker = (RangeTombstoneBoundMarker) unfiltered;
            checkPre40DeletionTime(marker.deletionTime().localDeletionTime(), version, sstableVersion);
        }
    }

    /**
     * {@code sstableVersion} null: a message at messaging version {@code version}; otherwise the sstable of that
     * version that is written.
     */
    private static void checkPre40DeletionTime(long localDeletionTime, int version, Version sstableVersion)
    {
        if (localDeletionTime > CellData.MAX_DELETION_TIME_2038_LEGACY_CAP && localDeletionTime != Cell.NO_DELETION_TIME)
            throw new Pre40DeletionTimeException(localDeletionTime, version, sstableVersion);
    }

    /**
     * The refusal of {@link #checkPre40DeletionTime(long, int)} and of a rewrite at big {@code me}
     * ({@link #checkPre40SSTableDeletionTimes}, {@link #checkPre40SSTableDeletionTime}), with the time refused.
     */
    public static final class Pre40DeletionTimeException extends IllegalStateException
    {
        /** the local deletion or expiration time past 2038 */
        public final long localDeletionTime;

        Pre40DeletionTimeException(long localDeletionTime, int version, Version sstableVersion)
        {
            super(DseCompat.source() + " compatibility mode: local deletion time " + localDeletionTime + " is past " +
                  "2038 and cannot be " + (sstableVersion == null
                                           ? "sent at messaging version " + version
                                           : "written to an sstable of version " + sstableVersion) +
                  ", whose deletion times are 32-bit");
            this.localDeletionTime = localDeletionTime;
        }
    }

    /**
     * The checks of {@link #checkPre40DeletionTime(long, int)} the pre-4.0 codec makes while it writes
     * {@code unfiltered} for messaging, made without writing it: those of a row (its liveness, its deletion, its cells
     * and complex deletions) or of a range tombstone marker (its deletion times): the codec's own check of a marker,
     * and the one of a caller that must know before it writes (the hints of the DSE 5.1 compatibility mode,
     * {@code org.apache.cassandra.hints.Dse51Hints}).
     *
     * @throws Pre40DeletionTimeException (an {@link IllegalStateException}) with the text of the codec, for a time
     *                                     past 2038
     */
    public static void checkPre40DeletionTimes(Unfiltered unfiltered, int version)
    {
        checkPre40DeletionTimes(unfiltered, version, null);
    }

    private static void checkPre40DeletionTimes(Row row, int version)
    {
        checkPre40DeletionTimes(row, version, null);
    }

    private static void checkPre40DeletionTimes(Row row, int version, Version sstableVersion)
    {
        LivenessInfo pkLiveness = row.primaryKeyLivenessInfo();
        if (pkLiveness.isExpiring())
            checkPre40DeletionTime(pkLiveness.localExpirationTime(), version, sstableVersion);
        if (!row.deletion().isLive())
            checkPre40DeletionTime(row.deletion().time().localDeletionTime(), version, sstableVersion);
        for (ColumnData data : row)
        {
            if (data.column().isSimple())
            {
                checkPre40DeletionTime((Cell<?>) data, version, sstableVersion);
            }
            else
            {
                ComplexColumnData complex = (ComplexColumnData) data;
                if (!complex.complexDeletion().isLive())
                    checkPre40DeletionTime(complex.complexDeletion().localDeletionTime(), version, sstableVersion);
                for (Cell<?> cell : complex)
                    checkPre40DeletionTime(cell, version, sstableVersion);
            }
        }
    }

    private static void checkPre40DeletionTime(Cell<?> cell, int version, Version sstableVersion)
    {
        if (cell.isExpiring() || cell.isTombstone())
            checkPre40DeletionTime(cell.localDeletionTime(), version, sstableVersion);
    }

    public long serializedSize(Unfiltered unfiltered, SerializationHelper helper, int version)
    {
        assert !helper.header.isForSSTable();
        return serializedSize(unfiltered, helper, 0, version);
    }

    public long serializedSize(Unfiltered unfiltered, SerializationHelper helper, long previousUnfilteredSize,int version)
    {
        return unfiltered.kind() == Unfiltered.Kind.RANGE_TOMBSTONE_MARKER
             ? serializedSize((RangeTombstoneMarker) unfiltered, helper, previousUnfilteredSize, version)
             : serializedSize((Row) unfiltered, helper, previousUnfilteredSize, version);
    }

    private long serializedSize(Row row, SerializationHelper helper, long previousUnfilteredSize, int version)
    {
        long size = 1; // flags

        if (hasExtendedFlags(row))
            size += 1; // extended flags

        if (!row.isStatic())
            size += Clustering.serializer.serializedSize(row.clustering(), version, helper.header.clusteringTypes());

        return size + serializedRowBodySize(row, helper, previousUnfilteredSize, version);
    }

    private long serializedRowBodySize(Row row, SerializationHelper helper, long previousUnfilteredSize, int version)
    {
        long size = 0;

        SerializationHeader header = helper.header;
        if (header.isForSSTable())
            size += TypeSizes.sizeofUnsignedVInt(previousUnfilteredSize);

        boolean isStatic = row.isStatic();
        LivenessInfo pkLiveness = row.primaryKeyLivenessInfo();
        Row.Deletion deletion = row.deletion();
        boolean hasComplexDeletion = row.hasComplexDeletion();
        boolean hasAllColumns = row.columnCount() == header.columns(isStatic).size();

        if (!pkLiveness.isEmpty())
            size += header.timestampSerializedSize(pkLiveness.timestamp());
        if (pkLiveness.isExpiring())
        {
            size += header.ttlSerializedSize(pkLiveness.ttl());
            size += header.localDeletionTimeSerializedSize(pkLiveness.localExpirationTime());
        }
        if (!deletion.isLive())
            size += header.deletionTimeSerializedSize(deletion.time(), version);

        if (!hasAllColumns)
            size += Columns.serializer.serializedSubsetSize(row.columns(), header.columns(isStatic));

        SearchIterator<ColumnMetadata, ColumnMetadata> si = helper.iterator(isStatic);
        return row.accumulate((data, v) -> {
            ColumnMetadata column = si.next(data.column());
            assert column != null;

            if (data.column.isSimple())
                return v + Cell.serializer.serializedSize((Cell<?>) data, column, pkLiveness, header);
            else
                return v + sizeOfComplexColumn((ComplexColumnData) data, column, hasComplexDeletion, pkLiveness, header,
                                               version);
        }, size);
    }

    private long sizeOfComplexColumn(ComplexColumnData data,
                                     ColumnMetadata column,
                                     boolean hasComplexDeletion,
                                     LivenessInfo rowLiveness,
                                     SerializationHeader header,
                                     int version)
    {
        long size = 0;

        if (hasComplexDeletion)
            size += header.deletionTimeSerializedSize(data.complexDeletion(), version);

        size += TypeSizes.sizeofUnsignedVInt(data.cellsCount());
        for (Cell<?> cell : data)
            size += Cell.serializer.serializedSize(cell, column, rowLiveness, header);

        return size;
    }

    private long serializedSize(RangeTombstoneMarker marker, SerializationHelper helper, long previousUnfilteredSize, int version)
    {
        assert !helper.header.isForSSTable();
        return 1 // flags
             + ClusteringBoundOrBoundary.serializer.serializedSize(marker.clustering(), version, helper.header.clusteringTypes())
             + serializedMarkerBodySize(marker, helper.header, previousUnfilteredSize, version);
    }

    private long serializedMarkerBodySize(RangeTombstoneMarker marker, SerializationHeader header, long previousUnfilteredSize, int version)
    {
        long size = 0;
        if (header.isForSSTable())
            size += TypeSizes.sizeofUnsignedVInt(previousUnfilteredSize);

        if (marker.isBoundary())
        {
            RangeTombstoneBoundaryMarker bm = (RangeTombstoneBoundaryMarker)marker;
            size += header.deletionTimeSerializedSize(bm.endDeletionTime(), version);
            size += header.deletionTimeSerializedSize(bm.startDeletionTime(), version);
        }
        else
        {
           size += header.deletionTimeSerializedSize(((RangeTombstoneBoundMarker)marker).deletionTime(), version);
        }
        return size;
    }

    public void writeEndOfPartition(DataOutputPlus out) throws IOException
    {
        out.writeByte((byte)1);
    }

    public long serializedSizeEndOfPartition()
    {
        return 1;
    }

    /**
     * Deserialize an {@link Unfiltered} from the provided input.
     *
     * @param in the input from which to deserialize.
     * @param header serialization header corresponding to the serialized data.
     * @param helper the helper to use for deserialization.
     * @param builder a row builder, passed here so we don't allocate a new one for every new row.
     * @return the deserialized {@link Unfiltered} or {@code null} if we've read the end of a partition. This method is
     * guaranteed to never return empty rows.
     */
    public Unfiltered deserialize(DataInputPlus in, SerializationHeader header, DeserializationHelper helper, Row.Builder builder)
    throws IOException
    {
        while (true)
        {
            Unfiltered unfiltered = deserializeOne(in, header, helper, builder);
            if (unfiltered == null)
                return null;

            // Skip empty rows, see deserializeOne javadoc
            if (!unfiltered.isEmpty())
                return unfiltered;
        }
    }

    /**
     * Deserialize a single {@link Unfiltered} from the provided input.
     * <p>
     * <b>WARNING:</b> this can return an empty row because it's possible there is a row serialized, but that row only
     * contains data for dropped columns, see CASSANDRA-13337. But as most code expect rows to not be empty, this isn't
     * meant to be exposed publicly.
     *
     * But as {@link UnfilteredRowIterator} should not return empty
     * rows, this mean consumer of this method should make sure to skip said empty rows.
     */
    private Unfiltered deserializeOne(DataInputPlus in, SerializationHeader header, DeserializationHelper helper, Row.Builder builder)
    throws IOException
    {
        // It wouldn't be wrong per-se to use an unsorted builder, but it would be inefficient so make sure we don't do it by mistake
        assert builder.isSorted();

        int flags = in.readUnsignedByte();
        if (isEndOfPartition(flags))
            return null;

        int extendedFlags = readExtendedFlags(in, flags);

        if (kind(flags) == Unfiltered.Kind.RANGE_TOMBSTONE_MARKER)
        {
            ClusteringBoundOrBoundary<byte[]> bound = ClusteringBoundOrBoundary.serializer.deserialize(in, helper.version, header.clusteringTypes());
            return deserializeMarkerBody(in, header, bound);
        }
        else
        {
            // deserializeStaticRow should be used for that.
            if (isStatic(extendedFlags))
                throw new IOException("Corrupt flags value for unfiltered partition (isStatic flag set): " + flags);

            builder.newRow(Clustering.serializer.deserialize(in, helper.version, header.clusteringTypes()));
            return deserializeRowBody(in, header, helper, flags, extendedFlags, builder);
        }
    }

    public Unfiltered deserializeTombstonesOnly(FileDataInput in, SerializationHeader header, DeserializationHelper helper)
    throws IOException
    {
        while (true)
        {
            int flags = in.readUnsignedByte();
            if (isEndOfPartition(flags))
                return null;

            int extendedFlags = readExtendedFlags(in, flags);

            if (kind(flags) == Unfiltered.Kind.RANGE_TOMBSTONE_MARKER)
            {
                ClusteringBoundOrBoundary<byte[]> bound = ClusteringBoundOrBoundary.serializer.deserialize(in, helper.version, header.clusteringTypes());
                return deserializeMarkerBody(in, header, bound);
            }
            else
            {
                assert !isStatic(extendedFlags); // deserializeStaticRow should be used for that.
                if ((flags & HAS_DELETION) != 0)
                {
                    assert header.isForSSTable();
                    boolean hasTimestamp = (flags & HAS_TIMESTAMP) != 0;
                    boolean hasTTL = (flags & HAS_TTL) != 0;
                    boolean deletionIsShadowable = (extendedFlags & HAS_SHADOWABLE_DELETION) != 0;
                    Clustering<byte[]> clustering = Clustering.serializer.deserialize(in, helper.version, header.clusteringTypes());
                    long nextPosition = in.readUnsignedVInt() + in.getFilePointer();
                    in.readUnsignedVInt(); // skip previous unfiltered size
                    if (hasTimestamp)
                    {
                        header.readTimestamp(in);
                        if (hasTTL)
                        {
                            header.readTTL(in);
                            header.readLocalDeletionTime(in);
                        }
                    }

                    Deletion deletion = new Row.Deletion(header.readDeletionTime(in), deletionIsShadowable);
                    in.seek(nextPosition);
                    return BTreeRow.emptyDeletedRow(clustering, deletion);
                }
                else
                {
                    Clustering.serializer.skip(in, helper.version, header.clusteringTypes());
                    skipRowBody(in);
                    // Continue with next item.
                }
            }
        }
    }

    public Row deserializeStaticRow(DataInputPlus in, SerializationHeader header, DeserializationHelper helper)
    throws IOException
    {
        int flags = in.readUnsignedByte();
        assert !isEndOfPartition(flags) && kind(flags) == Unfiltered.Kind.ROW && isExtended(flags) : flags;
        int extendedFlags = in.readUnsignedByte();
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(Clustering.STATIC_CLUSTERING);
        return deserializeRowBody(in, header, helper, flags, extendedFlags, builder);
    }

    public RangeTombstoneMarker deserializeMarkerBody(DataInputPlus in, SerializationHeader header, ClusteringBoundOrBoundary<?> bound)
    throws IOException
    {
        if (header.isForSSTable())
        {
            in.readUnsignedVInt(); // marker size
            in.readUnsignedVInt(); // previous unfiltered size
        }

        if (bound.isBoundary())
            return new RangeTombstoneBoundaryMarker((ClusteringBoundary<?>) bound, header.readDeletionTime(in), header.readDeletionTime(in));
        else
            return new RangeTombstoneBoundMarker((ClusteringBound<?>) bound, header.readDeletionTime(in));
    }

    public Row deserializeRowBody(DataInputPlus in,
                                  SerializationHeader header,
                                  DeserializationHelper helper,
                                  int flags,
                                  int extendedFlags,
                                  Row.Builder builder)
    throws IOException
    {
        try
        {
            boolean isStatic = isStatic(extendedFlags);
            boolean hasTimestamp = (flags & HAS_TIMESTAMP) != 0;
            boolean hasTTL = (flags & HAS_TTL) != 0;
            boolean hasDeletion = (flags & HAS_DELETION) != 0;
            boolean deletionIsShadowable = (extendedFlags & HAS_SHADOWABLE_DELETION) != 0;
            boolean hasComplexDeletion = (flags & HAS_COMPLEX_DELETION) != 0;
            boolean hasAllColumns = (flags & HAS_ALL_COLUMNS) != 0;
            Columns headerColumns = header.columns(isStatic);

            if (header.isForSSTable())
            {
                int rowSize = Math.toIntExact(in.readUnsignedVInt());
                in = new TrackedDataInputPlus(in, rowSize);
                in.readUnsignedVInt(); // previous unfiltered size
            }

            LivenessInfo rowLiveness = LivenessInfo.EMPTY;
            if (hasTimestamp)
            {
                long timestamp = header.readTimestamp(in);
                int ttl = hasTTL ? header.readTTL(in) : LivenessInfo.NO_TTL;
                assert ttl >= 0 : "Invalid TTL " + ttl;
                long localDeletionTime = hasTTL ? header.readLocalDeletionTime(in) : LivenessInfo.NO_EXPIRATION_TIME;

                localDeletionTime = Cell.decodeLocalDeletionTime(localDeletionTime, ttl, helper);

                rowLiveness = LivenessInfo.withExpirationTime(timestamp, ttl, localDeletionTime);
            }

            // A view sstable written by DSE, or view data sent by a DSE 6 peer or stored by DSE: the row's liveness comes from
            // the cell of its hidden column (see DseViewHiddenColumns, DseViewWireFormat); everything else takes the path below, unchanged.
            if (header.dseViewLivenessColumn() != null && !isStatic)
                return deserializeDseViewRowBody(in, header, helper, hasDeletion, deletionIsShadowable, hasComplexDeletion,
                                                 hasAllColumns, headerColumns, rowLiveness, builder);

            builder.addPrimaryKeyLivenessInfo(rowLiveness);
            builder.addRowDeletion(hasDeletion ? new Row.Deletion(header.readDeletionTime(in), deletionIsShadowable) : Row.Deletion.LIVE);

            Columns columns = hasAllColumns ? headerColumns : Columns.serializer.deserializeSubset(headerColumns, in);

            final LivenessInfo livenessInfo = rowLiveness;

            try
            {
                DataInputPlus finalIn = in;
                columns.apply(column -> {
                    try
                    {
                        if (column.isSimple())
                            readSimpleColumn(column, finalIn, header, helper, builder, livenessInfo);
                        else
                            readComplexColumn(column, finalIn, header, helper, hasComplexDeletion, builder, livenessInfo);
                    }
                    catch (IOException e)
                    {
                        throw new WrappedException(e);
                    }
                });
            }
            catch (WrappedException e)
            {
                if (e.getCause() instanceof IOException)
                    throw (IOException) e.getCause();

                throw e;
            }

            return builder.build();
        }
        catch (RuntimeException | AssertionError e)
        {
            // Corrupted data could be such that it triggers an assertion in the row Builder, or break one of its assumption.
            // Of course, a bug in said builder could also trigger this, but it's impossible a priori to always make the distinction
            // between a real bug and data corrupted in just the bad way. Besides, re-throwing as an IOException doesn't hide the
            // exception, it just make we catch it properly and mark the sstable as corrupted.
            throw new IOException("Error building row with data deserialized from " + in, e);
        }
    }

    /**
     * The rest of {@link #deserializeRowBody} for a row of a materialized view sstable written by DSE, whose header
     * names DSE's hidden column of a regular base column in the view primary key, or of the view data a DSE 6 peer
     * sent or DSE stored on the disk of this node (see {@link org.apache.cassandra.db.view.DseViewWireFormat}): DSE ignores the primary key
     * liveness of such a row, which is live exactly when that hidden cell is, so the row gets the liveness of the
     * cell ({@link DseViewHiddenColumns#livenessOf}), or, when it has no such cell,
     * {@link DseViewHiddenColumns#LIVENESS_WITHOUT_HIDDEN_CELL} when it comes from an sstable and none when it comes
     * from a DSE 6 peer or from a view update DSE stored; the cell itself is dropped.
     * The liveness is added once the cells are read, since the cells may be encoded relative to the liveness
     * written in the row.
     */
    private Row deserializeDseViewRowBody(DataInputPlus in,
                                          SerializationHeader header,
                                          DeserializationHelper helper,
                                          boolean hasDeletion,
                                          boolean deletionIsShadowable,
                                          boolean hasComplexDeletion,
                                          boolean hasAllColumns,
                                          Columns headerColumns,
                                          LivenessInfo rowLiveness,
                                          Row.Builder builder)
    throws IOException
    {
        ColumnMetadata livenessColumn = header.dseViewLivenessColumn();
        builder.addRowDeletion(hasDeletion ? new Row.Deletion(header.readDeletionTime(in), deletionIsShadowable) : Row.Deletion.LIVE);

        Columns columns = hasAllColumns ? headerColumns : Columns.serializer.deserializeSubset(headerColumns, in);
        Cell<?>[] livenessCell = new Cell<?>[1];
        try
        {
            columns.apply(column -> {
                try
                {
                    if (column == livenessColumn)
                        livenessCell[0] = Cell.serializer.deserialize(in, rowLiveness, column, header, helper, ByteArrayAccessor.instance);
                    else if (column.isSimple())
                        readSimpleColumn(column, in, header, helper, builder, rowLiveness);
                    else
                        readComplexColumn(column, in, header, helper, hasComplexDeletion, builder, rowLiveness);
                }
                catch (IOException e)
                {
                    throw new WrappedException(e);
                }
            });
        }
        catch (WrappedException e)
        {
            if (e.getCause() instanceof IOException)
                throw (IOException) e.getCause();

            throw e;
        }

        // the builder does not keep a liveness the row deletion shadows
        if (livenessCell[0] != null)
            builder.addPrimaryKeyLivenessInfo(DseViewHiddenColumns.livenessOf(livenessCell[0]));
        // dead for DSE without the hidden cell, unless another source has it (a header read from an sstable; the view data
        // of a DSE 6 peer, or a view update DSE stored, keeps no liveness)
        else if (header.isForSSTable())
            builder.addPrimaryKeyLivenessInfo(DseViewHiddenColumns.LIVENESS_WITHOUT_HIDDEN_CELL);
        return builder.build();
    }

    private void readSimpleColumn(ColumnMetadata column, DataInputPlus in, SerializationHeader header, DeserializationHelper helper, Row.Builder builder, LivenessInfo rowLiveness)
    throws IOException
    {
        if (helper.includes(column))
        {
            Cell<byte[]> cell = Cell.serializer.deserialize(in, rowLiveness, column, header, helper, ByteArrayAccessor.instance);
            if (helper.includes(cell, rowLiveness) && !helper.isDropped(cell, false))
                builder.addCell(cell);
        }
        else
        {
            Cell.serializer.skip(in, column, header);
        }
    }

    private void readComplexColumn(ColumnMetadata column, DataInputPlus in, SerializationHeader header, DeserializationHelper helper, boolean hasComplexDeletion, Row.Builder builder, LivenessInfo rowLiveness)
    throws IOException
    {
        if (helper.includes(column))
        {
            helper.startOfComplexColumn(column);
            if (hasComplexDeletion)
            {
                DeletionTime complexDeletion = header.readDeletionTime(in);
                if (complexDeletion.localDeletionTime() < 0)
                {
                    if (MessagingService.Version.supportsExtendedDeletionTime(helper.version))
                        complexDeletion = DeletionTime.build(complexDeletion.markedForDeleteAt(), CellData.deletionTimeUnsignedIntegerToLong((int) complexDeletion.localDeletionTime()));
                    else
                        complexDeletion = DeletionTime.build(complexDeletion.markedForDeleteAt(), Cell.INVALID_DELETION_TIME);
                }
                if (!helper.isDroppedComplexDeletion(complexDeletion))
                    builder.addComplexDeletion(column, complexDeletion);
            }

            int count = in.readUnsignedVInt32();
            while (--count >= 0)
            {
                Cell<byte[]> cell = Cell.serializer.deserialize(in, rowLiveness, column, header, helper, ByteArrayAccessor.instance);
                if (helper.includes(cell, rowLiveness) && !helper.isDropped(cell, true))
                    builder.addCell(cell);
            }

            helper.endOfComplexColumn();
        }
        else
        {
            skipComplexColumn(in, column, header, hasComplexDeletion);
        }
    }

    public void skipRowBody(DataInputPlus in) throws IOException
    {
        int rowSize = in.readUnsignedVInt32();
        in.skipBytesFully(rowSize);
    }

    public void skipStaticRow(DataInputPlus in, SerializationHeader header, DeserializationHelper helper) throws IOException
    {
        int flags = in.readUnsignedByte();
        assert !isEndOfPartition(flags) && kind(flags) == Unfiltered.Kind.ROW && isExtended(flags) : "Flags is " + flags;
        int extendedFlags = in.readUnsignedByte();
        assert isStatic(extendedFlags);
        skipRowBody(in);
    }

    public void skipMarkerBody(DataInputPlus in) throws IOException
    {
        int markerSize = in.readUnsignedVInt32();
        in.skipBytesFully(markerSize);
    }

    private void skipComplexColumn(DataInputPlus in, ColumnMetadata column, SerializationHeader header, boolean hasComplexDeletion)
    throws IOException
    {
        if (hasComplexDeletion)
            header.skipDeletionTime(in);

        int count = in.readUnsignedVInt32();
        while (--count >= 0)
            Cell.serializer.skip(in, column, header);
    }

    public static boolean isEndOfPartition(int flags)
    {
        return (flags & END_OF_PARTITION) != 0;
    }

    public static Unfiltered.Kind kind(int flags)
    {
        return (flags & IS_MARKER) != 0 ? Unfiltered.Kind.RANGE_TOMBSTONE_MARKER : Unfiltered.Kind.ROW;
    }

    public static boolean isStatic(int extendedFlags)
    {
        return (extendedFlags & IS_STATIC) != 0;
    }

    private static boolean isExtended(int flags)
    {
        return (flags & EXTENSION_FLAG) != 0;
    }

    public static int readExtendedFlags(DataInputPlus in, int flags) throws IOException
    {
        return isExtended(flags) ? in.readUnsignedByte() : 0;
    }

    public static boolean hasExtendedFlags(Row row)
    {
        return row.isStatic() || row.deletion().isShadowable();
    }
}
