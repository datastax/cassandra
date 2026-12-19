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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.db.rows.UnwritableDroppedColumnException;
import org.apache.cassandra.exceptions.InvalidColumnTypeException;
import org.apache.cassandra.exceptions.UnknownColumnException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.IMetadataComponentSerializer;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Dse51ColumnTypes;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.AbstractTypeSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

public class SerializationHeader
{
    private final static Logger logger = LoggerFactory.getLogger(SerializationHeader.class);

    public static final Serializer serializer = new Serializer();

    private final boolean isForSSTable;

    private final AbstractType<?> keyType;
    private final List<AbstractType<?>> clusteringTypes;

    private final RegularAndStaticColumns columns;
    private final EncodingStats stats;

    private final Map<ByteBuffer, AbstractType<?>> typeMap;

    // the columns whose type in an sstable's header is a frozen UDT with fewer fields than the schema's, with that type
    @Nullable
    private final Map<ByteBuffer, ColumnMetadata> udtColumnsAsWritten;

    /** LIVE is written as Cassandra 3.x writes it, for an sstable of a 3.x version ({@link #forSSTableVersion}). */
    private final boolean pre40LiveDeletionTime;

    /** Dropped columns of a type DSE 5.1 does not read are left out of the columns ({@link #forSSTableVersion}). */
    private final boolean omitsDroppedColumns;

    private SerializationHeader(boolean isForSSTable,
                                AbstractType<?> keyType,
                                List<AbstractType<?>> clusteringTypes,
                                RegularAndStaticColumns columns,
                                EncodingStats stats,
                                Map<ByteBuffer, AbstractType<?>> typeMap)
    {
        this(isForSSTable, keyType, clusteringTypes, columns, stats, typeMap, null, false, false);
    }

    private SerializationHeader(boolean isForSSTable,
                                AbstractType<?> keyType,
                                List<AbstractType<?>> clusteringTypes,
                                RegularAndStaticColumns columns,
                                EncodingStats stats,
                                Map<ByteBuffer, AbstractType<?>> typeMap,
                                @Nullable Map<ByteBuffer, ColumnMetadata> udtColumnsAsWritten,
                                boolean pre40LiveDeletionTime,
                                boolean omitsDroppedColumns)
    {
        this.isForSSTable = isForSSTable;
        this.keyType = keyType;
        this.clusteringTypes = clusteringTypes;
        this.columns = columns;
        this.stats = stats;
        this.typeMap = typeMap;
        this.udtColumnsAsWritten = udtColumnsAsWritten;
        this.pre40LiveDeletionTime = pre40LiveDeletionTime;
        this.omitsDroppedColumns = omitsDroppedColumns;
    }

    public static SerializationHeader makeWithoutStats(TableMetadata metadata)
    {
        return new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS);
    }

    public static SerializationHeader make(TableMetadata metadata, Collection<SSTableReader> sstables)
    {
        // The serialization header has to be computed before the start of compaction (since it's used to write)
        // the result. This means that when compacting multiple sources, we won't have perfectly accurate stats
        // (for EncodingStats) since compaction may delete, purge and generally merge rows in unknown ways. This is
        // kind of ok because those stats are only used for optimizing the underlying storage format and so we
        // just have to strive for as good as possible. Currently, we stick to a relatively naive merge of existing
        // global stats because it's simple and probably good enough in most situation but we could probably
        // improve our margin of inaccuracy through the use of more fine-grained stats in the future.
        // Note however that to avoid seeing our accuracy degrade through successive compactions, we don't base
        // our stats merging on the compacted files headers, which as we just said can be somewhat inaccurate,
        // but rather on their stats stored in StatsMetadata that are fully accurate.
        EncodingStats.Collector stats = new EncodingStats.Collector();
        RegularAndStaticColumns.Builder columns = RegularAndStaticColumns.builder();
        // We need to order the SSTables by descending generation to be sure that we use latest column metadata.
        for (SSTableReader sstable : orderByDescendingGeneration(sstables))
        {
            stats.updateTimestamp(sstable.getMinTimestamp());
            stats.updateLocalDeletionTime(sstable.getMinLocalDeletionTime());
            stats.updateTTL(sstable.getMinTTL());
            columns.addAll(sstable.header.columns());
        }
        return new SerializationHeader(true, metadata, columns.build(), stats.get());
    }

    private static Collection<SSTableReader> orderByDescendingGeneration(Collection<SSTableReader> sstables)
    {
        if (sstables.size() < 2)
            return sstables;

        List<SSTableReader> readers = new ArrayList<>(sstables);
        readers.sort(SSTableReader.idReverseComparator);
        return readers;
    }

    public SerializationHeader(boolean isForSSTable,
                               TableMetadata metadata,
                               RegularAndStaticColumns columns,
                               EncodingStats stats)
    {
        this(isForSSTable,
             metadata.partitionKeyType,
             metadata.comparator.subtypes(),
             columns,
             stats,
             null);
    }

    /**
     * A header for messaging at {@code version}: at a pre-4.0 version (DSE modes only) one that refuses
     * a local deletion time past 2038 as it writes it ({@link #withPre40DeletionTimeCheck}).
     */
    public static SerializationHeader forMessaging(TableMetadata metadata,
                                                   RegularAndStaticColumns columns,
                                                   EncodingStats stats,
                                                   int version)
    {
        return DseCompat.isPre40Layout(version)
               ? new Pre40SerializationHeader(metadata.partitionKeyType, metadata.comparator.subtypes(), columns, stats,
                                              null, version)
               : new SerializationHeader(false, metadata, columns, stats);
    }

    public RegularAndStaticColumns columns()
    {
        return columns;
    }

    /**
     * This header for the rows of an sstable of {@code version}: for a 3.x version (big {@code me}, DSE 5.1), one
     * that writes LIVE with the local deletion time {@code Integer.MAX_VALUE} its 32-bit readers take for LIVE. Written
     * for DSE 5.1, it also leaves out the dropped columns that the header of a rewritten sstable lists with a type
     * DSE 5.1 does not read ({@link Dse51ColumnTypes#unreadable}), such as the non-frozen tuple of a dropped non-frozen
     * UDT. The cells of a dropped column older than its drop are not read; a row that still has data of such a column,
     * newer than the drop, is refused with {@link UnwritableDroppedColumnException} ({@link UnfilteredSerializer}).
     * The other dropped columns stay, with their data newer than the drop. The columns DSE 5.1 defines with another
     * type have that type ({@link Dse51SystemTables#columnInDse51SSTable}).
     */
    public SerializationHeader forSSTableVersion(Version version)
    {
        // a header of another version's writer (a scrub, a stream) does not carry its encoding over
        boolean pre40 = isForSSTable && version.hasPre40Encoding();
        if (pre40 == pre40LiveDeletionTime)
            return this;
        if (!pre40 || !DseCompat.writesForDse51())
            return new SerializationHeader(isForSSTable, keyType, clusteringTypes, columns, stats, typeMap,
                                           udtColumnsAsWritten, pre40, false);
        RegularAndStaticColumns.Builder written = RegularAndStaticColumns.builder();
        // the types the cells are written with, those of a header read from an sstable included
        Map<ByteBuffer, AbstractType<?>> writtenTypes = typeMap == null ? null : new HashMap<>(typeMap);
        boolean omitsDropped = false;
        for (ColumnMetadata column : columns)
        {
            if (column.isDropped() && Dse51ColumnTypes.unreadable(column.type) != null)
            {
                omitsDropped = true;
                continue;
            }
            ColumnMetadata inDse51 = Dse51SystemTables.columnInDse51SSTable(column);
            written.add(inDse51);
            if (writtenTypes != null && inDse51 != column)
                writtenTypes.put(column.name.bytes, inDse51.type);
        }
        return new SerializationHeader(isForSSTable, keyType, clusteringTypes, written.build(), stats, writtenTypes,
                                       udtColumnsAsWritten, pre40, omitsDropped);
    }

    /**
     * Whether dropped columns of a type DSE 5.1 does not read are left out ({@link #forSSTableVersion}): a row with
     * data of one is refused.
     */
    public boolean omitsDroppedColumns()
    {
        return omitsDroppedColumns;
    }

    public boolean hasStatic()
    {
        return !columns.statics.isEmpty();
    }

    public boolean isForSSTable()
    {
        return isForSSTable;
    }

    public EncodingStats stats()
    {
        return stats;
    }

    public AbstractType<?> keyType()
    {
        return keyType;
    }

    public List<AbstractType<?>> clusteringTypes()
    {
        return clusteringTypes;
    }

    public Columns columns(boolean isStatic)
    {
        return isStatic ? columns.statics : columns.regulars;
    }

    public AbstractType<?> getType(ColumnMetadata column)
    {
        return typeMap == null ? column.type : typeMap.get(column.name.bytes);
    }

    /**
     * Whether {@link #columnAsWritten} gives some column another type.
     */
    public boolean hasUdtColumnsAsWritten()
    {
        return udtColumnsAsWritten != null;
    }

    /**
     * In the DSE 6 modes, {@code column} with the type this sstable header records for it if that is a frozen UDT with
     * fewer fields than the schema's; {@code column} itself otherwise, and for a dropped column.
     */
    public ColumnMetadata columnAsWritten(ColumnMetadata column)
    {
        if (udtColumnsAsWritten == null || column.isDropped())
            return column;
        ColumnMetadata asWritten = udtColumnsAsWritten.get(column.name.bytes);
        return asWritten == null ? column : asWritten;
    }

    public void writeTimestamp(long timestamp, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt(timestamp - stats.minTimestamp);
    }

    /**
     * This messaging header, refusing a local deletion time past 2038 as it writes it
     * ({@link UnfilteredSerializer#checkPre40DeletionTime}): for what is serialized at the pre-4.0 {@code version}.
     */
    public SerializationHeader withPre40DeletionTimeCheck(int version)
    {
        assert !isForSSTable;
        if (this instanceof Pre40SerializationHeader && ((Pre40SerializationHeader) this).version == version)
            return this;
        return new Pre40SerializationHeader(keyType, clusteringTypes, columns, stats, typeMap, version);
    }

    private static final class Pre40SerializationHeader extends SerializationHeader
    {
        private final int version;

        private Pre40SerializationHeader(AbstractType<?> keyType,
                                         List<AbstractType<?>> clusteringTypes,
                                         RegularAndStaticColumns columns,
                                         EncodingStats stats,
                                         Map<ByteBuffer, AbstractType<?>> typeMap,
                                         int version)
        {
            super(false, keyType, clusteringTypes, columns, stats, typeMap);
            this.version = version;
        }

        @Override
        public void writeLocalDeletionTime(long localDeletionTime, DataOutputPlus out) throws IOException
        {
            UnfilteredSerializer.checkPre40DeletionTime(localDeletionTime, version);
            super.writeLocalDeletionTime(localDeletionTime, out);
        }
    }

    public void writeLocalDeletionTime(long localDeletionTime, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32((int) (localDeletionTime - stats.minLocalDeletionTime));
    }

    public void writeTTL(int ttl, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(ttl - stats.minTTL);
    }

    public void writeDeletionTime(DeletionTime dt, DataOutputPlus out) throws IOException
    {
        writeTimestamp(dt.markedForDeleteAt(), out);
        // LIVE DeletionTime has localDeletionTime=Long.MAX_VALUE which overflows the 32-bit delta encoding
        // (Long.MAX_VALUE - minLocalDeletionTime doesn't fit in an int). Write a zero delta instead;
        // the read side recognizes LIVE by markedForDeleteAt == Long.MIN_VALUE.
        if (dt.isLive())
        {
            if (pre40LiveDeletionTime)
                out.writeUnsignedVInt32(pre40LiveLocalDeletionTimeDelta());
            else
                writeLocalDeletionTime(stats.minLocalDeletionTime, out);
        }
        else
        {
            writeLocalDeletionTime(dt.localDeletionTime(), out);
        }
    }

    /**
     * Writes {@code dt} as {@link #writeDeletionTime(DeletionTime, DataOutputPlus)} does, but for a LIVE deletion
     * time that DSE 6 may read: sent to a pre-4.0 peer (a DSE 6 node, in DSE 6 compatibility mode), or written in an
     * sstable while sstables are written for DSE 6 ({@link DseCompat#writesForDse6()}), which reads
     * them after a rollback. DSE 6, like Cassandra 3.x, reads the local deletion time as a 32-bit delta from the
     * header's minimum and takes a deletion time for LIVE only when that time is {@code Integer.MAX_VALUE}: LIVE is
     * written with the delta that decodes to it, as Cassandra 3.x writes it. With the zero delta of the default
     * encoding DSE 6 would read LIVE as a deletion, and the row layout writes one for every complex column of a row as
     * soon as one of them has a complex deletion: its digests would no longer match those of the data DSE 6 wrote.
     * This software reads both encodings as LIVE ({@link #readDeletionTime}). In every DSE mode, {@code DSE_5_1}
     * included, the versions from 4.0 on without extended deletion times (12, the storage version of the rows of
     * system.paxos and system.batches, which DSE reads after a rollback in place) take the same form: there DSE 5.1
     * reads the zero delta as a complex deletion at {@code Long.MIN_VALUE}, which its row builder drops, so the form
     * only makes the stored bytes those DSE 5.1 writes. The other messages from 4.0 on, and sstables and messages
     * without the mode, keep the default encoding.
     *
     * @param version the messaging version {@code dt} is serialized at
     */
    public void writeDeletionTime(DeletionTime dt, DataOutputPlus out, int version) throws IOException
    {
        if (dt.isLive() && isFor32BitReader(version))
        {
            writeTimestamp(dt.markedForDeleteAt(), out);
            out.writeUnsignedVInt32(pre40LiveLocalDeletionTimeDelta(version));
        }
        else
        {
            writeDeletionTime(dt, out);
        }
    }

    /**
     * True for a header for messaging serialized in a DSE mode at a version without extended deletion times: a pre-4.0
     * version, which only the DSE modes use, or one from 4.0 on (12, the storage version of the rows of
     * {@code system.paxos} and {@code system.batches}, which DSE reads after a rollback in place; HCD 1.x's and DSE
     * 6.8's, which only the DSE 6 modes use); and for an sstable written for DSE 6.
     */
    private boolean isFor32BitReader(int version)
    {
        if (isForSSTable)
            return DseCompat.writesForDse6();
        return DseCompat.enabled() && !MessagingService.Version.supportsExtendedDeletionTime(version);
    }

    /**
     * The delta a 32-bit reader adds to the header's minimum local deletion time to get {@code Integer.MAX_VALUE}, in
     * 32-bit arithmetic as Cassandra 3.x computes it. The minimum fits in 32 bits, since no deletion time past 2038 is
     * serialized or written in a DSE compatibility mode, which caps them; a minimum past 2038 is refused as such a
     * deletion time is ({@link UnfilteredSerializer#checkPre40DeletionTime}, and for an sstable
     * {@link #checkDse6SSTableDeletionTime}), whether or not assertions are enabled. The minimum is never
     * {@link Cell#NO_DELETION_TIME}, which those checks let through: {@link EncodingStats} stores its epoch instead.
     */
    private int pre40LiveLocalDeletionTimeDelta(int version)
    {
        if (isForSSTable)
            checkDse6SSTableDeletionTime(stats.minLocalDeletionTime);
        else
            UnfilteredSerializer.checkPre40DeletionTime(stats.minLocalDeletionTime, version);
        return pre40LiveLocalDeletionTimeDelta();
    }

    /**
     * For big {@code me}: computed in 32 bits as its reader adds it, so a minimum outside
     * {@code [0, Integer.MAX_VALUE]} (CASSANDRA-14092 data) wraps as the reader's sum does.
     */
    private int pre40LiveLocalDeletionTimeDelta()
    {
        return Integer.MAX_VALUE - (int) stats.minLocalDeletionTime;
    }

    /**
     * Fails the write of a DSE 6 sstable (32-bit deletion times) with a deletion time past 2038; never fires, as
     * the DSE modes cap deletion times as {@code HCD_1} does.
     */
    private static void checkDse6SSTableDeletionTime(long localDeletionTime)
    {
        if (localDeletionTime > CellData.MAX_DELETION_TIME_2038_LEGACY_CAP
            && localDeletionTime != Cell.NO_DELETION_TIME)
            throw new IllegalStateException("DSE 6 compatibility mode: local deletion time " + localDeletionTime +
                                            " is past 2038 and cannot be written in an sstable that DSE 6 reads," +
                                            " whose deletion times are 32-bit");
    }

    public long readTimestamp(DataInputPlus in) throws IOException
    {
        return in.readUnsignedVInt() + stats.minTimestamp;
    }

    public long readLocalDeletionTime(DataInputPlus in) throws IOException
    {
        return in.readUnsignedVInt32() + stats.minLocalDeletionTime;
    }

    public int readTTL(DataInputPlus in) throws IOException
    {
        return in.readUnsignedVInt32() + stats.minTTL;
    }

    public DeletionTime readDeletionTime(DataInputPlus in) throws IOException
    {
        long markedAt = readTimestamp(in);
        long localDeletionTime = readLocalDeletionTime(in);
        // markedForDeleteAt == Long.MIN_VALUE means LIVE (no deletion). The localDeletionTime may be corrupt
        // due to a 32-bit overflow bug in the delta encoding of Long.MAX_VALUE (CASSANDRA-14227), so we
        // ignore it and return LIVE directly. This handles both old (broken) and new (fixed) sstables.
        if (markedAt == Long.MIN_VALUE)
            return DeletionTime.LIVE;
        return DeletionTime.build(markedAt, localDeletionTime);
    }

    public long timestampSerializedSize(long timestamp)
    {
        return TypeSizes.sizeofUnsignedVInt(timestamp - stats.minTimestamp);
    }

    public long localDeletionTimeSerializedSize(long localDeletionTime)
    {
        return TypeSizes.sizeofUnsignedVInt(localDeletionTime - stats.minLocalDeletionTime);
    }

    public long ttlSerializedSize(int ttl)
    {
        return TypeSizes.sizeofUnsignedVInt(ttl - stats.minTTL);
    }

    public long deletionTimeSerializedSize(DeletionTime dt)
    {
        if (pre40LiveDeletionTime && dt.isLive())
            return timestampSerializedSize(dt.markedForDeleteAt())
                   + TypeSizes.sizeofUnsignedVInt(pre40LiveLocalDeletionTimeDelta());
        return timestampSerializedSize(dt.markedForDeleteAt())
               + localDeletionTimeSerializedSize(dt.isLive() ? stats.minLocalDeletionTime : dt.localDeletionTime());
    }

    /** The size of {@code dt} as {@link #writeDeletionTime(DeletionTime, DataOutputPlus, int)} writes it. */
    public long deletionTimeSerializedSize(DeletionTime dt, int version)
    {
        if (dt.isLive() && isFor32BitReader(version))
            return timestampSerializedSize(dt.markedForDeleteAt())
                   + TypeSizes.sizeofUnsignedVInt(pre40LiveLocalDeletionTimeDelta(version));
        return deletionTimeSerializedSize(dt);
    }

    public void skipTimestamp(DataInputPlus in) throws IOException
    {
        in.readUnsignedVInt();
    }

    public void skipLocalDeletionTime(DataInputPlus in) throws IOException
    {
        in.readUnsignedVInt();
    }

    public void skipTTL(DataInputPlus in) throws IOException
    {
        in.readUnsignedVInt();
    }

    public void skipDeletionTime(DataInputPlus in) throws IOException
    {
        skipTimestamp(in);
        skipLocalDeletionTime(in);
    }

    public Component toComponent()
    {
        LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns = new LinkedHashMap<>();
        LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns = new LinkedHashMap<>();
        for (ColumnMetadata column : columns.statics)
            staticColumns.put(column.name.bytes, column.type);
        for (ColumnMetadata column : columns.regulars)
            regularColumns.put(column.name.bytes, column.type);
        return new Component(keyType, clusteringTypes, staticColumns, regularColumns, stats);
    }

    @Override
    public String toString()
    {
        return String.format("SerializationHeader[key=%s, cks=%s, columns=%s, stats=%s, typeMap=%s]", keyType, clusteringTypes, columns, stats, typeMap);
    }

    /**
     * We need the TableMetadata to properly deserialize a SerializationHeader but it's clunky to pass that to
     * a SSTable component, so we use this temporary object to delay the actual need for the metadata.
     */
    public static class Component extends MetadataComponent
    {
        private final AbstractType<?> keyType;
        private final List<AbstractType<?>> clusteringTypes;
        private final LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns;
        private final LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns;
        private final EncodingStats stats;

        private Component(AbstractType<?> keyType,
                          List<AbstractType<?>> clusteringTypes,
                          LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns,
                          LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns,
                          EncodingStats stats)
        {
            this.keyType = keyType;
            this.clusteringTypes = clusteringTypes;
            this.staticColumns = staticColumns;
            this.regularColumns = regularColumns;
            this.stats = stats;
        }

        /**
         * <em>Only</em> exposed for {@link org.apache.cassandra.io.sstable.SSTableHeaderFix}.
         */
        public static Component buildComponentForTools(AbstractType<?> keyType,
                                                       List<AbstractType<?>> clusteringTypes,
                                                       LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns,
                                                       LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns,
                                                       EncodingStats stats)
        {
            return new Component(keyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

        public MetadataType getType()
        {
            return MetadataType.HEADER;
        }

        private static AbstractType<?> validateAndMaybeFixColumnType(String description,
                                                                     TableMetadata metadata,
                                                                     ByteBuffer columnName,
                                                                     AbstractType<?> type,
                                                                     boolean allowImplicitlyFrozenTuples,
                                                                     boolean isForOfflineTool)
        {
            boolean dropped = metadata.getDroppedColumn(columnName) != null;
            boolean isPrimaryKeyColumn = Iterables.any(metadata.primaryKeyColumns(), cd -> cd.name.bytes.equals(columnName));

            try
            {
                type.validateForColumn(columnName, isPrimaryKeyColumn, metadata.isCounter(), isForOfflineTool, true);
                return type;
            }
            catch (InvalidColumnTypeException e)
            {
                // Always try to fix tuple types regardless of allowImplicitlyFrozenTuples. Tuples are
                // always implicitly frozen in CQL, so a multi-cell tuple indicates old data that needs fixing.
                // The allowImplicitlyFrozenTuples flag controls whether to allow implicit freezing for OTHER types
                // (like UDTs), but tuples must always be frozen to ensure consistent column ordering.
                boolean shouldTryFix = allowImplicitlyFrozenTuples || isForOfflineTool || type.isTuple();
                AbstractType<?> fixed = shouldTryFix ? tryFix(type, columnName, isPrimaryKeyColumn, metadata.isCounter(), dropped, isForOfflineTool) : null;
                if (fixed == null)
                {
                    // We don't know how to fix. We throw an error here because reading such table may result in corruption
                    String msg = String.format("Error reading SSTable header %s, the type for column %s in %s is %s, which is invalid (%s); " +
                                               "The type could not be automatically fixed.",
                                               description, ColumnIdentifier.toCQLString(columnName), metadata, type.asCQL3Type().toSchemaString(),
                                               e.getMessage());
                    throw new IllegalArgumentException(msg, e);
                }
                else
                {
                    // For dropped tuple columns, use the schema's dropped column type to determine the correct
                    // isMultiCell. We cannot rely on the SSTable header's isMultiCell because old SSTable formats
                    // (e.g. C41) may incorrectly record plain tuples (TupleType, not UserType) as multi-cell
                    // even though they were always implicitly frozen (single-cell) in CQL. The schema's dropped
                    // column type is the authoritative source because it preserves the original column type at
                    // drop time: plain tuples are recorded
                    // as frozen<tuple<...>> (single-cell), while non-frozen UDTs are recorded as the UDT type
                    // (multi-cell). If the schema entry is missing, we keep the tryFix default (frozen for tuples).
                    if (dropped && fixed.isTuple())
                    {
                        ColumnMetadata droppedColumn = metadata.getDroppedColumn(columnName);
                        if (droppedColumn != null && droppedColumn.type.isMultiCell() != fixed.isMultiCell())
                        {
                            logger.debug("Adjusting dropped column {} isMultiCell from {} to {} to match schema",
                                         ColumnIdentifier.toCQLString(columnName), fixed.isMultiCell(), droppedColumn.type.isMultiCell());
                            fixed = fixed.with(fixed.subTypes(), droppedColumn.type.isMultiCell());
                        }
                    }
                    logger.debug("Error reading SSTable header {}, the type for column {} in {} is {}, which is " +
                                 "invalid ({}); The type has been automatically fixed to {}, but please contact " +
                                 "support if this is incorrect",
                                 description, ColumnIdentifier.toCQLString(columnName), metadata, type.asCQL3Type().toSchemaString(),
                                 e.getMessage(), fixed.asCQL3Type().toSchemaString());
                    return fixed;
                }
            }
        }

        /**
         * Attempts to return a "fixed" (and thus valid) version of the type. Doing is so is only possible in restrained
         * case where we know why the type is invalid and are confident we know what it should be.
         *
         * @return if we know how to auto-magically fix the invalid type that triggered this exception, the hopefully
         * fixed version of said type. Otherwise, {@code null}.
         */
        public static AbstractType<?> tryFix(AbstractType<?> invalidType, ByteBuffer name, boolean isPrimaryKeyColumn, boolean isCounterTable, boolean isDroppedColumn, boolean isForOfflineTool)
        {
            AbstractType<?> fixed = tryFixInternal(invalidType, isPrimaryKeyColumn, isDroppedColumn);
            if (fixed != null)
            {
                try
                {
                    // Make doubly sure the fixed type is valid before returning it.
                    fixed.validateForColumn(name, isPrimaryKeyColumn, isCounterTable, isForOfflineTool, true);
                    return fixed;
                }
                catch (InvalidColumnTypeException e2)
                {
                    // Continue as if we hadn't been able to fix, since we haven't
                }
            }
            return null;
        }

        private static AbstractType<?> tryFixInternal(AbstractType<?> invalidType, boolean isPrimaryKeyColumn, boolean isDroppedColumn)
        {
            if (isPrimaryKeyColumn)
            {
                // The only issue we have a fix to in that case if the type is not frozen; we can then just freeze it.
                if (invalidType.isMultiCell())
                    return invalidType.freeze();
            }
            else
            {
                // Here again, it's mainly issues of frozen-ness that are fixable, namely multi-cell types that either:
                // - are plain tuples (TupleType, not UserType) which _should_ be frozen. In which case we freeze it.
                // - has non-frozen subtypes. In which case, we just freeze all subtypes.
                if (invalidType.isMultiCell())
                {
                    // For tuples, default to frozen (isMultiCell=false) since plain tuples (TupleType) in CQL are
                    // always implicitly frozen. For dropped columns, validateAndMaybeFixColumnType will adjust
                    // the isMultiCell to match the schema's dropped column type, which preserves the original
                    // frozen status from before the column was dropped.
                    boolean isMultiCell = !invalidType.isTuple();
                    return invalidType.with(AbstractType.freeze(invalidType.subTypes()), isMultiCell);
                }

            }
            // In other case, we don't know how to fix (at least somewhat auto-magically) and will have to fail.
            return null;
        }

        private static AbstractType<?> validateAndMaybeFixPartitionKeyType(String descriptor,
                                                                           TableMetadata metadata,
                                                                           AbstractType<?> fullType,
                                                                           boolean allowImplicitlyFrozenTuples,
                                                                           boolean isForOfflineTool)
        {
            List<ColumnMetadata> pkColumns = metadata.partitionKeyColumns();
            int pkCount = pkColumns.size();

            if (pkCount == 1)
                return validateAndMaybeFixColumnType(descriptor, metadata, pkColumns.get(0).name.bytes, fullType, allowImplicitlyFrozenTuples, isForOfflineTool);

            List<AbstractType<?>> subTypes = fullType.subTypes();
            assert fullType instanceof CompositeType && subTypes.size() == pkCount
            : String.format("In %s, got %s as table %s partition key type but partition key is %s",
                            descriptor, fullType, metadata, pkColumns);

            return CompositeType.getInstance(validateAndMaybeFixPKTypes(descriptor, metadata, pkColumns, subTypes, allowImplicitlyFrozenTuples, isForOfflineTool));
        }

        private static List<AbstractType<?>> validateAndMaybeFixPKTypes(String descriptor,
                                                                        TableMetadata table,
                                                                        List<ColumnMetadata> pkColumns,
                                                                        List<AbstractType<?>> pkTypes,
                                                                        boolean allowImplicitlyFrozenTuples,
                                                                        boolean isForOfflineTool)
        {
            int count = pkTypes.size();
            List<AbstractType<?>> updated = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
            {
                updated.add(validateAndMaybeFixColumnType(descriptor,
                                                          table,
                                                          pkColumns.get(i).name.bytes,
                                                          pkTypes.get(i),
                                                          allowImplicitlyFrozenTuples,
                                                          isForOfflineTool));
            }
            return updated;
        }

        public SerializationHeader toHeader(Descriptor descriptor, TableMetadata metadata) throws UnknownColumnException
        {
            return toHeader(descriptor.toString(), metadata, descriptor.version, false);
        }

        public SerializationHeader toHeader(String descriptor, TableMetadata metadata, Version sstableVersion, boolean isForOfflineTool) throws UnknownColumnException
        {
            Map<ByteBuffer, AbstractType<?>> typeMap = new HashMap<>(staticColumns.size() + regularColumns.size());
            Map<ByteBuffer, ColumnMetadata> udtColumnsAsWritten = null;

            RegularAndStaticColumns.Builder builder = RegularAndStaticColumns.builder();
            for (Map<ByteBuffer, AbstractType<?>> map : ImmutableList.of(staticColumns, regularColumns))
            {
                boolean isStatic = map == staticColumns;
                for (Map.Entry<ByteBuffer, AbstractType<?>> e : map.entrySet())
                {
                    ByteBuffer name = e.getKey();
                    AbstractType<?> type = validateAndMaybeFixColumnType(descriptor, metadata, name, e.getValue(), sstableVersion.hasImplicitlyFrozenTuples(), isForOfflineTool);
                    AbstractType<?> other = typeMap.put(name, type);
                    if (other != null && !other.equals(type))
                        throw new IllegalStateException("Column " + name + " occurs as both regular and static with types " + other + "and " + e.getValue());

                    ColumnMetadata column = metadata.getColumn(name);
                    if (column == null || column.isStatic() != isStatic)
                    {
                        // TODO: this imply we don't read data for a column we don't yet know about, which imply this is theoretically
                        // racy with column addition. Currently, it is up to the user to not write data before the schema has propagated
                        // and this is far from being the only place that has such problem in practice. This doesn't mean we shouldn't
                        // improve this.

                        // If we don't find the definition, it could be we have data for a dropped column, and we shouldn't
                        // fail deserialization because of that. So we grab a "fake" ColumnDefinition that ensure proper
                        // deserialization. The column will be ignored later on anyway.
                        ColumnMetadata droppedColumn = metadata.getDroppedColumn(name, isStatic);
                        // the columns DSE 5.1 adds to system.local and system.peers, in every mode
                        if (droppedColumn == null && !isStatic)
                            droppedColumn = Dse51SystemTables.droppedColumn(metadata, name, type);
                        if (droppedColumn == null)
                            throw new UnknownColumnException("Unknown column " + UTF8Type.instance.getString(name) + " during deserialization");

                        // Use the SSTable's validated type for the dropped column metadata instead of the
                        // schema's type. This is critical because column ordering depends on isComplex() which depends
                        // on the type's isMultiCell(). The SSTable's type has been validated and adjusted above
                        // (via tryFix + schema-based isMultiCell correction for tuples), so it reflects the correct
                        // frozen status for deserialization. Using the schema's type directly could have a different
                        // isMultiCell, causing column order mismatches and data corruption.
                        // We must also expand user types since droppedColumn() asserts that the type has no UDT refs.
                        // expandUserTypes() preserves the isMultiCell() property which is what we need.
                        AbstractType<?> expandedType = type.expandUserTypes();
                        column = ColumnMetadata.droppedColumn(droppedColumn.ksName,
                                                              droppedColumn.cfName,
                                                              droppedColumn.name,
                                                              expandedType,
                                                              droppedColumn.kind,
                                                              droppedColumn.getMask());
                    }
                    else if (StorageCompatibilityMode.current().isDse6()
                             && isFrozenUdtWithFewerFields(type, column.type))
                    {
                        if (udtColumnsAsWritten == null)
                            udtColumnsAsWritten = new HashMap<>();
                        udtColumnsAsWritten.put(name, column.withNewType(type));
                    }
                    builder.add(column);
                }
            }

            AbstractType<?> keyType = validateAndMaybeFixPartitionKeyType(descriptor, metadata, this.keyType, sstableVersion.hasImplicitlyFrozenTuples(), isForOfflineTool);
            List<AbstractType<?>> clusteringTypes = validateAndMaybeFixPKTypes(descriptor,
                                                                               metadata,
                                                                               metadata.clusteringColumns(),
                                                                               this.clusteringTypes,
                                                                               sstableVersion.hasImplicitlyFrozenTuples(),
                                                                               isForOfflineTool);

            return new SerializationHeader(true, keyType, clusteringTypes, builder.build(), stats, typeMap,
                                           udtColumnsAsWritten, false, false);
        }

        private static boolean isFrozenUdtWithFewerFields(AbstractType<?> written, AbstractType<?> type)
        {
            return written.isUDT() && !written.isMultiCell() && type.isUDT() && !type.isMultiCell()
                   && ((UserType) written).size() < ((UserType) type).size();
        }

        @Override
        public boolean equals(Object o)
        {
            if(!(o instanceof Component))
                return false;

            Component that = (Component)o;
            return Objects.equals(this.keyType, that.keyType)
                && Objects.equals(this.clusteringTypes, that.clusteringTypes)
                && Objects.equals(this.staticColumns, that.staticColumns)
                && Objects.equals(this.regularColumns, that.regularColumns)
                && Objects.equals(this.stats, that.stats);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(keyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

        @Override
        public String toString()
        {
            return String.format("SerializationHeader.Component[key=%s, cks=%s, statics=%s, regulars=%s, stats=%s]",
                                 keyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

        public AbstractType<?> getKeyType()
        {
            return keyType;
        }

        public List<AbstractType<?>> getClusteringTypes()
        {
            return clusteringTypes;
        }

        public Map<ByteBuffer, AbstractType<?>> getStaticColumns()
        {
            return staticColumns;
        }

        public Map<ByteBuffer, AbstractType<?>> getRegularColumns()
        {
            return regularColumns;
        }

        public EncodingStats getEncodingStats()
        {
            return stats;
        }

        @SuppressWarnings("unused")
        public Component withMigratedKeyspaces(Map<String, String> keyspaceMapping)
        {
            if (keyspaceMapping.isEmpty())
                return this;

            AbstractType<?> newKeyType = keyType.overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks));
            List<AbstractType<?>> clusteringTypes = this.clusteringTypes.stream().map(t -> t.overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks))).collect(Collectors.toList());
            LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns = this.staticColumns.entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> e.getValue().overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks)),
                    (a, b) -> { throw new IllegalArgumentException("Duplicate key"); },
                    LinkedHashMap::new));
            LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns = this.regularColumns.entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> e.getValue().overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks)),
                    (a, b) -> { throw new IllegalArgumentException("Duplicate key"); },
                    LinkedHashMap::new));
            return new Component(newKeyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

    }

    public static class Serializer implements IMetadataComponentSerializer<Component>
    {
        private final AbstractTypeSerializer typeSerializer = new AbstractTypeSerializer();

        public void serializeForMessaging(SerializationHeader header, ColumnFilter selection, DataOutputPlus out, boolean hasStatic) throws IOException
        {
            EncodingStats.serializer.serialize(header.stats, out);

            if (selection == null)
            {
                if (hasStatic)
                    Columns.serializer.serialize(header.columns.statics, out);
                Columns.serializer.serialize(header.columns.regulars, out);
            }
            else
            {
                if (hasStatic)
                    Columns.serializer.serializeSubset(header.columns.statics, selection.fetchedColumns().statics, out);
                Columns.serializer.serializeSubset(header.columns.regulars, selection.fetchedColumns().regulars, out);
            }
        }

        public SerializationHeader deserializeForMessaging(DataInputPlus in, TableMetadata metadata, ColumnFilter selection, boolean hasStatic) throws IOException
        {
            return deserializeForMessaging(in, metadata, selection, hasStatic, MessagingService.current_version);
        }

        /**
         * As {@link #deserializeForMessaging(DataInputPlus, TableMetadata, ColumnFilter, boolean)}, for data
         * serialized at messaging {@code version}.
         */
        public SerializationHeader deserializeForMessaging(DataInputPlus in, TableMetadata metadata,
                                                           ColumnFilter selection, boolean hasStatic, int version)
        throws IOException
        {
            EncodingStats stats = EncodingStats.serializer.deserialize(in);

            AbstractType<?> keyType = metadata.partitionKeyType;
            List<AbstractType<?>> clusteringTypes = metadata.comparator.subtypes();

            Columns statics, regulars;
            if (selection == null)
            {
                boolean pre40 = version < MessagingService.VERSION_40;
                statics = hasStatic ? Columns.serializer.deserialize(in, metadata, pre40) : Columns.NONE;
                regulars = Columns.serializer.deserialize(in, metadata, pre40);
            }
            else
            {
                statics = hasStatic ? Columns.serializer.deserializeSubset(selection.fetchedColumns().statics, in) : Columns.NONE;
                regulars = Columns.serializer.deserializeSubset(selection.fetchedColumns().regulars, in);
            }

            return new SerializationHeader(false, keyType, clusteringTypes, new RegularAndStaticColumns(statics, regulars), stats, null);
        }

        public long serializedSizeForMessaging(SerializationHeader header, ColumnFilter selection, boolean hasStatic)
        {
            long size = EncodingStats.serializer.serializedSize(header.stats);

            if (selection == null)
            {
                if (hasStatic)
                    size += Columns.serializer.serializedSize(header.columns.statics);
                size += Columns.serializer.serializedSize(header.columns.regulars);
            }
            else
            {
                if (hasStatic)
                    size += Columns.serializer.serializedSubsetSize(header.columns.statics, selection.fetchedColumns().statics);
                size += Columns.serializer.serializedSubsetSize(header.columns.regulars, selection.fetchedColumns().regulars);
            }
            return size;
        }

        // For SSTables
        public void serialize(Version version, Component header, DataOutputPlus out) throws IOException
        {
            EncodingStats.serializer.serialize(header.stats, out);

            if (hasPre40TypeNames(version))
            {
                writePre40Type(header.keyType, out);
                out.writeUnsignedVInt32(header.clusteringTypes.size());
                for (AbstractType<?> type : header.clusteringTypes)
                    writePre40Type(type, out);
                writePre40ColumnsWithTypes(header.staticColumns, out);
                writePre40ColumnsWithTypes(header.regularColumns, out);
                return;
            }

            typeSerializer.serialize(header.keyType, out);
            typeSerializer.serializeList(header.clusteringTypes, out);

            writeColumnsWithTypes(header.staticColumns, out);
            writeColumnsWithTypes(header.regularColumns, out);
        }

        /** Big {@code me} written in the DSE 5.1 mode names the types as DSE 5.1 parses them. */
        private static boolean hasPre40TypeNames(Version version)
        {
            return version.hasPre40Encoding() && DseCompat.writesForDse51();
        }

        private static ByteBuffer pre40TypeName(AbstractType<?> type)
        {
            return UTF8Type.instance.decompose(Dse51ColumnTypes.sstableTypeName(type));
        }

        private static void writePre40Type(AbstractType<?> type, DataOutputPlus out) throws IOException
        {
            ByteBufferUtil.writeWithVIntLength(pre40TypeName(type), out);
        }

        private static void writePre40ColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns, DataOutputPlus out)
        throws IOException
        {
            out.writeUnsignedVInt32(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
            {
                ByteBufferUtil.writeWithVIntLength(entry.getKey(), out);
                writePre40Type(entry.getValue(), out);
            }
        }

        private static long sizeofPre40ColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns)
        {
            long size = TypeSizes.sizeofUnsignedVInt(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
                size += ByteBufferUtil.serializedSizeWithVIntLength(entry.getKey()) +
                        ByteBufferUtil.serializedSizeWithVIntLength(pre40TypeName(entry.getValue()));
            return size;
        }

        // For SSTables
        public Component deserialize(Version version, DataInputPlus in) throws IOException
        {
            EncodingStats stats = EncodingStats.serializer.deserialize(in);

            AbstractType<?> keyType = typeSerializer.deserialize(in);
            List<AbstractType<?>> clusteringTypes = typeSerializer.deserializeList(in);

            LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns = readColumnsWithType(in);
            LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns = readColumnsWithType(in);

            if (hasPre40TypeNames(version))
            {
                // the types as DSE 5.1 parses them, so that a header read is written back as it was (statistics rewrites)
                keyType = Dse51ColumnTypes.withFrozenTuples(keyType);
                clusteringTypes.replaceAll(Dse51ColumnTypes::withFrozenTuples);
                staticColumns.replaceAll((name, type) -> Dse51ColumnTypes.withFrozenTuples(type));
                regularColumns.replaceAll((name, type) -> Dse51ColumnTypes.withFrozenTuples(type));
            }

            return new Component(keyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

        // For SSTables
        public int serializedSize(Version version, Component header)
        {
            int size = EncodingStats.serializer.serializedSize(header.stats);

            if (hasPre40TypeNames(version))
            {
                long pre40 = ByteBufferUtil.serializedSizeWithVIntLength(pre40TypeName(header.keyType));
                pre40 += TypeSizes.sizeofUnsignedVInt(header.clusteringTypes.size());
                for (AbstractType<?> type : header.clusteringTypes)
                    pre40 += ByteBufferUtil.serializedSizeWithVIntLength(pre40TypeName(type));
                pre40 += sizeofPre40ColumnsWithTypes(header.staticColumns);
                pre40 += sizeofPre40ColumnsWithTypes(header.regularColumns);
                return Math.toIntExact(size + pre40);
            }

            size += typeSerializer.serializedSize(header.keyType);
            size += typeSerializer.serializedListSize(header.clusteringTypes);

            size += sizeofColumnsWithTypes(header.staticColumns);
            size += sizeofColumnsWithTypes(header.regularColumns);
            return size;
        }

        private void writeColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
            {
                ByteBufferUtil.writeWithVIntLength(entry.getKey(), out);
                typeSerializer.serialize(entry.getValue(), out);
            }
        }

        private long sizeofColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns)
        {
            long size = TypeSizes.sizeofUnsignedVInt(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
            {
                size += ByteBufferUtil.serializedSizeWithVIntLength(entry.getKey());
                size += typeSerializer.serializedSize(entry.getValue());
            }
            return size;
        }

        private LinkedHashMap<ByteBuffer, AbstractType<?>> readColumnsWithType(DataInputPlus in) throws IOException
        {
            int length =  in.readUnsignedVInt32();
            LinkedHashMap<ByteBuffer, AbstractType<?>> typeMap = new LinkedHashMap<>(length);
            for (int i = 0; i < length; i++)
            {
                ByteBuffer name = ByteBufferUtil.readWithVIntLength(in);
                typeMap.put(name, typeSerializer.deserialize(in));
            }
            return typeMap;
        }
    }
}
