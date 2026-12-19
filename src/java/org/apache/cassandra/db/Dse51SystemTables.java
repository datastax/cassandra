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

package org.apache.cassandra.db;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.EmptyType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The five columns DataStax Enterprise 5.1 adds to {@code system.local} and {@code system.peers}, which its sstables
 * and commit log segments of those tables name. The definitions of the two tables do not name them: where an sstable
 * header, or the columns of an update of either table read below messaging version 4.0, are read, the five are taken
 * as dropped columns ({@link #droppedColumn}) and their cells are skipped ({@code DeserializationHelper#isDropped}), in
 * every mode, so that what DSE 5.1 wrote is read. DSE 6 defines the two tables with the five and the columns of
 * {@link #DSE6_COLUMNS}: its compactions, after a rollback, rewrite the sstables this node wrote with all of them in
 * the header, and those are read the same way.
 * <p>
 * DSE 5.1 also defines {@code system."IndexInfo"} as a compact table, whose {@code value} is of type {@code empty}: the
 * sstables written for it record that type ({@link #columnInDse51SSTable}).
 */
public final class Dse51SystemTables
{
    /** The names and types of the five columns; a column the table defines is never taken for one of the five. */
    public static final Map<String, AbstractType<?>> COLUMNS = columns();
    /** The other columns DSE 6 defines in the two tables, which the definitions of this node do not have either. */
    public static final Map<String, AbstractType<?>> DSE6_COLUMNS = dse6Columns();
    private static final Map<String, AbstractType<?>> ALL_COLUMNS = allColumns();
    private static final Map<ByteBuffer, ColumnIdentifier> NAMES = names();
    private static final TableId LOCAL_ID = TableId.forSystemTable(SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                                   SystemKeyspace.LOCAL);
    private static final String INDEX_INFO_VALUE = "value";
    private static final TableId LEGACY_PEERS_ID = TableId.forSystemTable(SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                                          SystemKeyspace.LEGACY_PEERS);

    private Dse51SystemTables()
    {
    }

    private static Map<String, AbstractType<?>> columns()
    {
        Map<String, AbstractType<?>> columns = new LinkedHashMap<>();
        columns.put("workload", UTF8Type.instance);
        columns.put("workloads", SetType.getInstance(UTF8Type.instance, false));
        columns.put("graph", BooleanType.instance);
        columns.put("dse_version", UTF8Type.instance);
        columns.put("server_id", UTF8Type.instance);
        return Collections.unmodifiableMap(columns);
    }

    private static Map<String, AbstractType<?>> dse6Columns()
    {
        Map<String, AbstractType<?>> columns = new LinkedHashMap<>();
        columns.put("jmx_port", Int32Type.instance);
        columns.put("native_transport_address", InetAddressType.instance);
        columns.put("native_transport_port", Int32Type.instance);
        columns.put("native_transport_port_ssl", Int32Type.instance);
        columns.put("storage_port", Int32Type.instance);
        columns.put("storage_port_ssl", Int32Type.instance);
        // system.local only
        columns.put("last_nodesync_checkpoint_time", LongType.instance);
        return Collections.unmodifiableMap(columns);
    }

    private static Map<String, AbstractType<?>> allColumns()
    {
        Map<String, AbstractType<?>> columns = new LinkedHashMap<>(COLUMNS);
        columns.putAll(DSE6_COLUMNS);
        return Collections.unmodifiableMap(columns);
    }

    private static Map<ByteBuffer, ColumnIdentifier> names()
    {
        Map<ByteBuffer, ColumnIdentifier> names = new HashMap<>();
        for (String name : ALL_COLUMNS.keySet())
            names.put(ByteBufferUtil.bytes(name), ColumnIdentifier.getInterned(name, true));
        return Collections.unmodifiableMap(names);
    }

    /** Whether {@code metadata} is {@code system.local} or {@code system.peers}, the tables with DSE's own columns. */
    public static boolean hasDse51Columns(TableMetadata metadata)
    {
        return metadata.id.equals(LOCAL_ID) || metadata.id.equals(LEGACY_PEERS_ID);
    }

    /**
     * {@code name}, one of the five or of {@link #DSE6_COLUMNS}, as a dropped regular column of {@code system.local} or
     * {@code system.peers}; null for another name or table, or a name the table defines. A reader skips its cells
     * whatever their timestamp.
     */
    @Nullable
    public static ColumnMetadata droppedColumn(TableMetadata metadata, ByteBuffer name)
    {
        ColumnIdentifier identifier = NAMES.get(name);
        if (identifier == null || !hasDse51Columns(metadata) || metadata.getColumn(name) != null)
            return null;
        return ColumnMetadata.droppedColumn(metadata.keyspace, metadata.name, identifier,
                                            ALL_COLUMNS.get(identifier.toString()), ColumnMetadata.Kind.REGULAR, null);
    }

    /**
     * {@code column} as an sstable written for DSE 5.1 records it: the {@code value} of {@code system."IndexInfo"}, a
     * blob here, of type {@code empty}, as DSE 5.1 reads its cells; any other column as it is. Only an empty value is
     * written with that type, as DSE 5.1 writes them.
     */
    public static ColumnMetadata columnInDse51SSTable(ColumnMetadata column)
    {
        if (column.ksName.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME) &&
            column.cfName.equals(SystemKeyspace.BUILT_INDEXES) && column.name.toString().equals(INDEX_INFO_VALUE))
            return column.withNewType(EmptyType.instance);
        return column;
    }

    /**
     * As {@link #droppedColumn(TableMetadata, ByteBuffer)} for a column of an sstable header of type {@code type}; null
     * unless {@code type} is the type DSE writes, so that another type is refused as an unknown column.
     */
    @Nullable
    public static ColumnMetadata droppedColumn(TableMetadata metadata, ByteBuffer name, AbstractType<?> type)
    {
        ColumnMetadata column = droppedColumn(metadata, name);
        return column != null && column.type.equals(type) ? column : null;
    }
}
