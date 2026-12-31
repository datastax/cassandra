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

package org.apache.cassandra.db.view;

import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;

/**
 * Turns a view created with CQL into a view of DSE's format (see {@link ViewMetadata.Version#V1}), with the hidden and
 * required columns DSE 6.7 and later give a view of that definition.
 */
public final class DseFormatViews
{
    private DseFormatViews()
    {
    }

    public static void toDseFormat(String keyspace, String view)
    {
        Schema.instance.transform(schema -> {
            KeyspaceMetadata metadata = schema.getNullable(keyspace);
            ViewMetadata current = metadata.views.getNullable(view);
            ViewMetadata dse = dseFormat(metadata.tables.getNullable(current.baseTableName), current);
            return schema.withAddedOrUpdated(metadata.withSwapped(metadata.views.withSwapped(dse)));
        });
    }

    public static ViewMetadata dseFormat(TableMetadata base, ViewMetadata view)
    {
        TableMetadata metadata = TableMetadata.builder(view.keyspace(), view.name(), view.metadata.id)
                                              .kind(TableMetadata.Kind.VIEW)
                                              .partitioner(view.metadata.partitioner)
                                              .params(view.metadata.params)
                                              .addColumns(ViewColumns.create(base, view).expectedColumns())
                                              .droppedColumns(view.metadata.droppedColumns)
                                              .build();
        return new ViewMetadata(view.baseTableId, view.baseTableName, view.includeAllColumns, view.whereClause,
                                metadata, ViewMetadata.Version.V1);
    }
}
