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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;

/**
 * The five columns DataStax Enterprise 5.1 adds to {@code system.local} and {@code system.peers}, which its sstables
 * and commit log segments of those tables name. Both tables record them as dropped system columns, in every mode, so
 * that what DSE 5.1 wrote is read with their cells skipped.
 */
public final class Dse51SystemTables
{
    /** The names and types of the five columns; none may ever become a live column of these tables. */
    public static final Map<String, AbstractType<?>> COLUMNS = columns();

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
}
