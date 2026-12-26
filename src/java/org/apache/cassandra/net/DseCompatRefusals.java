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

package org.apache.cassandra.net;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;

import org.apache.cassandra.config.DatabaseDescriptor;

/**
 * Counts what this node refused because of the DSE compatibility modes, by what was refused: the message
 * features that cannot be sent to a DSE peer, the statements DSE cannot follow and a refused start. The
 * counters are shown by {@code nodetool compatstatus}, so that an operator sees what the upgrade window is holding
 * back.
 * <p>
 * The counters are keyed by free-form names chosen by the callers; a counter is created on first use. New refusals
 * take their text from {@link #refuse}.
 */
public final class DseCompatRefusals
{
    private static final ConcurrentMap<String, LongAdder> COUNTERS = new ConcurrentHashMap<>();

    /** Why the storage compatibility mode refuses a request, as the refusal text says it. */
    public enum Reason
    {
        DSE_PEERS_CANNOT_PARSE("DSE peers cannot parse it"),
        UPGRADE_IN_PROGRESS("it is not available while the upgrade from DSE is in progress"),
        ROLLBACK_UNREADABLE("DSE could not read what it writes after a rollback"),
        NOT_ENFORCED("this software does not enforce them"),
        NOT_SUPPORTED("this software does not support them; remove them on DSE as the preflight report says"),
        VIEWS_NOT_MAINTAINED("this node can't maintain them; drop them on DSE, or let an unfinished build end there, " +
                             "as the preflight report says"),
        THRIFT("this software does not serve Thrift clients; set start_rpc: false on the DSE 5.1 nodes");

        public final String text;

        Reason(String text)
        {
            this.text = text;
        }
    }

    private DseCompatRefusals()
    {
    }

    /**
     * Counts one refusal of {@code what} and returns its text:
     * {@code storage_compatibility_mode <mode> refuses <what>: <reason>}.
     */
    public static String refuse(String what, Reason reason)
    {
        refused(what);
        return "storage_compatibility_mode " + DatabaseDescriptor.getStorageCompatibilityMode() + " refuses " + what +
               ": " + reason.text;
    }

    /** {@link #refuse(String, Reason)} followed by {@code ; found: <found>}. */
    public static String refuse(String what, Reason reason, Object found)
    {
        return refuse(what, reason) + "; found: " + found;
    }

    /** Counts one refusal of {@code what}. */
    public static void refused(String what)
    {
        COUNTERS.computeIfAbsent(what, r -> new LongAdder()).increment();
    }

    /** The number of refusals of {@code what} so far, zero if it never happened. */
    public static long count(String what)
    {
        LongAdder adder = COUNTERS.get(what);
        return adder == null ? 0 : adder.sum();
    }

    /** The total of all refused requests. */
    public static long total()
    {
        long total = 0;
        for (LongAdder adder : COUNTERS.values())
            total += adder.sum();
        return total;
    }

    /** A sorted, detached copy of the counters: what was refused to count. */
    public static Map<String, Long> snapshot()
    {
        Map<String, Long> result = new TreeMap<>();
        for (Map.Entry<String, LongAdder> e : COUNTERS.entrySet())
            result.put(e.getKey(), e.getValue().sum());
        return result;
    }
}
