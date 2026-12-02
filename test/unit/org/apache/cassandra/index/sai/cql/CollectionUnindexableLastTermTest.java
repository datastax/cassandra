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

package org.apache.cassandra.index.sai.cql;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;

/**
 * The rows of a collection index written by the SSTable index writer (initial build, compaction) are counted when any
 * of their terms is indexed, not only the last one: a segment whose rows all end with a term that isn't indexed (here,
 * larger than the maximum term size) must not be dropped as empty.
 */
public class CollectionUnindexableLastTermTest extends SAITester
{
    // larger than the maximum term size, and sorted after the other elements of the set
    private static final String OVERSIZED = "z".repeat(16 * 1024);

    @Test
    public void testInitialBuild()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<text>)");
        disableCompaction(KEYSPACE);
        execute("INSERT INTO %s (k, s) VALUES (0, {'a', '" + OVERSIZED + "'})");
        execute("INSERT INTO %s (k, s) VALUES (1, {'b', '" + OVERSIZED + "'})");
        flush();

        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        assertRows(execute("SELECT k FROM %s WHERE s CONTAINS 'a'"), row(0));
        assertRows(execute("SELECT k FROM %s WHERE s CONTAINS 'b'"), row(1));
    }

    @Test
    public void testCompaction()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<text>)");
        disableCompaction(KEYSPACE);
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, s) VALUES (0, {'a', '" + OVERSIZED + "'})");
        flush();
        execute("INSERT INTO %s (k, s) VALUES (1, {'b', '" + OVERSIZED + "'})");
        flush();
        compact();

        assertRows(execute("SELECT k FROM %s WHERE s CONTAINS 'a'"), row(0));
        assertRows(execute("SELECT k FROM %s WHERE s CONTAINS 'b'"), row(1));
    }
}
