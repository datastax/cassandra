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

package org.apache.cassandra.index.sai.plan;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class QueryControllerTest
{
    private static final long GIB = 1L << 30;

    @Test
    public void testMaxFilterThenSortKeysFromHeap()
    {
        // an eighth of the heap at 1 KiB per key, shared by concurrent_reads
        assertEquals(32768, QueryController.maxFilterThenSortKeys(8 * GIB, 32));
        assertEquals(98304, QueryController.maxFilterThenSortKeys(24 * GIB, 32));
    }
}
