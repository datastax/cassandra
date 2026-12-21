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

package org.apache.cassandra.index.sai.utils;

import java.util.Collections;
import java.util.List;

public class PrimaryKeyListUtil
{

    /** Create a sublist of the keys within the provided bounds (inclusive) */
    public static List<PrimaryKey> getKeysInRange(List<PrimaryKey> keys, PrimaryKey minKey, PrimaryKey maxKey)
    {
        int minIndex = PrimaryKeyListUtil.findBoundaryIndex(keys, minKey, false);
        int maxIndex = PrimaryKeyListUtil.findBoundaryIndex(keys, maxKey, true);
        return keys.subList(minIndex, maxIndex);
    }

    private static int findBoundaryIndex(List<PrimaryKey> keys, PrimaryKey key, boolean findMax)
    {
        int index = Collections.binarySearch(keys, key);

        if (index < 0)
            return ~index;

        // Several keys can compare equal to the bound: a key without clustering (a static row or a whole partition)
        // compares equal to all the keys of its partition. The binary search finds any of them, so we move to the
        // first one for the lower bound, and to the last one for the upper bound, to keep all of them in range.
        if (findMax)
        {
            while (index + 1 < keys.size() && keys.get(index + 1).compareTo(key) == 0)
                index++;
            // We are finding an exclusive upper bound, but binary search is inclusive, so we increment by 1.
            return index + 1;
        }

        while (index > 0 && keys.get(index - 1).compareTo(key) == 0)
            index--;
        return index;
    }
}
