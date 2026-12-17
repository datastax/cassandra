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

package org.apache.cassandra.db.tries;

import org.junit.AfterClass;
import org.junit.BeforeClass;

/// [DeletionAwareRandomizedTest] with content stored in trie cells, which chain nodes leading to it share.
public class DeletionAwareRandomizedSharedCellsTest extends DeletionAwareRandomizedTest
{
    @BeforeClass
    public static void useSharedCells()
    {
        DataPoint.sharedCells.set(true);
    }

    @AfterClass
    public static void stopSharedCells()
    {
        DataPoint.sharedCells.set(false);
    }
}
