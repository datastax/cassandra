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

package org.apache.cassandra.index.sai.disk.v3;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * The legacy cassandra.sai.jvector_version override is capped at the highest JVector file format that JVector 4.0 reads,
 * so SAI versions ca to eb stay readable after a rollback.
 */
public class V3OnDiskFormatTest
{
    @Test
    public void testLegacyJVectorVersionIsCapped()
    {
        assertEquals(2, V3OnDiskFormat.legacyJVectorVersion(2));
        assertEquals(V3OnDiskFormat.MAX_LEGACY_JVECTOR_VERSION, V3OnDiskFormat.legacyJVectorVersion(V3OnDiskFormat.MAX_LEGACY_JVECTOR_VERSION));
        assertEquals(V3OnDiskFormat.MAX_LEGACY_JVECTOR_VERSION, V3OnDiskFormat.legacyJVectorVersion(7));
    }
}
