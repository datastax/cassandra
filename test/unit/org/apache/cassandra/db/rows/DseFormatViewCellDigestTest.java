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

package org.apache.cassandra.db.rows;

import java.util.Arrays;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Digest;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Row digests of the cells of hidden columns of views in DSE's format, against the digests DSE 6.8.66 and 6.9.26
 * compute for the same rows: DSE digests whether such a cell has a local deletion time, which its empty value doesn't
 * tell, and pads the value of a frozen UDT as for any column.
 */
public class DseFormatViewCellDigestTest
{
    private static final long NOW = 1700000000;

    private static ColumnMetadata hidden;
    private static ColumnMetadata hiddenUdt;

    private final StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        UserType udt = new UserType("ks",
                                    ByteBufferUtil.bytes("udt"),
                                    Arrays.asList(FieldIdentifier.forUnquoted("a"), FieldIdentifier.forUnquoted("b"),
                                                  FieldIdentifier.forUnquoted("c")),
                                    Arrays.<AbstractType<?>>asList(Int32Type.instance, UTF8Type.instance,
                                                                   Int32Type.instance),
                                    false);
        hidden = ColumnMetadata.regularColumn("ks", "mv", ".v", Int32Type.instance).withViewFlags(true, true);
        hiddenUdt = ColumnMetadata.regularColumn("ks", "mv", ".u", udt).withViewFlags(true, false);
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    @Test
    public void testDigests()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertDigest("c79c26bf7c50c77b8ed1ce2e84adeb84",
                     BufferCell.live(hidden, 1000, ByteBufferUtil.EMPTY_BYTE_BUFFER));
        assertDigest("361aed1c2171f4d6b909ea33a0f6fdc9",
                     BufferCell.expiring(hidden, 1000, 3600, NOW, ByteBufferUtil.EMPTY_BYTE_BUFFER));
        assertDigest("17bfd52a0dd561dec159fa75018188f7", BufferCell.tombstone(hidden, 1000, NOW));
        assertDigest("f78081946252cb1cffb402c7d9c7de37",
                     BufferCell.live(hiddenUdt, 1000, ByteBufferUtil.EMPTY_BYTE_BUFFER));
        assertDigest("16c087b5816e6c9a788f81afbc4b0611",
                     BufferCell.expiring(hiddenUdt, 1000, 3600, NOW, ByteBufferUtil.EMPTY_BYTE_BUFFER));
        assertDigest("17bfd52a0dd561dec159fa75018188f7", BufferCell.tombstone(hiddenUdt, 1000, NOW));
    }

    private static void assertDigest(String expected, Cell<?> cell)
    {
        Digest digest = Digest.forReadResponse();
        BTreeRow.singleCellRow(Clustering.EMPTY, cell).digest(digest);
        assertThat(Hex.bytesToHex(digest.digest())).isEqualTo(expected);
    }
}
