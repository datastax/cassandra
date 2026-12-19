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

package org.apache.cassandra.schema;

import java.nio.ByteBuffer;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ColumnMetadata#validateCell} on a dropped non-frozen UDT column, typed as a non-frozen tuple: each cell holds
 * the field its path names.
 */
public class ColumnMetadataValidateCellTest
{
    private static final ColumnMetadata DROPPED =
        ColumnMetadata.droppedColumn("ks", "t", ColumnIdentifier.getInterned("u", false),
                                     new TupleType(List.of(UTF8Type.instance, Int32Type.instance), true),
                                     ColumnMetadata.Kind.REGULAR, null);

    @Test
    public void aFieldCellIsValidatedAgainstTheTypeOfItsField()
    {
        assertThatCode(() -> DROPPED.validateCell(cell(0, ByteBufferUtil.bytes("street")))).doesNotThrowAnyException();
        assertThatCode(() -> DROPPED.validateCell(cell(1, ByteBufferUtil.bytes(42)))).doesNotThrowAnyException();

        assertThatThrownBy(() -> DROPPED.validateCell(cell(1, ByteBufferUtil.bytes("not an int"))))
        .isInstanceOf(MarshalException.class);
    }

    private static BufferCell cell(int position, ByteBuffer value)
    {
        return BufferCell.live(DROPPED, 1, value, CellPath.create(ByteBufferUtil.bytes((short) position)));
    }
}
