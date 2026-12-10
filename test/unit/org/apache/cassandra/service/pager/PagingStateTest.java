/*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied.  See the License for the
* specific language governing permissions and limitations
* under the License.
*/
package org.apache.cassandra.service.pager;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.redaction.Redaction;
import org.assertj.core.api.Assertions;

import static org.junit.Assert.assertEquals;

public class PagingStateTest
{
    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testToStringRedaction()
    {
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V3, ProtocolVersion.V4, ProtocolVersion.V5 })
        {
            PagingState state = Util.makeSomePagingState(version);
            String keyHex = ByteBufferUtil.bytesToHex(state.partitionKey);
            String markHex = state.rowMark.toString(Redaction.NONE);
            Assertions.assertThat(markHex).isNotEmpty().isNotEqualTo("?").isNotEqualTo("null").matches("[0-9a-f]+");

            // redacted by default
            Assertions.assertThat(state.toString()).isEqualTo(state.toString(Redaction.REDACT))
                                                   .contains("key=?", "cellname=?", "remaining=10")
                                                   .doesNotContain(keyHex, markHex);
            Assertions.assertThat(state.rowMark.toString()).isEqualTo("?");

            // clear only on demand
            Assertions.assertThat(state.toString(Redaction.NONE)).contains("key=" + keyHex, "cellname=" + markHex, "remaining=10");
        }

        // no key and no row mark
        PagingState empty = new PagingState(null, null, 1, 2);
        for (Redaction redaction : Redaction.values())
            Assertions.assertThat(empty.toString(redaction)).contains("key=null", "cellname=null");
    }

    @Test
    public void testSerializeV3DeserializeV3()
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V3);
        ByteBuffer serialized = state.serialize(ProtocolVersion.V3);
        assertEquals(serialized.remaining(), state.serializedSize(ProtocolVersion.V3));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V3));
    }

    @Test
    public void testSerializeV4DeserializeV4()
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V4);
        ByteBuffer serialized = state.serialize(ProtocolVersion.V4);
        assertEquals(serialized.remaining(), state.serializedSize(ProtocolVersion.V4));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V4));
    }

    @Test
    public void testSerializeV5DeserializeV5()
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V5);
        ByteBuffer serialized = state.serialize(ProtocolVersion.V5);
        assertEquals(serialized.remaining(), state.serializedSize(ProtocolVersion.V5));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V5));
    }

    @Test
    public void testSerializeV3DeserializeV4()
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V3);
        ByteBuffer serialized = state.serialize(ProtocolVersion.V3);
        assertEquals(serialized.remaining(), state.serializedSize(ProtocolVersion.V3));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V4));
    }

    @Test
    public void testSerializeV4DeserializeV3()
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V4);
        ByteBuffer serialized = state.serialize(ProtocolVersion.V4);
        assertEquals(serialized.remaining(), state.serializedSize(ProtocolVersion.V4));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V3));
    }

    @Test
    public void testSerializeV3WithoutRemainingInPartitionDeserializeV3() throws IOException
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V3, Integer.MAX_VALUE);
        ByteBuffer serialized = state.legacySerialize(false);
        assertEquals(serialized.remaining(), state.legacySerializedSize(false));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V3));
    }

    @Test
    public void testSerializeV3WithoutRemainingInPartitionDeserializeV4() throws IOException
    {
        PagingState state = Util.makeSomePagingState(ProtocolVersion.V3, Integer.MAX_VALUE);
        ByteBuffer serialized = state.legacySerialize(false);
        assertEquals(serialized.remaining(), state.legacySerializedSize(false));
        assertEquals(state, PagingState.deserialize(serialized, ProtocolVersion.V4));
    }
}
