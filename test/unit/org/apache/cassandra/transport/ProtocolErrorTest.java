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
package org.apache.cassandra.transport;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.transport.messages.ErrorMessage;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.apache.cassandra.transport.Message.Direction.*;

public class ProtocolErrorTest {

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testInvalidProtocolVersion() throws Exception
    {
        // test using a protocol 2 version higher than the current version (1 version higher is current beta)
        testInvalidProtocolVersion(ProtocolVersion.CURRENT.asInt() + 2); //
        // test using a protocol version lower than the lowest version
        for (ProtocolVersion version : ProtocolVersion.UNSUPPORTED)
            testInvalidProtocolVersion(version.asInt());

    }

    public void testInvalidProtocolVersion(int version) throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder();

        List<Object> results = new ArrayList<>();
        byte[] bytes = new byte[] {
                (byte) REQUEST.addToVersion(version),  // direction & version
                0x00,  // flags
                0x00, 0x01,  // stream ID
                0x09,  // opcode
                0x00, 0x00, 0x00, 0x21,  // body length
                0x00, 0x00, 0x00, 0x1b, 0x00, 0x1b, 0x53, 0x45,
                0x4c, 0x45, 0x43, 0x54, 0x20, 0x2a, 0x20, 0x46,
                0x52, 0x4f, 0x4d, 0x20, 0x73, 0x79, 0x73, 0x74,
                0x65, 0x6d, 0x2e, 0x6c, 0x6f, 0x63, 0x61, 0x6c,
                0x3b
        };
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            dec.decode(null, buf, results);
            Assert.fail("Expected protocol error");
        } catch (ProtocolException e) {
            Assert.assertTrue(e.getMessage().contains("Invalid or unsupported protocol version"));
        }
    }

    @Test
    public void testInvalidDseProtocolVersionIsFatalAndSilent() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder();

        List<Object> results = new ArrayList<>();
        byte[] bytes = new byte[] {
                (byte) REQUEST.addToVersion(0x41),  // direction & DSE_V1 version
                0x00,  // flags
                0x00, 0x01,  // stream ID
                0x05,  // opcode
                0x00, 0x00, 0x00, 0x00,  // body length
        };
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            dec.decode(null, buf, results);
            Assert.fail("Expected protocol error");
        } catch (ProtocolException e) {
            Assert.assertTrue(e.isFatal());
            Assert.assertTrue(e.isSilent());
        }
    }

    @Test
    public void testUnknownOpcodeWithHighBitSetInV5Header()
    {
        byte[] bytes = new byte[] {
                (byte) REQUEST.addToVersion(ProtocolVersion.V5.asInt()),  // direction & version
                0x00,  // flags
                0x00, 0x01,  // stream ID
                (byte) 0xFF,  // opcode
                0x00, 0x00, 0x00, 0x00,  // body length
        };
        Envelope.Decoder.HeaderExtractionResult extracted = new Envelope.Decoder().extractHeader(ByteBuffer.wrap(bytes));
        Assert.assertFalse(extracted.isSuccess());
        Assert.assertTrue(extracted.error().getMessage().contains("Unknown opcode 255"));
    }

    @Test
    public void testInvalidProtocolVersionShortBody() throws Exception
    {
        // test for CASSANDRA-11464
        Envelope.Decoder dec = new Envelope.Decoder();

        List<Object> results = new ArrayList<>();
        byte[] bytes = new byte[] {
                (byte) REQUEST.addToVersion(1),  // direction & version
                0x00,  // flags
                0x01,  // stream ID
                0x09,  // opcode
                0x00, 0x00, 0x00, 0x21,  // body length
        };
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            dec.decode(null, buf, results);
            Assert.fail("Expected protocol error");
        } catch (ProtocolException e) {
            Assert.assertTrue(e.getMessage().contains("Invalid or unsupported protocol version"));
        }
    }

    @Test
    public void testInvalidDirection() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder();

        List<Object> results = new ArrayList<>();
        // should generate a protocol exception for using a response with
        // a prepare op, ensure that it comes back with stream ID 1
        byte[] bytes = new byte[] {
                (byte) RESPONSE.addToVersion(ProtocolVersion.CURRENT.asInt()),  // direction & version
                0x00,  // flags
                0x00, 0x01,  // stream ID
                0x09,  // opcode
                0x00, 0x00, 0x00, 0x21,  // body length
                0x00, 0x00, 0x00, 0x1b, 0x00, 0x1b, 0x53, 0x45,
                0x4c, 0x45, 0x43, 0x54, 0x20, 0x2a, 0x20, 0x46,
                0x52, 0x4f, 0x4d, 0x20, 0x73, 0x79, 0x73, 0x74,
                0x65, 0x6d, 0x2e, 0x6c, 0x6f, 0x63, 0x61, 0x6c,
                0x3b
        };
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        try {
            dec.decode(null, buf, results);
            Assert.fail("Expected protocol error");
        } catch (ErrorMessage.WrappedException e) {
            // make sure the exception has the correct stream ID
            Assert.assertEquals(1, e.getStreamId());
            Assert.assertTrue(e.getMessage().contains("Wrong protocol direction"));
        }
    }

    @Test
    public void testBodyLengthOverLimit() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder();

        List<Object> results = new ArrayList<>();
        byte[] bytes = new byte[] {
                (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt()),  // direction & version
                0x00,  // flags
                0x00, 0x01,  // stream ID
                0x09,  // opcode
                0x10, (byte) 0x00, (byte) 0x00, (byte) 0x00,  // body length
        };
        byte[] body = new byte[0x10000000];
        ByteBuf buf = Unpooled.wrappedBuffer(bytes, body);
        try {
            dec.decode(null, buf, results);
            Assert.fail("Expected protocol error");
        } catch (ErrorMessage.WrappedException e) {
            // make sure the exception has the correct stream ID
            Assert.assertEquals(1, e.getStreamId());
            Assert.assertTrue(e.getMessage().contains("Request is too big"));
        }
    }

    @Test
    public void testErrorMessageWithNullString()
    {
        // test for CASSANDRA-11167
        ErrorMessage msg = ErrorMessage.fromException(new ServerError((String) null));
        assert msg.toString().endsWith("null") : msg.toString();
        int size = ErrorMessage.codec.encodedSize(msg, ProtocolVersion.CURRENT);
        ByteBuf buf = Unpooled.buffer(size);
        ErrorMessage.codec.encode(msg, buf, ProtocolVersion.CURRENT);

        ByteBuf expected = Unpooled.wrappedBuffer(new byte[]{
                0x00, 0x00, 0x00, 0x00,  // int error code
                0x00, 0x00               // short message length
        });

        Assert.assertEquals(expected, buf);
    }

    @Test
    public void testUnsupportedMessage() throws Exception
    {
        byte[] bytes = new byte[] {
            (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt()),  // direction & version
            0x00,  // flags
            0x00, 0x01,  // stream ID
            0x04,  // opcode for obsoleted CREDENTIALS message
            0x00, (byte) 0x00, (byte) 0x00, (byte) 0x10,  // body length
        };
        byte[] body = new byte[0x10];
        ByteBuf buf = Unpooled.wrappedBuffer(bytes, body);
        Envelope decoded = new Envelope.Decoder().decode(buf);
        try {
            decoded.header.type.codec.decode(decoded.body, decoded.header.version);
            Assert.fail("Expected protocol error");
        } catch (ProtocolException e) {
            Assert.assertTrue(e.getMessage().contains("Unsupported message"));
        }
    }

    @Test
    public void testExtractHeaderRejectsIncompleteHeader() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder();

        ByteBuffer buf = ByteBuffer.allocate(Envelope.Header.LENGTH - 1);
        buf.put((byte) REQUEST.addToVersion(ProtocolVersion.V5.asInt()));
        buf.put((byte) 0x00);       // flags
        buf.putShort((short) 1);    // stream ID
        buf.put((byte) 0x05);       // opcode = OPTIONS
        buf.flip();

        Envelope.Decoder.HeaderExtractionResult result = dec.extractHeader(buf);

        Assert.assertFalse(result.isSuccess());
        Assert.assertEquals(0, result.streamId());
        Assert.assertTrue(result.bodyLength() < 0);
        Assert.assertTrue(result.error().getMessage().contains("Incomplete envelope header"));
    }

    @Test
    public void testCustomMaxTotalLength() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder(12);

        // 13-byte envelope: 9-byte header + 4-byte body, exceeding the 12-byte limit.
        byte[] bytes = new byte[] {
        (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt()),
        0x00,
        0x00, 0x01,
        0x05,
        0x00, 0x00, 0x00, 0x04,
        0x01, 0x02, 0x03, 0x04
        };

        ByteBuf buf = Unpooled.wrappedBuffer(bytes);

        try
        {
            dec.decode(buf);
            Assert.fail("Expected oversized request exception");
        }
        catch (ErrorMessage.WrappedException e)
        {
            Assert.assertEquals(1, e.getStreamId());
            Assert.assertTrue(e.getMessage().contains("Request is too big"));
            Assert.assertTrue(e.getMessage().contains("length 13"));
            Assert.assertTrue(e.getMessage().contains("maximum allowed length 12"));
            Assert.assertTrue("an oversized request other than STARTUP keeps the INVALID code",
                              e.getCause() instanceof InvalidRequestException);
        }
        finally
        {
            buf.release();
        }
    }

    @Test
    public void testStartupUsesCustomMaxTotalLength() throws Exception
    {
        // General limit: 1024 bytes. STARTUP limit: 128 bytes.
        Envelope.Decoder dec = new Envelope.Decoder(1024, 128);

        // 129-byte envelope: 9-byte header + 120-byte body.
        byte[] bytes = new byte[9 + 120];
        bytes[0] = (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt());
        bytes[1] = 0x00; // flags
        bytes[2] = 0x00;
        bytes[3] = 0x01; // stream ID
        bytes[4] = 0x01; // opcode = STARTUP
        bytes[5] = 0x00;
        bytes[6] = 0x00;
        bytes[7] = 0x00;
        bytes[8] = 0x78; // body length = 120

        ByteBuf buf = Unpooled.wrappedBuffer(bytes);

        try
        {
            dec.decode(buf);
            Assert.fail("Expected oversized STARTUP request exception");
        }
        catch (ErrorMessage.WrappedException e)
        {
            Assert.assertEquals(1, e.getStreamId());
            Assert.assertTrue(e.getMessage().contains("Request is too big"));
            Assert.assertTrue(e.getMessage().contains("length 129"));
            Assert.assertTrue(e.getMessage().contains("maximum allowed length 128"));
            Assert.assertTrue("an oversized STARTUP is a protocol error, as in extractHeader",
                              e.getCause() instanceof ProtocolException);
        }
        finally
        {
            buf.release();
        }
    }

    @Test
    public void testNonStartupUsesGeneralMaxTotalLength() throws Exception
    {
        // General limit: 1024 bytes. STARTUP limit: 128 bytes.
        Envelope.Decoder dec = new Envelope.Decoder(1024, 128);

        // 129-byte envelope: 9-byte header + 120-byte body.
        // This exceeds the STARTUP limit but remains below the general limit.
        byte[] bytes = new byte[9 + 120];
        bytes[0] = (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt());
        bytes[1] = 0x00; // flags
        bytes[2] = 0x00;
        bytes[3] = 0x01; // stream ID
        bytes[4] = 0x05; // opcode = OPTIONS
        bytes[5] = 0x00;
        bytes[6] = 0x00;
        bytes[7] = 0x00;
        bytes[8] = 0x78; // body length = 120

        ByteBuf buf = Unpooled.wrappedBuffer(bytes);

        try
        {
            Envelope decoded = dec.decode(buf);

            Assert.assertNotNull(decoded);
            Assert.assertEquals(120, decoded.header.bodySizeInBytes);
            decoded.body.release();
        }
        finally
        {
            buf.release();
        }
    }

    @Test
    public void extractHeaderRejectsOversizedStartup() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder(1024, 128);

        // 129-byte envelope: 9-byte header + 120-byte body.
        byte[] header = new byte[] {
        (byte) REQUEST.addToVersion(ProtocolVersion.V5.asInt()),
        0x00,                    // flags
        0x00, 0x01,              // stream ID
        0x01,                    // opcode = STARTUP
        0x00, 0x00, 0x00, 0x78   // body length = 120
        };

        ByteBuffer buf = ByteBuffer.wrap(header);

        Envelope.Decoder.HeaderExtractionResult result = dec.extractHeader(buf);

        Assert.assertFalse("Oversized STARTUP should fail header extraction", result.isSuccess());
        Assert.assertEquals(1, result.streamId());
        Assert.assertEquals(120, result.bodyLength());

        Assert.assertTrue(result.error().getMessage().contains("Request is too big"));
        Assert.assertTrue(result.error().getMessage().contains("length 129"));
        Assert.assertTrue(result.error().getMessage().contains("maximum allowed length 128"));
    }

    @Test
    public void extractHeaderDoesNotLimitNonStartup() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder(1024, 128);

        // In V5 and later, the size of a message other than STARTUP is limited by native_transport_max_message_size
        // in CQLMessageHandler, not by the maximum frame size, so a header of any body length is extracted.
        for (int bodyLength : new int[]{ 120, 1024, 64 * 1024 * 1024 })
        {
            ByteBuffer buf = ByteBuffer.allocate(Envelope.Header.LENGTH);
            buf.put((byte) REQUEST.addToVersion(ProtocolVersion.V5.asInt()));
            buf.put((byte) 0x00);       // flags
            buf.putShort((short) 1);    // stream ID
            buf.put((byte) 0x07);       // opcode = QUERY
            buf.putInt(bodyLength);
            buf.flip();

            Envelope.Decoder.HeaderExtractionResult result = dec.extractHeader(buf);

            Assert.assertTrue("QUERY of body length " + bodyLength + " should not be limited while its header is extracted",
                              result.isSuccess());
            Assert.assertEquals(Message.Type.QUERY, result.header().type);
            Assert.assertEquals(bodyLength, result.header().bodySizeInBytes);
        }
    }

    @Test
    public void testCustomMaxTotalLengthExactBoundary() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder(13);

        byte[] bytes = new byte[] {
        (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt()),
        0x00,
        0x00, 0x01,
        0x05,
        0x00, 0x00, 0x00, 0x04,
        0x01, 0x02, 0x03, 0x04
        };

        ByteBuf buf = Unpooled.wrappedBuffer(bytes);

        try
        {
            Envelope decoded = dec.decode(buf);
            Assert.assertNotNull(decoded);
            Assert.assertEquals(4, decoded.header.bodySizeInBytes);
            decoded.body.release();
        }
        finally
        {
            buf.release();
        }
    }

    @Test
    public void testCustomMaxTotalLengthDiscardsPartialFrame() throws Exception
    {
        Envelope.Decoder dec = new Envelope.Decoder(12);
        ByteBuf buf = Unpooled.buffer();
        try
        {
            byte[] headerAndPartialBody = new byte[] {
            (byte) REQUEST.addToVersion(ProtocolVersion.CURRENT.asInt()),
            0x00,
            0x00, 0x01,
            0x05,
            0x00, 0x00, 0x00, 0x04,
            0x01, 0x02
            };

            buf.writeBytes(headerAndPartialBody);
            Assert.assertNull(dec.decode(buf));
            buf.writeBytes(new byte[] { 0x03, 0x04 });

            try
            {
                dec.decode(buf);
                Assert.fail("Expected oversized request exception");
            }
            catch (ErrorMessage.WrappedException e)
            {
                Assert.assertEquals(1, e.getStreamId());
                Assert.assertTrue(e.getMessage().contains("maximum allowed length 12"));
            }
        }
        finally
        {
            buf.release();
        }
    }
}
