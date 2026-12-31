package org.qortal.test.network.message;

import com.google.common.primitives.Ints;
import org.junit.Before;
import org.junit.Test;
import org.qortal.network.Peer;
import org.qortal.network.message.HelloV2Message;
import org.qortal.network.message.Message;
import org.qortal.network.message.MessageException;
import org.qortal.network.message.MessageType;
import org.qortal.repository.DataException;
import org.qortal.test.common.Common;
import org.qortal.utils.Serialization;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;

public class HelloV2MessageTests extends Common {

	private static final long TIMESTAMP = 1_700_000_000_000L;
	private static final String VERSION = "qortal-6.2.0";
	private static final String ADDRESS = "192.0.2.1:12392";

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testRoundTrip() throws MessageException {
		Map<String, Object> capabilities = new HashMap<>();
		capabilities.put("QDN", 12394);
		capabilities.put("FLAG", true);
		capabilities.put("TEXT", "t".repeat(255));
		for (int i = 0; i < 29; ++i)
			capabilities.put("NUMBER" + i, i);

		HelloV2Message message = roundTrip(capabilities);
		assertEquals(TIMESTAMP, message.getTimestamp());
		assertEquals(VERSION, message.getVersionString());
		assertEquals(ADDRESS, message.getSenderPeerAddress());
		assertEquals(Peer.NETWORKDATA, message.getPeerType());
		for (Map.Entry<String, Object> capability : capabilities.entrySet())
			assertEquals(capability.getValue(), message.getCapabilities().getCapability(capability.getKey()));

		roundTrip(Collections.emptyMap());
		roundTrip(null);
	}

	@Test
	public void testInvalidCapabilitiesAreRefused() throws Exception {
		// The bytes are fine without a mistake
		parse(1, string("QDN"), string("Integer"), string("12394"));

		assertRefused(-1);
		assertRefused(33);
		assertRefused(Integer.MAX_VALUE);
		assertRefused(2, string("QDN"), string("Integer"), string("12394"));
		assertRefused(1, Ints.toByteArray(-1));
		assertRefused(1, Ints.toByteArray(100));
		assertRefused(1, Ints.toByteArray(Integer.MAX_VALUE));
		assertRefused(1, string("t".repeat(256)), string("Integer"), string("12394"));
		assertRefused(1, string("QDN"), string("Integer"), string("text"));
	}

	private static HelloV2Message roundTrip(Map<String, Object> capabilities) throws MessageException {
		HelloV2Message message = new HelloV2Message(TIMESTAMP, VERSION, ADDRESS, capabilities, Peer.NETWORKDATA);
		return (HelloV2Message) Message.fromByteBuffer(ByteBuffer.wrap(message.toBytes()).asReadOnlyBuffer());
	}

	private static void assertRefused(int count, byte[]... parts) throws IOException {
		try {
			parse(count, parts);
			fail("The message should be refused");
		} catch (MessageException e) {
			// Expected
		}
	}

	private static void parse(int count, byte[]... parts) throws IOException, MessageException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		bytes.write(ByteBuffer.allocate(8).putLong(TIMESTAMP).array());
		Serialization.serializeSizedString(bytes, VERSION);
		Serialization.serializeSizedString(bytes, ADDRESS);
		bytes.write(Ints.toByteArray(Peer.NETWORK));
		bytes.write(Ints.toByteArray(count));
		for (byte[] part : parts)
			bytes.write(part);

		MessageType.HELLO_V2.fromByteBuffer(-1, ByteBuffer.wrap(bytes.toByteArray()).asReadOnlyBuffer());
	}

	private static byte[] string(String text) throws IOException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		Serialization.serializeSizedString(bytes, text);
		return bytes.toByteArray();
	}

}
