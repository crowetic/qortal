package org.qortal.test.network;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.data.network.PeerData;
import org.qortal.network.Peer;
import org.qortal.network.PeerAddress;
import org.qortal.network.message.Message;
import org.qortal.network.message.PingMessage;
import org.qortal.repository.DataException;
import org.qortal.test.common.Common;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

import static org.junit.Assert.*;

public class PeerResponseTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test(timeout = 20_000)
	public void testOnlyFirstResponseIsUsed() throws Exception {
		try (ServerSocketChannel server = ServerSocketChannel.open()) {
			server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));

			try (SocketChannel sender = SocketChannel.open(server.getLocalAddress()); SocketChannel receiver = server.accept()) {
				receiver.configureBlocking(false);

				Peer peer = new Peer(new PeerData(PeerAddress.fromString("127.0.0.1:12392")), Peer.NETWORK);
				FieldUtils.writeField(peer, "socketChannel", receiver, true);

				// Same as while a thread waits for a response
				BlockingQueue<Message> firstQueue = waitForResponse(peer, 5);
				BlockingQueue<Message> secondQueue = waitForResponse(peer, 6);

				// Two responses to the first request, then one to the second
				byte[] firstResponse = ping(5);
				byte[] secondResponse = ping(6);
				ByteBuffer responses = ByteBuffer.allocate(2 * firstResponse.length + secondResponse.length);
				responses.put(firstResponse).put(firstResponse).put(secondResponse).flip();
				sender.write(responses);

				while (secondQueue.isEmpty()) {
					peer.readChannel();
					Thread.sleep(10L);
				}

				assertEquals(1, firstQueue.size());
				assertEquals(5, firstQueue.peek().getId());
				assertEquals(6, secondQueue.peek().getId());
			}
		}
	}

	@SuppressWarnings("unchecked")
	private static BlockingQueue<Message> waitForResponse(Peer peer, int id) throws IllegalAccessException {
		BlockingQueue<Message> queue = new ArrayBlockingQueue<>(1);
		((Map<Integer, BlockingQueue<Message>>) FieldUtils.readField(peer, "replyQueues", true)).put(id, queue);
		return queue;
	}

	private static byte[] ping(int id) throws Exception {
		Message message = new PingMessage();
		message.setId(id);
		return message.toBytes();
	}

}
