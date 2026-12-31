package org.qortal.test.network;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.controller.Controller;
import org.qortal.controller.Synchronizer;
import org.qortal.controller.Synchronizer.SynchronizationResult;
import org.qortal.data.block.BlockSummaryData;
import org.qortal.data.network.PeerData;
import org.qortal.network.Network;
import org.qortal.network.Peer;
import org.qortal.network.PeerAddress;
import org.qortal.network.message.BlockSummariesV2Message;
import org.qortal.network.message.HeightV2Message;
import org.qortal.network.message.Message;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.utils.NTP;

import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.AbstractList;
import java.util.Collections;

import static org.junit.Assert.*;

/** Synchronizing with peers that send something unexpected. */
public class SynchronizerTests extends Common {

	private Synchronizer synchronizer;

	@Before
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();

		try (final Repository repository = RepositoryManager.getRepository()) {
			BlockUtils.mintBlock(repository);
		}
		Controller.getInstance().refillLatestBlocksCache();

		synchronizer = freshSynchronizer();
	}

	@After
	public void afterTest() throws Exception {
		FieldUtils.writeField(Network.getInstance(), "immutableHandshakedPeers", Collections.emptyList(), true);
		freshSynchronizer();
	}

	@Test(timeout = 30_000)
	public void testLoopContinuesAfterUnexpectedException() throws Exception {
		TestPeers peers = new TestPeers();
		FieldUtils.writeField(Network.getInstance(), "immutableHandshakedPeers", peers, true);

		String threadName = Thread.currentThread().getName();
		synchronizer.requestSync();
		try {
			synchronizer.run();
		} finally {
			Thread.currentThread().setName(threadName);
		}

		assertEquals(2, peers.rounds);
	}

	@Test
	public void testInvalidChainTip() throws Exception {
		Peer peer = new TestPeer();
		assertEquals(SynchronizationResult.NO_REPLY, synchronizer.actuallySynchronize(peer, false));

		peer.setChainTipData(chainTip(0));
		assertEquals(SynchronizationResult.NO_REPLY, synchronizer.actuallySynchronize(peer, false));
		assertFalse(synchronizer.isSynchronizing());
	}

	@Test
	public void testPeerIsNotUsedAgainAfterUnexpectedException() throws Exception {
		Peer peer = new TestPeer();
		peer.setChainTipData(chainTip(100));

		try {
			synchronizer.actuallySynchronize(peer, false);
			fail("The exception should reach the caller");
		} catch (IllegalStateException e) {
			assertEquals("test", e.getMessage());
		}

		assertTrue(Controller.hasMisbehaved.test(peer));
		assertFalse(synchronizer.isSynchronizing());
		assertFalse(peer.isSyncInProgress());
	}

	@Test
	public void testInvalidChainTipMessagesAreIgnored() throws Exception {
		Peer peer = new TestPeer();
		BlockSummaryData chainTip = chainTip(100);

		receive(peer, new HeightV2Message(100, chainTip.getSignature(), 1L, chainTip.getMinterPublicKey()));
		assertEquals(100, peer.getChainTipData().getHeight());

		receive(peer, new HeightV2Message(0, chainTip.getSignature(), 1L, chainTip.getMinterPublicKey()));
		assertEquals(100, peer.getChainTipData().getHeight());

		receive(peer, new BlockSummariesV2Message(Collections.emptyList()));
		assertEquals(100, peer.getChainTipData().getHeight());

		receive(peer, new BlockSummariesV2Message(Collections.singletonList(chainTip(0))));
		assertEquals(100, peer.getChainTipData().getHeight());

		receive(peer, new BlockSummariesV2Message(Collections.singletonList(chainTip(101))));
		assertEquals(101, peer.getChainTipData().getHeight());
	}

	private static Synchronizer freshSynchronizer() throws Exception {
		FieldUtils.writeStaticField(Synchronizer.class, "instance", null, true);
		FieldUtils.writeStaticField(Synchronizer.class, "requestSync", false, true);
		return Synchronizer.getInstance();
	}

	private static void receive(Peer peer, Message sentMessage) throws Exception {
		Message message = Message.fromByteBuffer(ByteBuffer.wrap(sentMessage.toBytes()).asReadOnlyBuffer());
		if (message instanceof HeightV2Message) {
			MethodUtils.invokeMethod(Controller.getInstance(), true, "onNetworkHeightV2Message", peer, message);
		} else {
			MethodUtils.invokeMethod(Controller.getInstance(), true, "onNetworkBlockSummariesV2Message", peer, message);
			Method method = Controller.class.getDeclaredMethod("processNetworkBlockSummariesV2Messages");
			method.setAccessible(true);
			method.invoke(null);
		}
	}

	private static BlockSummaryData chainTip(int height) {
		return new BlockSummaryData(height, new byte[128], new byte[32], 0, NTP.getTime(), 0, new byte[128]);
	}

	/** Fails when it is asked for something. */
	private static class TestPeer extends Peer {
		private TestPeer() {
			super(new PeerData(PeerAddress.fromString("192.0.2.1:12392")), Peer.NETWORK);
		}

		@Override
		public Message getResponseWithTimeout(Message message, int timeout) {
			throw new IllegalStateException("test");
		}
	}

	/** Fails in the first round after requesting another one, and stops the synchronizer in the second. */
	private class TestPeers extends AbstractList<Peer> {
		private int rounds = 0;

		@Override
		public Object[] toArray() {
			if (++rounds == 1) {
				synchronizer.requestSync();
				throw new IllegalStateException("test");
			}

			synchronizer.shutdown();
			return new Object[0];
		}

		@Override
		public Peer get(int index) {
			throw new IndexOutOfBoundsException();
		}

		@Override
		public int size() {
			return 0;
		}
	}

}
