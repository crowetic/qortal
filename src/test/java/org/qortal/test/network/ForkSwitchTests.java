package org.qortal.test.network;

import com.google.common.primitives.Bytes;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.Block;
import org.qortal.controller.BlockMinter;
import org.qortal.controller.Controller;
import org.qortal.controller.OnlineAccountsManager;
import org.qortal.controller.Synchronizer;
import org.qortal.controller.Synchronizer.SynchronizationResult;
import org.qortal.data.block.BlockData;
import org.qortal.data.block.BlockSummaryData;
import org.qortal.data.network.OnlineAccountData;
import org.qortal.data.network.PeerData;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.event.EventBus;
import org.qortal.event.Listener;
import org.qortal.network.Peer;
import org.qortal.network.PeerAddress;
import org.qortal.network.message.*;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.test.common.AccountUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transform.block.BlockTransformer;
import org.qortal.utils.Amounts;
import org.qortal.utils.ByteArray;
import org.qortal.utils.NTP;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.*;

/** Switching from our latest block to the one of a peer. */
public class ForkSwitchTests extends Common {

	// Positions in a BLOCK_V2 message
	private static final int HEIGHT_POSITION = 0;
	private static final int TIMESTAMP_POSITION = 8;

	private BlockData parentBlockData;
	private BlockData peersBlockData;
	private byte[] peersBlockBytes;
	private Set<OnlineAccountData> onlineAccounts;

	@Before
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();
		FieldUtils.writeStaticField(Synchronizer.class, "instance", null, true);

		try (final Repository repository = RepositoryManager.getRepository()) {
			this.parentBlockData = BlockUtils.mintBlock(repository).getBlockData();

			Block block = BlockUtils.mintBlock(repository);
			this.setPeersBlock(block);
			long onlineTimestamp = this.peersBlockData.getOnlineAccountsTimestamp();
			this.onlineAccounts = new HashSet<>(OnlineAccountsManager.getInstance().getOnlineAccounts(onlineTimestamp));
			BlockUtils.orphanLastBlock(repository);
		}
	}

	@After
	public void afterTest() throws Exception {
		NTP.setFixedOffset(Settings.getInstance().getTestNtpOffset());
		FieldUtils.writeStaticField(Synchronizer.class, "instance", null, true);
	}

	@Test
	public void testAlteredTimestamp() throws Exception {
		mintOwnBlock();
		byte[] alteredBytes = this.peersBlockBytes.clone();
		ByteBuffer.wrap(alteredBytes).putLong(TIMESTAMP_POSITION, this.parentBlockData.getTimestamp());
		assertEquals(SynchronizationResult.INVALID_DATA, synchronize(alteredBytes));
		assertFalse(isPeersBlockListed());

		// The same block from another peer, but as it was minted
		if (Arrays.equals(tipSignature(), this.parentBlockData.getSignature()))
			mintOwnBlock();
		assertEquals(SynchronizationResult.OK, synchronize(this.peersBlockBytes));
		assertArrayEquals(this.peersBlockData.getSignature(), tipSignature());
	}

	@Test
	public void testAlteredHeight() throws Exception {
		mintOwnBlock();
		byte[] ownSignature = tipSignature();
		byte[] alteredBytes = this.peersBlockBytes.clone();
		ByteBuffer.wrap(alteredBytes).putInt(HEIGHT_POSITION, this.peersBlockData.getHeight() + 1);
		assertEquals(SynchronizationResult.INVALID_DATA, synchronize(alteredBytes));

		assertFalse(isPeersBlockListed());
		assertArrayEquals("Our own block should be kept", ownSignature, tipSignature());
	}

	@Test
	public void testOtherBlockThanRequested() throws Exception {
		mintOwnBlock();
		byte[] ownSignature = tipSignature();
		byte[] otherBytes;
		try (final Repository repository = RepositoryManager.getRepository()) {
			otherBytes = bytesOf(new Block(repository, this.parentBlockData));
		}
		ByteBuffer.wrap(otherBytes).putInt(HEIGHT_POSITION, this.peersBlockData.getHeight());
		assertEquals(SynchronizationResult.INVALID_DATA, synchronize(otherBytes));

		assertFalse(isPeersBlockListed());
		assertArrayEquals("Our own block should be kept", ownSignature, tipSignature());
	}

	@Test
	public void testInvalidTransactionIsRemembered() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			// More than the account has
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			TransactionData transactionData = new PaymentTransactionData(TestTransaction.generateBase(chloe), chloe.getAddress(), 1_000_000_000L * Amounts.MULTIPLIER);
			Transaction.fromData(repository, transactionData).sign(chloe);

			BlockData blockData = new BlockData(this.peersBlockData);
			blockData.setTransactionCount(1);
			Block block = new Block(repository, blockData, Collections.singletonList(transactionData), Collections.emptyList());
			FieldUtils.writeField(block, "minter", Common.getTestAccount(repository, "alice-reward-share"), true);
			block.sign();
			this.setPeersBlock(block);
		}

		mintOwnBlock();
		assertEquals(SynchronizationResult.INVALID_DATA, synchronize(this.peersBlockBytes));
		assertTrue(isPeersBlockListed());
	}

	@Test
	public void testOwnBlocksAreKept() throws Exception {
		mintOwnBlock();
		mintOwnBlock();
		byte[] ownSignature = tipSignature();

		// Can only be refused after our own blocks were undone
		assertEquals(SynchronizationResult.INVALID_DATA, synchronize(withAlteredTimestamp()));
		assertArrayEquals(ownSignature, tipSignature());
		assertArrayEquals(ownSignature, Controller.getInstance().getChainTip().getSignature());

		assertEquals(SynchronizationResult.OK, synchronize(this.peersBlockBytes));
		assertArrayEquals(this.peersBlockData.getSignature(), tipSignature());
		assertArrayEquals(this.peersBlockData.getSignature(), Controller.getInstance().getChainTip().getSignature());
	}

	/** Only possible with a forced sync. Undone blocks are saved one by one then. */
	@Test
	public void testVeryManyOwnBlocks() throws Exception {
		mintOwnBlock();
		try (final Repository repository = RepositoryManager.getRepository()) {
			BlockUtils.mintBlocks(repository, 400);
		}

		List<Integer> savedHeights = new ArrayList<>();
		List<Integer> eventHeights = new ArrayList<>();
		Listener listener = event -> {
			if (event instanceof Controller.OrphanedBlockEvent)
				try (final Repository repository = RepositoryManager.getRepository()) {
					savedHeights.add(repository.getBlockRepository().getBlockchainHeight());
					eventHeights.add(((Controller.OrphanedBlockEvent) event).getBlockData().getHeight());
				} catch (DataException e) {
					throw new AssertionError(e);
				}
		};

		EventBus.INSTANCE.addListener(listener);
		try {
			assertEquals(SynchronizationResult.OK, synchronize(this.peersBlockBytes));
		} finally {
			EventBus.INSTANCE.removeListener(listener);
		}

		assertEquals(401, eventHeights.size());
		assertEquals(eventHeights, savedHeights);
		assertArrayEquals(this.peersBlockData.getSignature(), tipSignature());
		assertArrayEquals(this.peersBlockData.getSignature(), Controller.getInstance().getChainTip().getSignature());
	}

	/** Listeners are told about undone and new blocks in the right order, but only if the switch succeeds. */
	@Test
	public void testEvents() throws Exception {
		mintOwnBlock();
		mintOwnBlock();
		List<Integer> heights = new ArrayList<>();
		Listener listener = event -> {
			if (event instanceof Controller.OrphanedBlockEvent)
				heights.add(-((Controller.OrphanedBlockEvent) event).getBlockData().getHeight());
			else if (event instanceof Controller.NewBlockEvent)
				heights.add(((Controller.NewBlockEvent) event).getBlockData().getHeight());
		};

		EventBus.INSTANCE.addListener(listener);
		try {
			assertEquals(SynchronizationResult.INVALID_DATA, synchronize(withAlteredTimestamp()));
			assertTrue(heights.isEmpty());

			assertEquals(SynchronizationResult.OK, synchronize(this.peersBlockBytes));
			int parentHeight = this.parentBlockData.getHeight();
			assertEquals(Arrays.asList(-(parentHeight + 1), -parentHeight, parentHeight + 1), heights);
		} finally {
			EventBus.INSTANCE.removeListener(listener);
		}
	}

	/** Without force, only a chain with more weight is accepted. */
	@Test
	public void testHeavierChain() throws Exception {
		setPeersBlockWithTwoOnlineAccounts();
		mintOwnBlock();
		makeLatestBlockRecent();

		assertEquals(SynchronizationResult.OK, synchronize(this.peersBlockBytes, new BlockSummaryData(this.peersBlockData), false));
		assertArrayEquals(this.peersBlockData.getSignature(), tipSignature());
	}

	@Test
	public void testSummaryWithTooManyOnlineAccounts() throws Exception {
		mintOwnBlock();
		mintOwnBlock();
		makeLatestBlockRecent();
		byte[] ownSignature = tipSignature();

		// Same minter and one online account, like our own block
		BlockSummaryData summary = new BlockSummaryData(this.peersBlockData);
		assertEquals(SynchronizationResult.INFERIOR_CHAIN, synchronize(this.peersBlockBytes, summary, false));

		BlockSummaryData wrongSummary = new BlockSummaryData(summary.getHeight(), summary.getSignature(), summary.getMinterPublicKey(),
				summary.getOnlineAccountsCount() + 1, summary.getTimestamp(), summary.getTransactionCount(), summary.getReference());
		assertEquals(SynchronizationResult.INFERIOR_CHAIN, synchronize(this.peersBlockBytes, wrongSummary, false));
		assertArrayEquals(ownSignature, tipSignature());
	}

	private void setPeersBlockWithTwoOnlineAccounts() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount secondShare = new PrivateKeyAccount(repository, AccountUtils.rewardShare(repository, "alice", "bob", 10_00));
			this.parentBlockData = repository.getBlockRepository().getLastBlock();
			this.setPeersBlock(BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"), secondShare));
			this.onlineAccounts = new HashSet<>(OnlineAccountsManager.getInstance().getOnlineAccounts(this.peersBlockData.getOnlineAccountsTimestamp()));
			assertEquals(2, this.peersBlockData.getOnlineAccountsCount());
			BlockUtils.orphanLastBlock(repository);
		}
	}

	/** Weights are only compared if our latest block isn't very old. */
	private static void makeLatestBlockRecent() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			NTP.setFixedOffset(repository.getBlockRepository().getLastBlock().getTimestamp() - System.currentTimeMillis());
		}
	}

	private byte[] withAlteredTimestamp() {
		byte[] alteredBytes = this.peersBlockBytes.clone();
		ByteBuffer.wrap(alteredBytes).putLong(TIMESTAMP_POSITION, this.parentBlockData.getTimestamp());
		return alteredBytes;
	}

	private void setPeersBlock(Block block) throws Exception {
		this.peersBlockData = new BlockData(block.getBlockData());
		this.peersBlockBytes = bytesOf(block);
	}

	/** Has a transaction, so that it is different to the peer's block. */
	private static void mintOwnBlock() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			TransactionUtils.signAndMint(repository, new PaymentTransactionData(TestTransaction.generateBase(alice), alice.getAddress(), Amounts.MULTIPLIER), alice);
		}
	}

	private static byte[] bytesOf(Block block) throws Exception {
		return Bytes.concat(ByteBuffer.allocate(4).putInt(block.getBlockData().getHeight()).array(), BlockTransformer.toBytesV2(block));
	}

	private static byte[] tipSignature() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			return repository.getBlockRepository().getLastBlock().getSignature();
		}
	}

	private boolean isPeersBlockListed() {
		return Synchronizer.getInstance().getInvalidBlockSignatures().containsKey(ByteArray.wrap(this.peersBlockData.getSignature()));
	}

	private SynchronizationResult synchronize(byte[] blockBytes) throws Exception {
		return synchronize(blockBytes, new BlockSummaryData(this.peersBlockData), true);
	}

	/** Synchronizes with a peer that has its block on top of the parent block, and sends this summary and these bytes for it. */
	private SynchronizationResult synchronize(byte[] blockBytes, BlockSummaryData summary, boolean force) throws Exception {
		Controller.getInstance().refillLatestBlocksCache();

		// Test accounts have random nonces, so the block's online accounts need to be known already
		OnlineAccountsManager.getInstance().removeAllOnlineAccounts();
		OnlineAccountsManager.getInstance().addBlocksOnlineAccounts(new HashSet<>(this.onlineAccounts), this.peersBlockData.getOnlineAccountsTimestamp());

		List<BlockSummaryData> peersChain = new ArrayList<>();
		try (final Repository repository = RepositoryManager.getRepository()) {
			peersChain.addAll(repository.getBlockRepository().getBlockSummaries(1, this.parentBlockData.getHeight()));
		}
		peersChain.add(summary);

		Peer peer = new Peer(new PeerData(PeerAddress.fromString("192.0.2.1:12392")), Peer.NETWORK) {
			@Override
			public Message getResponseWithTimeout(Message message, int timeout) {
				try {
					switch (message.getType()) {
						case GET_BLOCK_SUMMARIES: {
							byte[] parentSignature = ((GetBlockSummariesMessage) received(message)).getParentSignature();
							for (int i = 0; i < peersChain.size(); ++i)
								if (Arrays.equals(parentSignature, peersChain.get(i).getSignature()))
									return received(new BlockSummariesV2Message(peersChain.subList(i + 1, peersChain.size())));
							return received(new BlockSummariesV2Message(Collections.emptyList()));
						}

						case GET_BLOCK:
							return BlockV2Message.fromByteBuffer(1, ByteBuffer.wrap(blockBytes));

						default:
							return null;
					}
				} catch (MessageException e) {
					throw new AssertionError(e);
				}
			}

			@Override
			public Long getPeersVersion() {
				return 0x0600020000L;
			}
		};
		peer.setChainTipData(summary);

		return Synchronizer.getInstance().synchronize(peer, force);
	}

	private static Message received(Message message) throws MessageException {
		return Message.fromByteBuffer(ByteBuffer.wrap(message.toBytes()).asReadOnlyBuffer());
	}

}
