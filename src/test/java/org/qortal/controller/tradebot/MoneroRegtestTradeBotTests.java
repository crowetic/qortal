package org.qortal.controller.tradebot;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.asset.Asset;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;

import java.util.HexFormat;

import static org.junit.Assert.*;
import static org.qortal.controller.tradebot.MoneroRegtestAt.*;
import static org.qortal.controller.tradebot.MoneroRegtestSwap.*;
import static org.qortal.controller.tradebot.MoneroRegtestTradeBot.*;

public class MoneroRegtestTradeBotTests extends Common {
	private static final byte[] BUY = HexFormat.of().parseHex("11".repeat(32));
	private static final byte[] SELL = HexFormat.of().parseHex("21".repeat(32));
	private static final byte[] JOINT = HexFormat.of().parseHex("31".repeat(32));
	private static final Deposit FUNDED = new Deposit("41".repeat(32), JOINT, XMR, 10, true);
	private Repository repo;
	private MoneroRegtestSwap swap;

	@Before
	public void open() throws Exception {
		Common.useDefaultSettings();
		repo = RepositoryManager.getRepository();
		swap = new MoneroRegtestSwap(repo, BUY, SELL, JOINT);
	}

	@After
	public void close() throws Exception {
		if (repo != null)
			repo.close();
	}

	@Test
	public void claimAndOrphan() throws Exception {
		swap.ready(FUNDED);
		swap.finish(FUNDED, false);
		assertArrayEquals(BUY, swap.state().witness());
		orphan();
	}

	@Test
	public void refundAndOrphan() throws Exception {
		swap.ready(FUNDED);
		swap.finish(FUNDED, true);
		assertArrayEquals(SELL, swap.state().witness());
		orphan();
	}

	@Test
	public void rejectsInvalidDepositsAndChangedFundingAfterRestart() throws Exception {
		for (var deposit : new Deposit[] {
				new Deposit("0".repeat(64), JOINT, XMR, 10, true),
				new Deposit("invalid", JOINT, XMR, 10, true),
				new Deposit(FUNDED.txid(), new byte[32], XMR, 10, true),
				new Deposit(FUNDED.txid(), JOINT, XMR + 1, 10, true),
				new Deposit(FUNDED.txid(), JOINT, XMR - 1, 10, true),
				new Deposit(FUNDED.txid(), JOINT, XMR, 9, true),
				new Deposit(FUNDED.txid(), JOINT, XMR, 10, false)}) {
			for (Role role : Role.values()) {
				assertNull(swap.actor(role).progress(deposit));
				assertEquals(Phase.WAIT_DEPOSIT, swap.actor(role).phase());
			}
		}
		swap.ready(FUNDED);
		assertNull(swap.actor(Role.SELLER).progress(null));
		assertNull(swap.actor(Role.BUYER).progress(new Deposit("52".repeat(32), JOINT, XMR, 11, true)));
		for (Role role : Role.values()) {
			assertEquals(Phase.HOLD, swap.actor(role).phase());
			assertNull(swap.actor(role).progress(FUNDED));
		}
	}

	@Test
	public void refusesInvalidMessagesAndPrematureClaim() throws Exception {
		swap.submit(swap.buyer, BUY);
		swap.submit(Common.getTestAccount(repo, "dilbert"), new byte[32]);
		swap.submit(swap.seller, new byte[31]);
		BlockUtils.mintBlock(repo);
		assertEquals(LOCKED, swap.state().mode());
		swap.ready(FUNDED);
		swap.submit(swap.buyer, new byte[32]);
		swap.submit(swap.seller, BUY);
		BlockUtils.mintBlock(repo);
		assertEquals(READY, swap.state().mode());
		assertEquals(FUNDED.txid(), HexFormat.of().formatHex(swap.state().txid()));
	}

	@Test
	public void emptyLockReturnsToSellerAfterDeadline() throws Exception {
		swap.finish(null, true);
		assertArrayEquals(SELL, swap.state().witness());
	}

	@Test
	public void deadlineBlocksLastMomentClaimAndInvalidRefund() throws Exception {
		swap.ready(FUNDED);
		BlockUtils.mintBlocks(repo, DEADLINE - 2 - repo.getBlockRepository().getBlockchainHeight());
		assertNull(swap.actor(Role.BUYER).progress(FUNDED));
		swap.submit(swap.buyer, BUY);
		BlockUtils.mintBlock(repo);
		assertEquals(DEADLINE, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(READY, swap.state().mode());
		swap.submit(swap.seller, BUY);
		swap.submit(swap.buyer, SELL);
		BlockUtils.mintBlock(repo);
		assertEquals(READY, swap.state().mode());
		assertTrue(swap.at.getConfirmedBalance(Asset.QORT) > QORT);
	}

	@Test
	public void conflictingReadyAtDeadlineHoldsTheRefundShare() throws Exception {
		assertNotNull(swap.actor(Role.SELLER).progress(FUNDED));
		swap.submit(swap.seller, new byte[32]);
		BlockUtils.mintBlocks(repo, DEADLINE - 1 - repo.getBlockRepository().getBlockchainHeight());
		assertEquals(READY, swap.state().mode());
		assertNull(swap.actor(Role.SELLER).progress(FUNDED));
		assertEquals(Phase.HOLD, swap.actor(Role.SELLER).phase());
	}

	@Test
	public void cancelBeforeAuthorizationRequiresSellerWitness() throws Exception {
		assertNull(swap.actor(Role.BUYER).cancelBeforeFunding());
		swap.submit(swap.buyer, SELL);
		BlockUtils.mintBlock(repo);
		assertEquals(LOCKED, swap.state().mode());
		var cancellation = swap.actor(Role.SELLER).cancelBeforeFunding();
		assertArrayEquals(SELL, cancellation);
		assertNull(swap.actor(Role.SELLER).cancelBeforeFunding());
		swap.submit(swap.seller, cancellation);
		long before = swap.seller.getConfirmedBalance(Asset.QORT);
		long locked = swap.at.getConfirmedBalance(Asset.QORT);
		BlockUtils.mintBlock(repo);
		assertEquals(REFUNDED, swap.state().mode());
		assertArrayEquals(SELL, swap.state().witness());
		int height = repo.getBlockRepository().getBlockchainHeight();
		assertTrue(height < DEADLINE);
		long fees = repo.getATRepository().getATStateAtHeight(swap.at.getAddress(), height).getFees();
		assertEquals(before + locked - fees, swap.seller.getConfirmedBalance(Asset.QORT));
	}

	@Test
	public void noEarlyRefundAfterAuthorization() throws Exception {
		swap.ready(FUNDED);
		assertNull(swap.actor(Role.SELLER).cancelBeforeFunding());
		swap.submit(swap.seller, SELL);
		BlockUtils.mintBlock(repo);
		assertEquals(READY, swap.state().mode());
	}

	private void orphan() throws Exception {
		BlockUtils.orphanLastBlock(repo);
		assertEquals(READY, swap.state().mode());
		assertTrue(swap.at.getConfirmedBalance(Asset.QORT) > QORT);
		for (Role role : Role.values()) {
			assertNull(swap.actor(role).progress(FUNDED));
			assertEquals(Phase.HOLD, swap.actor(role).phase());
		}
	}
}
