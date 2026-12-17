package org.qortal.controller.tradebot;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.asset.Asset;
import org.qortal.crypto.Crypto;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;

import java.util.HexFormat;

import static org.junit.Assert.*;
import static org.qortal.controller.tradebot.MoneroTestnetAt.*;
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
		swap = new MoneroRegtestSwap(repo, Crypto.digest(BUY), Crypto.digest(SELL), JOINT);
	}

	@After
	public void close() throws Exception {
		if (repo != null)
			repo.close();
	}

	@Test
	public void recognizesOnlyCanonicalCreationBoundToActualSeller() throws Exception {
		var program = MoneroTestnetAt.create(swap.seller.getAddress(), swap.buyer.getAddress(),
				Crypto.digest(BUY), Crypto.digest(SELL), JOINT, QORT, XMR, DEADLINE);
		assertTrue(MoneroTestnetAt.isProgram(program, swap.seller.getAddress()));
		assertFalse(MoneroTestnetAt.isProgram(program, swap.buyer.getAddress()));
		assertFalse(MoneroTestnetAt.isProgram(new byte[100], swap.seller.getAddress()));
		assertEquals(830, program.length);
		for (int offset : new int[] { 0, 20, 300, 461, 462, 829 }) {
			program[offset] ^= 1;
			assertFalse(MoneroTestnetAt.isProgram(program, swap.seller.getAddress()));
			program[offset] ^= 1;
		}
	}

	@Test
	public void onlyCommittedWalletWitnessCanCompleteRequest() throws Exception {
		swap.ready(FUNDED);
		Intent request = swap.actor(Role.BUYER).progress(FUNDED);
		assertEquals(Phase.CLAIM_SENT, request.phase());
		assertArrayEquals(Crypto.digest(BUY), request.value());
		assertThrows(IllegalArgumentException.class, () -> request.open(SELL));
		assertThrows(IllegalArgumentException.class, () -> request.open(new byte[31]));
		assertArrayEquals(BUY, request.open(BUY));
		assertNull(swap.actor(Role.BUYER).progress(FUNDED));
		for (Role role : Role.values())
			assertNull(swap.actor(role).load().getSecret());
	}

	@Test
	public void differentScansCannotAuthorizeAnUnrelatedDeposit() throws Exception {
		swap.actor(Role.BUYER).pinDraft(FUNDED.txid());
		var different = new Deposit("52".repeat(32), JOINT, XMR, 10, true);
		assertThrows(IllegalStateException.class, () -> swap.ready(FUNDED, different));
		assertEquals(LOCKED, swap.state().mode());
		assertEquals(Phase.WAIT_DEPOSIT, swap.actor(Role.SELLER).phase());
		// Also test a dishonest seller bypassing the controller check.
		var ready = swap.actor(Role.SELLER).progress(different);
		assertThrows(IllegalArgumentException.class, () -> ready.open(SELL));
		swap.submit(swap.seller, ready.value());
		BlockUtils.mintBlocks(repo, QORT_DEPTH);
		assertNull(swap.actor(Role.BUYER).progress(FUNDED));
		assertEquals(Phase.HOLD, swap.actor(Role.BUYER).phase());
	}

	@Test
	public void claimAndOrphan() throws Exception {
		swap.ready(FUNDED);
		swap.finish(FUNDED, false, BUY);
		assertArrayEquals(BUY, swap.state().witness());
		orphan();
	}

	@Test
	public void refundAndOrphan() throws Exception {
		swap.ready(FUNDED);
		swap.finish(FUNDED, true, SELL);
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
		swap.finish(null, true, SELL);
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
		assertArrayEquals(Crypto.digest(SELL), cancellation.value());
		assertNull(swap.actor(Role.SELLER).cancelBeforeFunding());
		swap.submit(swap.seller, cancellation.open(SELL));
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

	@Test
	public void fundingDepthIsRecheckedAndLastMinuteFundingIsBlocked() throws Exception {
		BlockUtils.orphanLastBlock(repo);
		assertFalse(swap.actor(Role.BUYER).canFund());
		BlockUtils.mintBlock(repo);
		assertTrue(swap.actor(Role.BUYER).canFund());
		BlockUtils.mintBlocks(repo, DEADLINE - 6 - repo.getBlockRepository().getBlockchainHeight());
		assertFalse(swap.actor(Role.BUYER).canFund());
		assertNull(swap.actor(Role.SELLER).progress(FUNDED));
	}

	@Test
	public void cancellationDuringRelayWaitsForPinnedDepositToMature() throws Exception {
		swap.actor(Role.BUYER).pinDraft(FUNDED.txid());
		var shallow = new Deposit(FUNDED.txid(), JOINT, XMR, 1, false);
		assertFalse(swap.actor(Role.BUYER).canFund());
		assertNull(swap.actor(Role.BUYER).progress(shallow));
		assertEquals(Phase.DEPOSIT_PENDING, swap.actor(Role.BUYER).phase());
		swap.submit(swap.seller, swap.actor(Role.SELLER).cancelBeforeFunding().open(SELL));
		BlockUtils.mintBlock(repo);
		assertNull(swap.actor(Role.BUYER).progress(shallow));
		BlockUtils.mintBlocks(repo, QORT_DEPTH - 1);
		assertNull(swap.actor(Role.BUYER).confirmedWitness(null));
		assertNull(swap.actor(Role.BUYER).confirmedWitness(shallow));
		assertArrayEquals(SELL, swap.actor(Role.BUYER).confirmedWitness(FUNDED));
	}

	@Test
	public void lossOfMoneroDepthPreventsSweep() throws Exception {
		swap.ready(FUNDED);
		swap.finish(FUNDED, false, BUY);
		BlockUtils.mintBlocks(repo, QORT_DEPTH - 1);
		assertNull(swap.actor(Role.SELLER).confirmedWitness(new Deposit(FUNDED.txid(), JOINT, XMR, 9, true)));
		assertEquals(Phase.HOLD, swap.actor(Role.SELLER).phase());
		assertNull(swap.actor(Role.SELLER).confirmedWitness(FUNDED));
	}

	private void orphan() throws Exception {
		boolean paid = swap.state().mode() == PAID;
		var recipient = paid ? Role.SELLER : Role.BUYER;
		var other = paid ? Role.BUYER : Role.SELLER;
		for (int depth = 1; depth < QORT_DEPTH; depth++) {
			assertNull(swap.actor(recipient).confirmedWitness(FUNDED));
			BlockUtils.mintBlock(repo);
		}
		assertArrayEquals(paid ? BUY : SELL, swap.actor(recipient).confirmedWitness(FUNDED));
		assertNull(swap.actor(other).confirmedWitness(FUNDED));
		for (int i = 1; i < QORT_DEPTH; i++) {
			BlockUtils.orphanLastBlock(repo);
			assertNull(swap.actor(recipient).confirmedWitness(FUNDED));
		}
		BlockUtils.orphanLastBlock(repo);
		assertEquals(READY, swap.state().mode());
		assertTrue(swap.at.getConfirmedBalance(Asset.QORT) > QORT);
		for (Role role : Role.values()) {
			assertNull(swap.actor(role).progress(FUNDED));
			assertEquals(Phase.HOLD, swap.actor(role).phase());
		}
	}
}
