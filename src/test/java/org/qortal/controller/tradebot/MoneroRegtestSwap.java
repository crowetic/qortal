package org.qortal.controller.tradebot;

import org.qortal.account.Account;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.MessageTransactionData;
import org.qortal.group.Group;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.AtUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.transaction.MessageTransaction;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.HexFormat;

import static org.junit.Assert.*;
import static org.qortal.controller.tradebot.MoneroRegtestAt.*;
import static org.qortal.controller.tradebot.MoneroRegtestTradeBot.*;

/** Disposable counterpart to tools/xmr-trading/verify-wallet-transport.mjs. */
public final class MoneroRegtestSwap {
	static final long QORT = 100_000_000L, XMR = 100_000_000_001L;
	static final int DEADLINE = 24;
	final Repository repo;
	final PrivateKeyAccount seller, buyer;
	final Account at;

	MoneroRegtestSwap(Repository repo, byte[] buyerShare, byte[] sellerShare, byte[] joint) throws Exception {
		this.repo = repo;
		seller = Common.getTestAccount(repo, "bob");
		buyer = Common.getTestAccount(repo, "chloe");
		var program = MoneroRegtestAt.create(seller.getAddress(), buyer.getAddress(),
				Crypto.digest(buyerShare), Crypto.digest(sellerShare), joint, QORT, XMR, DEADLINE);
		at = AtUtils.doDeployAT(repo, seller, program, QORT * 2).getATAccount();
		actor(Role.SELLER).register(sellerShare, joint, QORT, XMR, DEADLINE);
		actor(Role.BUYER).register(buyerShare, joint, QORT, XMR, DEADLINE);
		assertFalse(actor(Role.BUYER).canFund());
		BlockUtils.mintBlock(repo);
		assertFalse(actor(Role.BUYER).canFund());
		BlockUtils.mintBlock(repo);
		assertTrue(actor(Role.BUYER).canFund());
		assertFalse(actor(Role.SELLER).canFund());
		assertEquals(LOCKED, state().mode());
		assertTrue(at.getConfirmedBalance(Asset.QORT) > QORT);
	}

	MoneroRegtestTradeBot actor(Role role) {
		return new MoneroRegtestTradeBot(repo, role == Role.SELLER ? seller : buyer, at.getAddress(), role);
	}

	State state() throws Exception {
		var data = repo.getATRepository().getLatestATState(at.getAddress());
		return MoneroRegtestAt.read(data.getStateData());
	}

	void submit(PrivateKeyAccount sender, byte[] payload) throws Exception {
		assertNotNull(payload);
		var base = new BaseTransactionData(System.currentTimeMillis(), Group.NO_GROUP, sender.getLastReference(),
				sender.getPublicKey(), null, null);
		var message = new MessageTransactionData(base, 4, 0, at.getAddress(), 0, null, payload, false, false);
		message.setFee(new MessageTransaction(repo, message).calcRecommendedFee());
		TransactionUtils.signAndMint(repo, message, sender);
		assertNotNull(repo.getTransactionRepository().fromSignature(message.getSignature()));
	}

	void ready(Deposit deposit) throws Exception {
		if (actor(Role.BUYER).phase() == Phase.WAIT_DEPOSIT)
			actor(Role.BUYER).pinDraft(deposit.txid());
		assertNull(actor(Role.BUYER).progress(deposit));
		var message = actor(Role.SELLER).progress(deposit);
		assertNull(actor(Role.SELLER).progress(deposit));
		submit(seller, message);
		BlockUtils.mintBlock(repo);
		assertEquals(READY, state().mode());
		assertEquals(deposit.txid(), HexFormat.of().formatHex(state().txid()));
		for (int depth = 1; depth < QORT_DEPTH; depth++) {
			assertNull(actor(Role.BUYER).progress(deposit));
			BlockUtils.mintBlock(repo);
		}
	}

	private void awaitDecision(boolean refund) throws Exception {
		if (refund)
			BlockUtils.mintBlocks(repo, DEADLINE - 1 - repo.getBlockRepository().getBlockchainHeight());
	}

	void finish(Deposit deposit, boolean refund) throws Exception {
		awaitDecision(refund);
		disclose(deposit, refund);
	}

	private void disclose(Deposit deposit, boolean refund) throws Exception {
		Role role = refund ? Role.SELLER : Role.BUYER;
		byte[] witness = actor(role).progress(deposit);
		assertNull(actor(role).progress(deposit));
		submit(refund ? seller : buyer, witness);
		long before = buyer.getConfirmedBalance(Asset.QORT);
		long beforeSeller = seller.getConfirmedBalance(Asset.QORT);
		long escrow = at.getConfirmedBalance(Asset.QORT);
		BlockUtils.mintBlock(repo);
		int height = repo.getBlockRepository().getBlockchainHeight();
		long fees = repo.getATRepository().getATStateAtHeight(at.getAddress(), height).getFees();
		assertEquals(refund ? REFUNDED : PAID, state().mode());
		assertArrayEquals(witness, state().witness());
		assertTrue(repo.getATRepository().fromATAddress(at.getAddress()).getIsFinished());
		assertEquals(0, at.getConfirmedBalance(Asset.QORT));
		assertEquals(before + (refund ? 0 : QORT), buyer.getConfirmedBalance(Asset.QORT));
		assertEquals(beforeSeller + escrow - fees - (refund ? 0 : QORT), seller.getConfirmedBalance(Asset.QORT));
		for (Role r : Role.values()) {
			assertNull(actor(r).progress(deposit));
			assertEquals(refund ? Phase.REFUNDED_QORT : Phase.PAID_QORT, actor(r).phase());
		}
	}

	// Only the local exercise coordinates both roles. No RPC, external account
	// or wallet key is used here. The test controller supplies synthetic shares.
	public static void main(String[] args) {
		// The standalone test process owns Core's background executors.
		try {
			run(args);
		} catch (Throwable error) {
			error.printStackTrace();
			System.exit(1);
		}
		System.exit(0);
	}

	private static Deposit observe(BufferedReader input, HexFormat hex) throws java.io.IOException {
		return new Deposit(input.readLine(), hex.parseHex(input.readLine()), Long.parseLong(input.readLine()),
				Integer.parseInt(input.readLine()), Boolean.parseBoolean(input.readLine()));
	}

	private static void run(String[] args) throws Exception {
		if (!"1".equals(System.getenv("QORTAL_ISOLATED_SWAP")) || args.length != 1
				|| !(args[0].equals("claim") || args[0].equals("refund")))
			throw new IllegalArgumentException("Run via the isolated regtest driver");
		var input = new BufferedReader(new InputStreamReader(System.in));
		var hex = HexFormat.of();
		byte[] buyer = hex.parseHex(input.readLine()), seller = hex.parseHex(input.readLine());
		byte[] joint = hex.parseHex(input.readLine());
		if (buyer.length != 32 || seller.length != 32 || joint.length != 32)
			throw new IllegalArgumentException("Invalid fixture");
		Common.useDefaultSettings();
		try (var repo = RepositoryManager.getRepository()) {
			var swap = new MoneroRegtestSwap(repo, buyer, seller, joint);
			assertTrue(swap.actor(Role.BUYER).canFund());
			System.out.println("SWAP LOCKED " + QORT + " " + XMR);
			swap.actor(Role.BUYER).pinDraft(input.readLine());
			System.out.println("SWAP PINNED");
			swap.ready(observe(input, hex));
			boolean refund = args[0].equals("refund");
			swap.awaitDecision(refund);
			System.out.println("SWAP BEFORE_DISCLOSURE");
			var deposit = observe(input, hex);
			swap.disclose(deposit, refund);
			var recipient = swap.actor(args[0].equals("refund") ? Role.BUYER : Role.SELLER);
			for (int depth = 1; depth < QORT_DEPTH; depth++) {
				assertNull(recipient.confirmedWitness(deposit));
				BlockUtils.mintBlock(repo);
			}
			System.out.println("SWAP RECHECK");
			byte[] witness = recipient.confirmedWitness(observe(input, hex));
			assertNotNull(witness);
			System.out.println("SWAP RESULT " + swap.state().mode() + " " + hex.formatHex(witness));
		} finally {
			Common.closeRepository();
		}
	}
}
