package org.qortal.controller.tradebot;

import org.junit.*;
import org.qortal.account.Account;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.MessageTransactionData;
import org.qortal.group.Group;
import org.qortal.data.transaction.DeployAtTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.AtUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.transaction.MessageTransaction;
import org.qortal.utils.Base58;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.Assert.*;
import static org.qortal.controller.tradebot.MoneroTestnetAt.*;

public class MoneroOfferTests extends Common {
	private Repository repo;
	private PrivateKeyAccount seller, buyer;
	private Account escrow;
	private final byte[] claim = new byte[32], refund = Crypto.digest(new byte[32]);
	private final long price = 100_000_000L;
	private byte[] selection;

	@Before
	public void open() throws Exception {
		Common.useDefaultSettings();
		repo = RepositoryManager.getRepository();
		seller = Common.getTestAccount(repo, "bob");
		buyer = Common.getTestAccount(repo, "chloe");
		var program = offer(seller.getAddress(), price, 50_000_000_000L, 24);
		assertNotNull(offerTerms(program, seller.getAddress()));
		assertNull(offerTerms(program, buyer.getAddress()));
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		assertEquals(1, repo.getATRepository().getATsByFunctionality(offerCodeHash(), true, 10, 0, false).size());
		selection = ByteBuffer.allocate(SELECT_SIZE).put(Arrays.copyOf(Base58.decode(buyer.getAddress()), 32))
				.put(Crypto.digest(claim)).put(Crypto.digest(refund)).put(Crypto.digest("joint".getBytes(StandardCharsets.US_ASCII))).array();
	}

	@After
	public void close() throws Exception {
		if (repo != null) repo.close();
	}

	private byte[] state() throws Exception {
		return repo.getATRepository().getLatestATState(escrow.getAddress()).getStateData();
	}

	private void send(PrivateKeyAccount user, byte[] data) throws Exception {
		var base = new BaseTransactionData(System.currentTimeMillis(), Group.NO_GROUP, user.getLastReference(),
				user.getPublicKey(), null, null);
		var message = new MessageTransactionData(base, 4, 0, escrow.getAddress(), 0, null, data, false, false);
		message.setFee(new MessageTransaction(repo, message).calcRecommendedFee());
		TransactionUtils.signAndMint(repo, message, user);
		BlockUtils.mintBlock(repo);
	}

	private org.json.JSONObject details() throws Exception {
		var signature = repo.getATRepository().getDeploymentSignature(escrow.getAddress());
		var deployment = (DeployAtTransactionData) repo.getTransactionRepository().fromSignature(signature);
		return MoneroOrderBook.describe(repo, deployment, true);
	}

	@Test
	public void orderBookTracksConfirmedSelectionAndPayout() throws Exception {
		var program = offer(seller.getAddress(), price, 50_000_000_000L, 300);
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		assertEquals(0, MoneroOrderBook.page(repo, 0).getJSONArray("orders").length());
		send(buyer, "q".repeat(600).getBytes(StandardCharsets.US_ASCII));
		BlockUtils.mintBlock(repo);
		var page = MoneroOrderBook.page(repo, 0).getJSONArray("orders");
		assertEquals(1, page.length());
		assertEquals("0.05", page.getJSONObject(0).getString("xmr"));
		assertEquals(1, details().getJSONArray("messages").length());
		selection[128] = 'X';
		send(seller, selection);
		assertEquals(0, MoneroOrderBook.page(repo, 0).getJSONArray("orders").length());
		assertFalse(details().getBoolean("confirmed"));
		assertEquals("X", details().getString("description"));
		send(buyer, ByteBuffer.allocate(33).put((byte) 2).put(refund).array());
		BlockUtils.mintBlock(repo);
		assertTrue(details().getBoolean("confirmed"));
		assertEquals(1, details().getJSONArray("messages").length());
		send(seller, Crypto.digest(refund));
		assertFalse(details().getBoolean("confirmed"));
		BlockUtils.mintBlock(repo);
		BlockUtils.mintBlock(repo);
		assertTrue(details().getBoolean("confirmed"));
		send(buyer, claim);
		assertEquals(Long.toString(price), details().getString("paid"));
		assertFalse(details().getBoolean("confirmed"));
		BlockUtils.mintBlock(repo);
		BlockUtils.mintBlock(repo);
		assertTrue(details().getBoolean("confirmed"));
	}

	@Test
	public void orphanedSelectionReturnsOfferWithoutBinding() throws Exception {
		var program = offer(seller.getAddress(), price, 50_000_000_000L, 300);
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		BlockUtils.mintBlock(repo);
		BlockUtils.mintBlock(repo);
		send(seller, selection);
		assertEquals(LOCKED, read(state()).mode());
		assertEquals(0, MoneroOrderBook.page(repo, 0).getJSONArray("orders").length());
		BlockUtils.orphanLastBlock(repo);
		BlockUtils.orphanLastBlock(repo);
		assertEquals(OFFERING, read(state()).mode());
		assertArrayEquals(new byte[128], binding(state()));
		assertEquals(1, MoneroOrderBook.page(repo, 0).getJSONArray("orders").length());
	}

	@Test
	public void onlySellerMatchesAndBuyerClaims() throws Exception {
		send(buyer, selection);
		send(buyer, new byte[1]);
		assertEquals(OFFERING, read(state()).mode());
		send(seller, selection);
		assertEquals(LOCKED, read(state()).mode());
		assertArrayEquals(Arrays.copyOf(selection, 128), binding(state()));
		send(seller, new byte[1]);
		assertEquals(LOCKED, read(state()).mode());
		send(seller, Crypto.digest(refund));
		assertEquals(READY, read(state()).mode());
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		assertEquals(0L, escrow.getConfirmedBalance(Asset.QORT));
	}

	private void assertSellerRefund() throws Exception {
		var terminal = repo.getATRepository().getLatestATState(escrow.getAddress());
		long returned = paidToAddress(repo, escrow.getAddress(), seller.getAddress(), terminal.getHeight());
		long fees = 0;
		var ats = repo.getATRepository();
		for (int height = ats.getATCreationBlockHeight(escrow.getAddress()); height <= terminal.getHeight(); ++height) {
			var round = ats.getATStateAtHeight(escrow.getAddress(), height);
			if (round != null) fees += round.getFees();
		}
		assertTrue(returned > 0 && fees > 0);
		assertEquals(price + 10_000_000L, returned + fees);
		if (BlockChain.getInstance().getCiyamAtSettings().feePerStep == 1L)
			assertTrue("Trading testnet reserve covers execution", returned >= price);
		assertEquals(0L, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(), terminal.getHeight()));
		assertEquals(0L, escrow.getConfirmedBalance(Asset.QORT));
	}

	@Test
	public void cancelBeforeMatch() throws Exception {
		send(seller, new byte[1]);
		assertEquals(CANCELLED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void unattendedUnmatchedExpiry() throws Exception {
		while (repo.getBlockRepository().getBlockchainHeight() < 26) BlockUtils.mintBlock(repo);
		assertEquals(CANCELLED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void authorizedRefundNeedsDeadlineAndWitness() throws Exception {
		authorizedRefund(24);
	}

	@Test
	public void tradingTestnetReserveCoversFullLifetimeRefund() throws Exception {
		// The default unit-test chain charges 10,000 atomic units per step. Trading testnet charges one.
		var settings = BlockChain.getInstance().getCiyamAtSettings();
		long originalFee = settings.feePerStep;
		try {
			settings.feePerStep = 1L;
			int deadline = repo.getBlockRepository().getBlockchainHeight() + 480;
			var program = offer(seller.getAddress(), price, 50_000_000_000L, deadline);
			escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
			authorizedRefund(deadline);
		} finally {
			settings.feePerStep = originalFee;
		}
	}

	private void authorizedRefund(int deadline) throws Exception {
		send(seller, selection);
		send(seller, Crypto.digest(refund));
		send(seller, refund);
		assertEquals(READY, read(state()).mode());
		while (repo.getBlockRepository().getBlockchainHeight() < deadline) BlockUtils.mintBlock(repo);
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertArrayEquals(refund, read(state()).witness());
		assertSellerRefund();
	}
}
