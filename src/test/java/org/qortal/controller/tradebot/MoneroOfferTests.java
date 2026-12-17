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
import java.util.HexFormat;

import static org.junit.Assert.*;
import static org.qortal.controller.tradebot.MoneroTestnetAt.*;

public class MoneroOfferTests extends Common {
	private Repository repo;
	private Long originalFee;
	private PrivateKeyAccount seller, buyer;
	private Account escrow;
	private final byte[] claim = new byte[32], refund = Crypto.digest(new byte[32]);
	private final long price = 100_000_000L;
	private byte[] selection;

	@Before
	public void open() throws Exception {
		Common.useDefaultSettings();
		// Match the trading chain. The default fixture charges 10,000 times as much per step.
		var settings = BlockChain.getInstance().getCiyamAtSettings();
		originalFee = settings.feePerStep;
		settings.feePerStep = 1L;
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
		if (originalFee != null) BlockChain.getInstance().getCiyamAtSettings().feePerStep = originalFee;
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
	public void creationBytesMatchBothHubVersions() throws Exception {
		var hex = HexFormat.of();
		String account = "QM4MsxTXGNgX6qCFkyWbLT6NmZQAoSJjdi";
		assertEquals("94228d769505e3ab12f9a5311296636a4a0b0c72cf524b660c9f6b26709bf187",
				hex.formatHex(Crypto.digest(offer(account, 10_000_000L, 50_000_000_000L, 241, false))));
		assertEquals("b3591b1242ee17baef7ce9c38aa7317b133f4b75d3f4c0937040f1d5e199884d",
				hex.formatHex(Crypto.digest(offer(account, 10_000_000L, 50_000_000_000L, 241))));
	}

	@Test
	public void orderBookTracksConfirmedSelectionAndPayout() throws Exception {
		assertEquals(3, MoneroOrderBook.page(repo, 0).getInt("market"));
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
		arm();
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
		assertEquals(RESERVED, read(state()).mode());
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
		arm();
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

	private byte[] activation() {
		return ByteBuffer.allocate(33).put((byte) 3).put(selection, 96, 32).array();
	}

	@Test
	public void duplicateActivationIsNotAnAuthorization() throws Exception {
		send(seller, selection);
		send(seller, Arrays.copyOfRange(selection, 96, 128));
		send(seller, new byte[33]);
		arm();
		send(seller, activation());
		assertEquals(LOCKED, read(state()).mode());
		assertArrayEquals(new byte[32], read(state()).txid());
	}

	private void arm() throws Exception {
		assertEquals(RESERVED, read(state()).mode());
		send(seller, activation());
		assertEquals(LOCKED, read(state()).mode());
	}

	@Test
	public void unattendedReservationReturnsEscrowWithoutSecrets() throws Exception {
		send(seller, selection);
		assertEquals(3, details().getInt("market"));
		send(buyer, activation());
		send(buyer, new byte[32]);
		send(buyer, ByteBuffer.allocate(33).put((byte) 2).put(refund).array());
		send(seller, Crypto.digest(refund));
		assertEquals(RESERVED, read(state()).mode());
		while (repo.getBlockRepository().getBlockchainHeight() < 26) BlockUtils.mintBlock(repo);
		assertEquals(EXPIRED, read(state()).mode());
		assertTrue(details().getBoolean("confirmed"));
		assertArrayEquals(new byte[32], read(state()).witness());
		assertSellerRefund();
	}

	@Test
	public void orphanedActivationRestoresUnfundedReservation() throws Exception {
		send(seller, selection);
		arm();
		BlockUtils.orphanLastBlock(repo);
		BlockUtils.orphanLastBlock(repo);
		assertEquals(RESERVED, read(state()).mode());
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		while (repo.getBlockRepository().getBlockchainHeight() < 26) BlockUtils.mintBlock(repo);
		assertEquals(EXPIRED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void oldOrdersRemainReadableWithoutChangingTheirRefundRule() throws Exception {
		var old = offer(seller.getAddress(), price, 50_000_000_000L, 24, false);
		escrow = AtUtils.doDeployAT(repo, seller, old, price + 10_000_000L).getATAccount();
		send(buyer, "q".repeat(600).getBytes(StandardCharsets.US_ASCII));
		send(seller, selection);
		assertEquals(2, details().getInt("market"));
		while (repo.getBlockRepository().getBlockchainHeight() < 26) BlockUtils.mintBlock(repo);
		assertEquals(LOCKED, read(state()).mode());
		send(buyer, refund);
		assertEquals(LOCKED, read(state()).mode());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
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
		int deadline = repo.getBlockRepository().getBlockchainHeight() + 480;
		var program = offer(seller.getAddress(), price, 50_000_000_000L, deadline);
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		authorizedRefund(deadline);
	}

	@Test
	public void highFeeRefundStillAccountsForAllFunds() throws Exception {
		BlockChain.getInstance().getCiyamAtSettings().feePerStep = originalFee;
		authorizedRefund(24);
	}

	@Test
	public void buyerCanRelayAnOrphanedRefundOnlyAfterExpiry() throws Exception {
		send(seller, selection);
		arm();
		send(buyer, refund);
		assertEquals(LOCKED, read(state()).mode());
		while (repo.getBlockRepository().getBlockchainHeight() < 24) BlockUtils.mintBlock(repo);
		send(buyer, claim);
		assertEquals(LOCKED, read(state()).mode());
		send(seller, refund);
		byte[] revealed = read(state()).witness();
		assertEquals(REFUNDED, read(state()).mode());
		BlockUtils.orphanLastBlock(repo);
		BlockUtils.orphanLastBlock(repo);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(LOCKED, read(state()).mode());
		send(buyer, revealed);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
	}

	private void authorizedRefund(int deadline) throws Exception {
		send(seller, selection);
		arm();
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
