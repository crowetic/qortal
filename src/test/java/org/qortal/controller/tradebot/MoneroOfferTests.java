package org.qortal.controller.tradebot;

import org.ciyam.at.MachineState;
import org.junit.*;
import org.qortal.account.Account;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.at.MoneroSharePreview;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.crypto.Qortal25519Extras;
import org.qortal.data.transaction.ATTransactionData;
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
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.Base58;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static org.junit.Assert.*;
import static org.qortal.controller.tradebot.MoneroTestnetAt.*;

public class MoneroOfferTests extends Common {
	private static final int DEADLINE = 24;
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
		openAccounts();
		var program = offer(seller.getAddress(), price, 50_000_000_000L, DEADLINE);
		assertNotNull(offerTerms(program, seller.getAddress()));
		assertNull(offerTerms(program, buyer.getAddress()));
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		assertEquals(1, repo.getATRepository().getATsByFunctionality(offerCodeHash(), true, 10, 0, false).size());
		selection = ByteBuffer.allocate(SELECT_SIZE).put(Arrays.copyOf(Base58.decode(buyer.getAddress()), 32))
				.put(Crypto.digest(claim)).put(Crypto.digest(refund)).put(Crypto.digest("joint".getBytes(StandardCharsets.US_ASCII))).array();
	}

	private void openAccounts() throws Exception {
		// Match the trading chain. The default fixture charges 10,000 times as much per step.
		var settings = BlockChain.getInstance().getCiyamAtSettings();
		originalFee = settings.feePerStep;
		settings.feePerStep = 1L;
		repo = RepositoryManager.getRepository();
		seller = Common.getTestAccount(repo, "bob");
		buyer = Common.getTestAccount(repo, "chloe");
	}

	private byte[] prepareBuyerMessages() throws Exception {
		// The default fixture still checks references against confirmed transactions.
		// Use the post-trigger rules for two pending messages from one account.
		close();
		Common.useSettings("test-settings-v2-disable-reference.json");
		openAccounts();
		return preparePair();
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
		sendTo(user, escrow, data);
	}

	private void sendTo(PrivateKeyAccount user, Account recipient, byte[] data) throws Exception {
		var base = new BaseTransactionData(System.currentTimeMillis(), Group.NO_GROUP, user.getLastReference(),
				user.getPublicKey(), null, null);
		var message = new MessageTransactionData(base, 4, 0, recipient.getAddress(), 0, null, data, false, false);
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
		var old = offer(seller.getAddress(), price, 50_000_000_000L, DEADLINE, false);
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
		authorizedRefund(DEADLINE);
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
		authorizedRefund(DEADLINE);
	}

	@Test
	public void buyerCanRelayAnOrphanedRefundOnlyAfterExpiry() throws Exception {
		send(seller, selection);
		arm();
		send(buyer, refund);
		assertEquals(LOCKED, read(state()).mode());
		while (repo.getBlockRepository().getBlockchainHeight() < DEADLINE) BlockUtils.mintBlock(repo);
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

	private void deploySleepingOffer() throws Exception {
		byte[] candidate = sleepingOffer(seller.getAddress(), price, 50_000_000_000L, DEADLINE);
		assertNull("Candidate must stay outside the advertised market", offerTerms(candidate, seller.getAddress()));
		escrow = AtUtils.doDeployAT(repo, seller, candidate, price + 10_000_000L).getATAccount();
		BlockUtils.mintBlock(repo); // Initialize and park on the first wait.
		assertEquals(OFFERING, read(state()).mode());
	}

	private boolean scheduled(Account account, int height) throws Exception {
		return repo.getATRepository().getATsForExecution(height).stream()
				.anyMatch(at -> account.getAddress().equals(at.getATAddress()));
	}

	private void idle(Account account, int blocks) throws Exception {
		var ats = repo.getATRepository();
		String address = account.getAddress();
		long balance = account.getConfirmedBalance(Asset.QORT);
		int head = ats.getLatestATState(address).getHeight();
		assertTrue(ats.fromATAddress(address).getIsSleeping());
		assertNotNull(ats.fromATAddress(address).getSleepUntilMessageTimestamp());
		for (int i = 0; i < blocks; ++i) {
			int next = repo.getBlockRepository().getBlockchainHeight() + 1;
			assertFalse("Idle AT scheduled at " + next, scheduled(account, next));
			BlockUtils.mintBlock(repo);
			assertNull("Unexpected idle receipt", ats.getATStateAtHeight(address, next));
		}
		assertEquals(head, (int) ats.getLatestATState(address).getHeight());
		assertEquals(balance, account.getConfirmedBalance(Asset.QORT));
	}

	@Test
	public void inactiveOfferSkipsBlocksAndWakesExactlyAtDeadlineEvenAfterOrphan() throws Exception {
		Account polling = escrow;
		deploySleepingOffer();
		int start = repo.getBlockRepository().getBlockchainHeight();
		assertTrue(DEADLINE - 1 - start > 0);
		idle(escrow, DEADLINE - 1 - start);
		for (int h = start + 1; h < DEADLINE; h++) {
			var control = repo.getATRepository().getATStateAtHeight(polling.getAddress(), h);
			assertNotNull(control);
			assertTrue("V3 polling control must have paid execution fees", control.getFees() > 0);
		}
		for (int pass = 0; pass < 2; pass++) {
			assertTrue(scheduled(escrow, DEADLINE));
			BlockUtils.mintBlock(repo);
			assertEquals(CANCELLED, read(state()).mode());
			assertSellerRefund();
			if (pass == 0) {
				BlockUtils.orphanLastBlock(repo);
				assertEquals(OFFERING, read(state()).mode());
				assertEquals(Integer.valueOf(DEADLINE), repo.getATRepository().fromATAddress(escrow.getAddress()).getSleepUntilHeight());
			}
		}
	}

	@Test
	public void sleepingOfferDrainsNoiseAndParksBetweenEachTradePhase() throws Exception {
		deploySleepingOffer();
		send(buyer, selection);
		assertEquals(OFFERING, read(state()).mode());
		idle(escrow, 1);
		send(seller, selection);
		assertEquals(RESERVED, read(state()).mode());
		assertArrayEquals(Arrays.copyOf(selection, 128), binding(state()));
		idle(escrow, 2);
		arm();
		idle(escrow, 2);
		send(seller, Crypto.digest(refund));
		assertEquals(READY, read(state()).mode());
		idle(escrow, 2);
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
	}

	@Test
	public void deadlineTakesPriorityWhenActivationAndTimerWakeTogether() throws Exception {
		deploySleepingOffer();
		send(seller, selection);
		assertEquals(RESERVED, read(state()).mode());
		idle(escrow, DEADLINE - 2 - repo.getBlockRepository().getBlockchainHeight());
		send(seller, activation()); // Included at H-1, first visible to the VM at H.
		assertEquals(DEADLINE, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(EXPIRED, read(state()).mode());
		assertSellerRefund();
	}

	private byte[] preparePair() throws Exception {
		new SecureRandom().nextBytes(claim);
		new SecureRandom().nextBytes(refund);
		return preparePair(claim, refund);
	}

	private byte[] preparePair(byte[] buyerShare, byte[] sellerShare) throws Exception {
		byte[] joint = Qortal25519Extras.aggregatePublicKeys(
				List.of(Crypto.toPublicKey(buyerShare), Crypto.toPublicKey(sellerShare)));
		assertNotNull(joint);
		byte[] candidate = pairedTrade(seller.getAddress(), buyer.getAddress(), Crypto.digest(claim),
				Crypto.digest(refund), joint, price, 50_000_000_000L, DEADLINE);
		assertNull(offerTerms(candidate, seller.getAddress()));
		assertFalse(isProgram(candidate, seller.getAddress()));
		escrow = AtUtils.doDeployAT(repo, seller, candidate, price + 10_000_000L).getATAccount();
		BlockUtils.mintBlock(repo);
		assertEquals(RESERVED, read(state()).mode());
		send(seller, ByteBuffer.allocate(33).put((byte) 3).put(joint).array());
		assertEquals(LOCKED, read(state()).mode());
		byte[] deposit = Crypto.digest(candidate); // Synthetic identifier, no XMR transfer
		return ByteBuffer.allocate(64).put(joint).put(deposit).array();
	}

	private void queueApproval(PrivateKeyAccount sender, byte[] approval, long timestamp) throws Exception {
		queueMessage(sender, approval, timestamp, sender.getLastReference());
	}

	private MessageTransactionData queueMessage(PrivateKeyAccount sender, byte[] payload, long timestamp,
			byte[] reference) throws Exception {
		var base = new BaseTransactionData(timestamp, Group.NO_GROUP, reference,
				sender.getPublicKey(), null, null);
		var message = new MessageTransactionData(base, 4, 0, escrow.getAddress(), 0, null, payload, false, false);
		message.setFee(new MessageTransaction(repo, message).calcRecommendedFee());
		TransactionUtils.signAndImportValid(repo, message, sender);
		return message;
	}

	private List<MessageTransactionData> lastEscrowMessages() throws Exception {
		var block = repo.getBlockRepository().getLastBlock();
		return repo.getBlockRepository().getTransactionsFromSignature(block.getSignature()).stream()
				.filter(MessageTransactionData.class::isInstance).map(MessageTransactionData.class::cast)
				.filter(m -> escrow.getAddress().equals(m.getRecipient())).toList();
	}

	private byte[] includeBuyerPair(byte[] approval) throws Exception {
		long now = System.currentTimeMillis();
		var vote = queueMessage(buyer, approval, now - 1, buyer.getLastReference());
		var reveal = queueMessage(buyer, claim, now, vote.getSignature());
		BlockUtils.mintBlock(repo);
		var messages = lastEscrowMessages();
		assertEquals(2, messages.size());
		assertArrayEquals(vote.getSignature(), messages.get(0).getSignature());
		assertArrayEquals(reveal.getSignature(), messages.get(1).getSignature());
		assertArrayEquals(vote.getSignature(), messages.get(1).getReference());
		assertEquals(READY, read(state()).mode());
		return messages.get(1).getData();
	}

	@Test
	public void pairedBuyerMessagesCanPayInOneExecutionAfterSellerStops() throws Exception {
		byte[] approval = prepareBuyerMessages();
		send(seller, approval);
		byte[] observed = includeBuyerPair(approval);
		BlockUtils.mintBlock(repo);
		assertEquals(PAID, read(state()).mode());
		assertArrayEquals(observed, read(state()).witness());
		assertArrayEquals(Arrays.copyOfRange(approval, 32, 64), read(state()).txid());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
	}

	@Test
	public void pairedClaimReferenceDoesNotRequireApprovalInclusion() throws Exception {
		byte[] approval = prepareBuyerMessages();
		send(seller, approval);
		long now = System.currentTimeMillis();
		var vote = queueMessage(buyer, approval, now - 1, buyer.getLastReference());
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		var reveal = queueMessage(buyer, claim, now, vote.getSignature());
		BlockUtils.mintBlock(repo);
		var messages = lastEscrowMessages();
		assertEquals(1, messages.size());
		assertArrayEquals(reveal.getSignature(), messages.get(0).getSignature());
		assertArrayEquals(vote.getSignature(), messages.get(0).getReference());
		BlockUtils.mintBlock(repo);
		assertEquals(READY, read(state()).mode());
		idle(escrow, DEADLINE - repo.getBlockRepository().getBlockchainHeight());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		assertArrayEquals(Arrays.copyOf(approval, 32), TestSpend.publicFromSeeds(refund, messages.get(0).getData()));
	}

	@Test
	public void pairedBuyerInterruptedAfterVoteNeedsWitnessEvenAfterExpiry() throws Exception {
		byte[] approval = prepareBuyerMessages();
		send(seller, approval);
		send(buyer, approval);
		idle(escrow, DEADLINE + 12 - repo.getBlockRepository().getBlockchainHeight());
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
		// Only possible if the buyer saved and supplied the witness to the relay.
		send(Common.getTestAccount(repo, "dilbert"), claim);
		assertEquals(PAID, read(state()).mode());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
	}

	@Test
	public void pairedBuyerMessagesTogetherBeforeExpiryCanDiscloseWithoutPayment() throws Exception {
		byte[] approval = prepareBuyerMessages();
		send(seller, approval);
		idle(escrow, DEADLINE - 2 - repo.getBlockRepository().getBlockchainHeight());
		byte[] observed = includeBuyerPair(approval);
		BlockUtils.mintBlock(repo);
		assertEquals(DEADLINE, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(READY, read(state()).mode());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		assertArrayEquals(Arrays.copyOf(approval, 32), TestSpend.publicFromSeeds(refund, observed));
	}

	private void approveTogether(PrivateKeyAccount first, PrivateKeyAccount second) throws Exception {
		byte[] approval = preparePair();
		long now = System.currentTimeMillis();
		queueApproval(first, approval, now - 1);
		queueApproval(second, approval.clone(), now);
		BlockUtils.mintBlock(repo);
		var messages = lastEscrowMessages();
		assertEquals(2, messages.size());
		assertArrayEquals(first.getPublicKey(), messages.get(0).getSenderPublicKey());
		assertArrayEquals(second.getPublicKey(), messages.get(1).getSenderPublicKey());
		assertEquals(LOCKED, read(state()).mode());
		BlockUtils.mintBlock(repo);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		assertArrayEquals(Arrays.copyOfRange(approval, 32, 64), read(state()).txid());
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
	}

	// Synthetic wallet-side preflight. Compare the entire expected creation and
	// the two ordered public keys with the independently computed joint key.
	private boolean matchesShareTerms(byte[] creation, byte[] buyerKey, byte[] sellerKey, byte[] joint) throws Exception {
		if (buyerKey.length != 32 || sellerKey.length != 32 || Arrays.equals(buyerKey, sellerKey)
				|| !org.bouncycastle.math.ec.rfc8032.Ed25519.validatePublicKeyFull(buyerKey, 0)
				|| !org.bouncycastle.math.ec.rfc8032.Ed25519.validatePublicKeyFull(sellerKey, 0)
				|| joint.length != 32 || !org.bouncycastle.math.ec.rfc8032.Ed25519.validatePublicKeyFull(joint, 0))
			return false;
		return Arrays.equals(joint, Qortal25519Extras.aggregatePublicKeys(List.of(buyerKey, sellerKey)))
				&& Arrays.equals(creation, pairedTrade(seller.getAddress(), buyer.getAddress(), buyerKey, sellerKey,
						joint, price, 50_000_000_000L, DEADLINE));
	}

	private void previewDirectShare(boolean sale) throws Exception {
		var random = new SecureRandom();
		random.nextBytes(claim);
		random.nextBytes(refund);
		byte[] buyerKey = Crypto.toPublicKey(claim), sellerKey = Crypto.toPublicKey(refund);
		byte[] joint = Qortal25519Extras.aggregatePublicKeys(List.of(buyerKey, sellerKey));
		assertNotNull(joint);
		byte[] creation = pairedTrade(seller.getAddress(), buyer.getAddress(), buyerKey, sellerKey,
				joint, price, 50_000_000_000L, DEADLINE);
		assertTrue(matchesShareTerms(creation, buyerKey, sellerKey, joint));
		assertFalse(matchesShareTerms(creation, sellerKey, buyerKey, joint));
		assertFalse(matchesShareTerms(creation, buyerKey, sellerKey, buyerKey));
		assertFalse(matchesShareTerms(creation, buyerKey, buyerKey, joint));
		assertFalse(matchesShareTerms(creation, new byte[32], sellerKey, joint));
		byte[] unrelated = Crypto.toPublicKey(Crypto.digest(claim));
		byte[] substituted = pairedTrade(seller.getAddress(), buyer.getAddress(), unrelated, sellerKey,
				joint, price, 50_000_000_000L, DEADLINE);
		assertFalse(matchesShareTerms(substituted, unrelated, sellerKey, joint));

		// Ordinary test-chain execution up to the witness. The deployed fixture
		// still compares hashes. Only the unsaved preview interprets the keys.
		escrow = AtUtils.doDeployAT(repo, seller, creation, price + 10_000_000L).getATAccount();
		BlockUtils.mintBlock(repo);
		assertEquals(RESERVED, read(state()).mode());
		send(seller, ByteBuffer.allocate(33).put((byte) 3).put(joint).array());
		assertEquals(LOCKED, read(state()).mode());
		byte[] deposit = Crypto.digest(creation);
		byte[] approval = ByteBuffer.allocate(64).put(joint).put(deposit).array();
		send(seller, approval);
		if (sale)
			send(buyer, approval);
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		int pending = sale ? CLAIM_COMMITTED : READY;
		assertEquals(pending, read(state()).mode());
		byte[] correct = sale ? claim : refund;
		var relay = Common.getTestAccount(repo, "dilbert");
		for (byte[] seed : List.of(Crypto.digest(correct), sale ? refund : claim, correct)) {
			queueApproval(relay, seed, System.currentTimeMillis());
			BlockUtils.mintBlock(repo);
			var result = MoneroSharePreview.run(repo, escrow.getAddress());
			var terminal = read(result.state());
			assertArrayEquals(deposit, terminal.txid());
			if (!Arrays.equals(seed, correct)) {
				assertEquals(pending, terminal.mode());
				assertTrue(result.payments().isEmpty());
			} else {
				assertEquals(sale ? PAID : REFUNDED, terminal.mode());
				assertArrayEquals(seed, terminal.witness());
				assertArrayEquals(joint, TestSpend.publicFromSeeds(sale ? refund : claim, terminal.witness()));
				long buyerPaid = 0, sellerPaid = 0;
				for (var payment : result.payments()) {
					assertEquals(escrow.getAddress(), payment.getATAddress());
					assertEquals(Asset.QORT, payment.getAssetId().longValue());
					if (buyer.getAddress().equals(payment.getRecipient()))
						buyerPaid += payment.getAmount();
					else {
						assertEquals(seller.getAddress(), payment.getRecipient());
						sellerPaid += payment.getAmount();
					}
				}
				assertEquals(sale ? price : 0L, buyerPaid);
				assertTrue(sellerPaid > 0 && result.fees() > 0);
				assertEquals(escrow.getConfirmedBalance(Asset.QORT), buyerPaid + sellerPaid + result.fees());
			}
			BlockUtils.mintBlock(repo);
			assertEquals(pending, read(state()).mode());
			assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
		}
	}

	@Test
	public void previewRequiresBuyersActualShareToPayQort() throws Exception {
		previewDirectShare(true);
	}

	@Test
	public void previewRequiresSellersActualShareToRefundQort() throws Exception {
		previewDirectShare(false);
	}

	@Rule
	public org.junit.rules.TemporaryFolder releaseFolders = new org.junit.rules.TemporaryFolder();

	private MoneroReleaseStore publisher(java.nio.file.Path directory, byte[] approval) {
		return new MoneroReleaseStore(directory, escrow.getAddress(), seller.getAddress(),
				buyer.getAddress(), price, approval);
	}

	// Capture a fixture value only. The test explicitly supplies the authority
	// that would have to select one of two competing trade decisions.
	private BlockChain.Checkpoint checkpoint(int height) throws Exception {
		var point = new BlockChain.Checkpoint();
		point.height = height;
		point.signature = Base58.encode(repo.getBlockRepository().fromHeight(height).getSignature());
		return point;
	}

	@Test
	public void explicitTradeDecisionRejectsOppositeOutcomeAtSameTipHeight() throws Exception {
		var random = new SecureRandom();
		byte[] buyerShare = new byte[32], sellerShare = new byte[32];
		for (byte[] value : List.of(buyerShare, sellerShare, claim, refund))
			random.nextBytes(value);
		byte[] approval = preparePair(buyerShare, sellerShare);
		var blocks = repo.getBlockRepository();
		int lock = repo.getATRepository().getLatestATState(escrow.getAddress()).getHeight();
		assertEquals(LOCKED, read(state()).mode());
		var entry = checkpoint(lock);
		var beforeLock = checkpoint(lock - 1);
		assertFalse(MoneroReleaseStore.covers(repo, null, lock));
		assertFalse(MoneroReleaseStore.covers(repo, beforeLock, lock));
		assertTrue(MoneroReleaseStore.covers(repo, entry, lock));

		var first = publisher(releaseFolders.newFolder().toPath(), approval);
		var second = publisher(releaseFolders.newFolder().toPath(), approval);
		byte[] sale = seal(seller.getPublicKey(), buyerShare);
		byte[] cancel = seal(buyer.getPublicKey(), sellerShare);
		first.stage(true, sale);
		second.stage(false, cancel);
		send(seller, approval);
		int ready = blocks.getBlockchainHeight();
		send(buyer, approval);
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		int paid = blocks.getBlockchainHeight();
		int commonHeight = DEADLINE + 16;
		BlockUtils.mintBlocks(repo, commonHeight - paid);
		var tip = checkpoint(commonHeight);
		String id = escrow.getAddress(), terms = HexFormat.of().formatHex(approval);
		var salePoint = new MoneroReleaseStore.Decision(id, terms, true, price, paid, tip.height, tip.signature);
		var early = checkpoint(paid - 1);
		assertNull(first.releaseWithDecision(repo, true, lock, entry, null));
		assertNull(first.releaseWithDecision(repo, true, lock, entry,
				new MoneroReleaseStore.Decision(id, terms, true, price, paid, early.height, early.signature)));
		assertNull(first.releaseWithDecision(repo, true, lock, entry,
				new MoneroReleaseStore.Decision(id, terms, false, price, paid, tip.height, tip.signature)));
		assertNull(first.releaseWithDecision(repo, true, lock, entry,
				new MoneroReleaseStore.Decision(id, terms, true, price, paid, tip.height, early.signature)));
		for (int index : new int[] { 0, 32 }) {
			byte[] other = approval.clone();
			other[index] ^= 1;
			assertNull(first.releaseWithDecision(repo, true, lock, entry,
					new MoneroReleaseStore.Decision(id, HexFormat.of().formatHex(other), true, price,
							paid, tip.height, tip.signature)));
		}
		assertNull(first.releaseWithDecision(repo, true, lock, entry,
				new MoneroReleaseStore.Decision(id + "x", terms, true, price, paid, tip.height, tip.signature)));
		assertNull(first.releaseWithDecision(repo, true, lock, entry,
				new MoneroReleaseStore.Decision(id, terms, true, price + 1, paid, tip.height, tip.signature)));
		assertNull(first.releaseWithDecision(repo, true, lock, entry,
				new MoneroReleaseStore.Decision(id, terms, true, price, paid - 1, tip.height, tip.signature)));
		assertNull(first.releaseWithDecision(repo, true, lock, beforeLock, salePoint));
		assertArrayEquals(sale, first.releaseWithDecision(repo, true, lock, entry, salePoint));

		BlockUtils.orphanBlocks(repo, commonHeight - ready);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(READY, read(state()).mode());
		assertFalse(MoneroReleaseStore.covers(repo, tip, paid));
		idle(escrow, DEADLINE - ready);
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		BlockUtils.mintBlocks(repo, commonHeight - blocks.getBlockchainHeight());
		var refundTip = checkpoint(commonHeight);
		assertEquals(tip.height, refundTip.height);
		int refunded = repo.getATRepository().getLatestATState(id).getHeight();
		var refundPoint = new MoneroReleaseStore.Decision(id, terms, false, price, refunded,
				refundTip.height, refundTip.signature);
		assertTrue(MoneroReleaseStore.covers(repo, entry, lock));
		assertNull(second.releaseWithDecision(repo, false, lock, entry, salePoint));
		// Independent local choices still authorize opposite packets.
		assertArrayEquals(cancel, second.releaseWithDecision(repo, false, lock, entry, refundPoint));
	}

	@Test
	public void independentPublishersCanReleaseOppositePacketsAcrossReversal() throws Exception {
		var random = new SecureRandom();
		byte[] buyerShare = new byte[32], sellerShare = new byte[32];
		for (byte[] value : List.of(buyerShare, sellerShare, claim, refund))
			random.nextBytes(value);
		byte[] approval = preparePair(buyerShare, sellerShare);
		var buyerNode = releaseFolders.newFolder().toPath();
		var sellerNode = releaseFolders.newFolder().toPath();
		var sharedControl = releaseFolders.newFolder().toPath();
		byte[] sale = seal(seller.getPublicKey(), buyerShare);
		byte[] cancel = seal(buyer.getPublicKey(), sellerShare);
		publisher(buyerNode, approval).stage(true, sale);
		publisher(sellerNode, approval).stage(false, cancel);
		// Only the comparison fixture sees both packets.
		publisher(sharedControl, approval).stage(true, sale);
		publisher(sharedControl, approval).stage(false, cancel);
		send(seller, approval);
		int ready = repo.getBlockRepository().getBlockchainHeight();
		assertNull(publisher(buyerNode, approval).release(repo, true));
		send(buyer, approval);
		send(buyer, claim);
		BlockUtils.mintBlocks(repo, 11);
		assertNull(publisher(buyerNode, approval).release(repo, true));
		BlockUtils.mintBlock(repo);
		assertNull(publisher(sellerNode, approval).release(repo, false));
		assertNull(publisher(sellerNode, approval).release(repo, true));
		byte[] wrong = approval.clone();
		wrong[63] ^= 1;
		assertNull(publisher(buyerNode, wrong).release(repo, true));
		// An incomplete record must not authorize first delivery or a retry.
		var damaged = releaseFolders.newFolder().toPath();
		publisher(damaged, approval).stage(true, sale);
		java.nio.file.Files.write(damaged.resolve("sale"), new byte[8]);
		assertNull(publisher(damaged, approval).release(repo, true));
		var interrupted = releaseFolders.newFolder().toPath();
		publisher(interrupted, approval).stage(true, sale);
		java.nio.file.Files.write(interrupted.resolve("released"), new byte[8]);
		assertNull(publisher(interrupted, approval).release(repo, true));
		assertArrayEquals(sale, publisher(sharedControl, approval).release(repo, true));
		byte[] delivered = publisher(buyerNode, approval).release(repo, true);
		assertArrayEquals(sale, delivered);
		assertArrayEquals(delivered, publisher(buyerNode, approval).release(repo, true));

		BlockUtils.orphanBlocks(repo, repo.getBlockRepository().getBlockchainHeight() - ready);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(READY, read(state()).mode());
		assertNull(publisher(buyerNode, approval).release(repo, true));
		idle(escrow, DEADLINE - ready);
		send(seller, refund);
		assertSellerRefund();
		BlockUtils.mintBlocks(repo, 12);
		assertNull(publisher(sharedControl, approval).release(repo, false));
		byte[] returned = publisher(sellerNode, approval).release(repo, false);
		assertArrayEquals(cancel, returned);
		byte[] joint = Arrays.copyOf(approval, 32);
		assertArrayEquals(joint, TestSpend.publicFromSeeds(sellerShare, unseal(seller, delivered)));
		assertArrayEquals(joint, TestSpend.publicFromSeeds(buyerShare, unseal(buyer, returned)));
	}

	// Local wallet experiment only. The AT gets disposable authorization tokens.
	// The counterparty holds ciphertext, while the sender alone retains its opening key.
	private byte[] releaseAfterPayment(boolean sale, byte[] approval, byte[] openingKey) throws Exception {
		if (!MoneroReleaseStore.maturePayment(repo, escrow.getAddress(), seller.getAddress(),
				buyer.getAddress(), price, approval, sale))
			return null;
		return openingKey.clone();
	}

	private void delayedWalletRelease(boolean sale) throws Exception {
		var random = new SecureRandom();
		byte[] buyerShare = new byte[32], sellerShare = new byte[32], key = new byte[32];
		for (byte[] value : List.of(buyerShare, sellerShare, key, claim, refund))
			random.nextBytes(value);
		byte[] approval = preparePair(buyerShare, sellerShare);
		byte[] joint = Arrays.copyOf(approval, 32);
		var reader = sale ? seller : buyer;
		byte[] packet = seal(reader.getPublicKey(), sale ? buyerShare : sellerShare, key);
		send(seller, approval);
		int readyHeight = repo.getBlockRepository().getBlockchainHeight();
		assertNull(releaseAfterPayment(sale, approval, key));
		if (sale)
			send(buyer, approval);
		else
			idle(escrow, DEADLINE - readyHeight);
		send(sale ? buyer : seller, sale ? claim : refund);
		assertEquals(sale ? PAID : REFUNDED, read(state()).mode());
		if (!sale)
			assertSellerRefund();
		assertNull(releaseAfterPayment(sale, approval, key));
		BlockUtils.mintBlocks(repo, 11);
		assertNull(releaseAfterPayment(sale, approval, key));

		// Drop the payout while retaining the authorization message. Re-read the
		// current chain before any disclosure, then remint the payment.
		BlockUtils.orphanBlocks(repo, 12);
		assertEquals(sale ? CLAIM_COMMITTED : READY, read(state()).mode());
		assertNull(releaseAfterPayment(sale, approval, key));
		BlockUtils.mintBlocks(repo, 13);
		assertEquals(sale ? PAID : REFUNDED, read(state()).mode());
		assertNull(releaseAfterPayment(!sale, approval, key));
		for (int offset : new int[] { 0, 32 }) {
			byte[] mismatch = approval.clone();
			mismatch[offset] ^= 1;
			assertNull(releaseAfterPayment(sale, mismatch, key));
		}

		// If the sender stops here, even a mature receipt supplies no opening key.
		byte[] witness = read(state()).witness();
		assertThrows(AEADBadTagException.class, () -> unseal(reader, packet));
		assertThrows(AEADBadTagException.class, () -> unseal(reader, packet, witness));
		byte[] delivered = releaseAfterPayment(sale, approval, key);
		assertArrayEquals(key, delivered);
		assertArrayEquals(joint, TestSpend.publicFromSeeds(sale ? sellerShare : buyerShare,
				unseal(reader, packet, delivered)));

		if (sale) {
			// Rewind through the buyer approval after delivery. The old packet
			// stays usable even after a fresh chain read denies another release.
			BlockUtils.orphanBlocks(repo, repo.getBlockRepository().getBlockchainHeight() - readyHeight);
			TransactionUtils.deleteUnconfirmedTransactions(repo);
			assertEquals(READY, read(state()).mode());
			idle(escrow, DEADLINE - readyHeight);
			send(seller, refund);
			assertEquals(REFUNDED, read(state()).mode());
			assertSellerRefund();
			BlockUtils.mintBlocks(repo, 12);
			assertNull(releaseAfterPayment(true, approval, key));
			assertArrayEquals(joint, TestSpend.publicFromSeeds(sellerShare, unseal(seller, packet, delivered)));
		}
	}

	@Test
	public void walletSaleReleaseSurvivesReversalAfterTwelveBlocks() throws Exception {
		delayedWalletRelease(true);
	}

	@Test
	public void walletRefundReleaseRequiresSellerAfterMatureRefund() throws Exception {
		delayedWalletRelease(false);
	}

	// Keep the two AT witnesses independent of both synthetic wallet shares.
	// These tests grant correct packet preparation and local storage before approval.
	private void exerciseOutcomePackets(boolean sale) throws Exception {
		var random = new SecureRandom();
		byte[] buyerShare = new byte[32], sellerShare = new byte[32];
		random.nextBytes(buyerShare);
		random.nextBytes(sellerShare);
		random.nextBytes(claim);
		random.nextBytes(refund);
		byte[] approval = preparePair(buyerShare, sellerShare);
		byte[] joint = Arrays.copyOf(approval, 32);
		byte[] forSeller = seal(seller.getPublicKey(), buyerShare, claim);
		byte[] forBuyer = seal(buyer.getPublicKey(), sellerShare, refund);
		assertThrows(AEADBadTagException.class, () -> unseal(seller, forSeller));
		assertThrows(AEADBadTagException.class, () -> unseal(buyer, forBuyer));
		assertThrows(AEADBadTagException.class, () -> unseal(seller, forSeller, Crypto.digest(claim)));
		assertThrows(AEADBadTagException.class, () -> unseal(buyer, forBuyer, Crypto.digest(refund)));

		send(seller, approval);
		assertEquals(READY, read(state()).mode());
		if (sale) {
			send(buyer, approval);
			assertEquals(CLAIM_COMMITTED, read(state()).mode());
		}
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		assertEquals(sale ? CLAIM_COMMITTED : READY, read(state()).mode());
		send(sale ? buyer : seller, sale ? claim : refund);
		assertEquals(sale ? PAID : REFUNDED, read(state()).mode());
		byte[] token = read(state()).witness();
		assertArrayEquals(sale ? claim : refund, token);
		assertFalse(Arrays.equals(buyerShare, token));
		assertFalse(Arrays.equals(sellerShare, token));
		var outsider = Common.getTestAccount(repo, "dilbert");
		assertThrows(AEADBadTagException.class, () -> unseal(outsider, sale ? forSeller : forBuyer, token));
		if (sale) {
			assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
					repo.getBlockRepository().getBlockchainHeight()));
			assertArrayEquals(joint, TestSpend.publicFromSeeds(sellerShare, unseal(seller, forSeller, token)));
			assertThrows(AEADBadTagException.class, () -> unseal(buyer, forBuyer, token));
		} else {
			assertSellerRefund();
			assertArrayEquals(joint, TestSpend.publicFromSeeds(buyerShare, unseal(buyer, forBuyer, token)));
			assertThrows(AEADBadTagException.class, () -> unseal(seller, forSeller, token));
		}
	}

	@Test
	public void pairedClaimTokenOpensOnlySellerPacket() throws Exception {
		exerciseOutcomePackets(true);
	}

	@Test
	public void pairedRefundTokenOpensOnlyBuyerPacket() throws Exception {
		exerciseOutcomePackets(false);
	}

	@Test
	public void pairedClaimCanPayDespiteWrongEncryptedShare() throws Exception {
		var random = new SecureRandom();
		byte[] buyerShare = new byte[32], sellerShare = new byte[32];
		random.nextBytes(buyerShare);
		random.nextBytes(sellerShare);
		random.nextBytes(claim);
		random.nextBytes(refund);
		byte[] approval = preparePair(buyerShare, sellerShare);
		byte[] wrong = seal(seller.getPublicKey(), Crypto.digest(buyerShare), claim);
		send(buyer, approval);
		send(seller, approval);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
		byte[] received = unseal(seller, wrong, read(state()).witness());
		assertFalse(Arrays.equals(Arrays.copyOf(approval, 32), TestSpend.publicFromSeeds(sellerShare, received)));
	}

	@Test
	public void pairedBuyerFirstCanFinishAfterSellerStops() throws Exception {
		approveTogether(buyer, seller);
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		assertArrayEquals(claim, read(state()).witness());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
	}

	@Test
	public void pairedSellerFirstCanRelayClaimAfterPayoutRollback() throws Exception {
		approveTogether(seller, buyer);
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		byte[] observed = read(state()).witness();
		BlockUtils.orphanBlocks(repo, 2);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		send(Common.getTestAccount(repo, "dilbert"), observed);
		assertEquals(PAID, read(state()).mode());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
	}

	@Test
	public void pairedRollbackOfBothApprovalsCanReopenRefundAfterDisclosure() throws Exception {
		approveTogether(buyer, seller);
		byte[] joint = Arrays.copyOfRange(binding(state()), 96, 128);
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		byte[] observed = read(state()).witness();
		// Remove both the claim and the block containing the two approvals.
		BlockUtils.orphanBlocks(repo, 4);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(LOCKED, read(state()).mode());
		idle(escrow, DEADLINE - repo.getBlockRepository().getBlockchainHeight());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		// Negative control. A rollback cannot erase what the seller observed.
		assertArrayEquals(joint, TestSpend.publicFromSeeds(refund, observed));
	}

	@Test
	public void pairedSingleApprovalNeedsMatchingCounterpartyBeforeExpiry() throws Exception {
		byte[] approval = preparePair();
		send(Common.getTestAccount(repo, "dilbert"), approval);
		assertEquals(LOCKED, read(state()).mode());
		send(buyer, approval);
		assertEquals(BUYER_READY, read(state()).mode());
		send(buyer, approval);
		byte[] wrong = approval.clone();
		wrong[0] ^= 1;
		send(seller, wrong);
		wrong = approval.clone();
		wrong[63] ^= 1;
		send(seller, wrong);
		assertEquals(BUYER_READY, read(state()).mode());
		assertArrayEquals(Arrays.copyOfRange(approval, 32, 64), read(state()).txid());
		idle(escrow, DEADLINE - 2 - repo.getBlockRepository().getBlockchainHeight());
		send(seller, approval);
		assertEquals(DEADLINE, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(BUYER_READY, read(state()).mode());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void pairedSellerAloneCanRefundIfBuyerStops() throws Exception {
		byte[] approval = preparePair();
		send(seller, approval);
		assertEquals(READY, read(state()).mode());
		idle(escrow, DEADLINE - repo.getBlockRepository().getBlockchainHeight());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertArrayEquals(refund, read(state()).witness());
		assertSellerRefund();
	}

	@Test
	public void pairedSilenceAfterBothApprovalsStillBlocksRefund() throws Exception {
		approveTogether(seller, buyer);
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		// Negative control only. This rejected message still exposes the seller share.
		send(seller, refund);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
	}

	private byte[] prepareClaimIntent() throws Exception {
		byte[] program = claimIntentOffer(seller.getAddress(), price, 50_000_000_000L, DEADLINE);
		assertNull(offerTerms(program, seller.getAddress()));
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		BlockUtils.mintBlock(repo);
		bindTestShares();
		assertArrayEquals(Arrays.copyOf(selection, 128), binding(state()));
		byte[] deposit = Crypto.digest(selection); // Synthetic public identifier
		send(seller, deposit);
		assertEquals(READY, read(state()).mode());
		assertArrayEquals(deposit, read(state()).txid());
		return deposit;
	}

	@Test
	public void directClaimCannotSkipBuyerAcceptance() throws Exception {
		prepareClaimIntent();
		// This intentionally discloses a synthetic secret. A wallet must never do this.
		send(buyer, claim);
		assertEquals(READY, read(state()).mode());
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
	}

	@Test
	public void buyerAcceptanceKeepsClaimOpenPastExpiryAndAllowsRelay() throws Exception {
		byte[] deposit = prepareClaimIntent();
		send(seller, deposit);
		assertEquals(READY, read(state()).mode());
		byte[] wrong = deposit.clone();
		wrong[31] ^= 1;
		send(buyer, wrong);
		assertEquals(READY, read(state()).mode());
		idle(escrow, DEADLINE - 3 - repo.getBlockRepository().getBlockchainHeight());
		send(buyer, deposit);
		assertEquals(DEADLINE - 1, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		assertArrayEquals(deposit, read(state()).txid());
		idle(escrow, 12);
		send(seller, new byte[32]);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
		send(Common.getTestAccount(repo, "dilbert"), claim);
		assertEquals(PAID, read(state()).mode());
		assertArrayEquals(claim, read(state()).witness());
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
	}

	@Test
	public void committedBuyerSilenceBlocksEvenAValidRefund() throws Exception {
		byte[] deposit = prepareClaimIntent();
		send(buyer, deposit);
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		// Synthetic negative control only. Publishing this would give the buyer
		// the seller's spend share even though the AT cannot refund the seller.
		send(seller, refund);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		idle(escrow, 12);
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
		assertFalse(repo.getATRepository().fromATAddress(escrow.getAddress()).getIsFinished());
	}

	@Test
	public void acceptanceProcessedAtExpiryLeavesRefundAvailable() throws Exception {
		byte[] deposit = prepareClaimIntent();
		idle(escrow, DEADLINE - 2 - repo.getBlockRepository().getBlockchainHeight());
		send(buyer, deposit);
		assertEquals(DEADLINE, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(READY, read(state()).mode());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void orphaningAcceptanceReopensRefundBeforeDisclosure() throws Exception {
		byte[] deposit = prepareClaimIntent();
		send(buyer, deposit);
		assertEquals(CLAIM_COMMITTED, read(state()).mode());
		BlockUtils.orphanBlocks(repo, 2);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(READY, read(state()).mode());
		idle(escrow, DEADLINE - repo.getBlockRepository().getBlockchainHeight());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void sleepingActivationSurvivesDeadlineUntilRefundWitnessArrives() throws Exception {
		deploySleepingOffer();
		send(seller, selection);
		arm();
		idle(escrow, DEADLINE + 1 - repo.getBlockRepository().getBlockchainHeight());
		assertEquals(LOCKED, read(state()).mode());
		send(buyer, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
	}

	@Test
	public void independentObserverCanRelayOrphanedSleepingRefundFromSavedMessage() throws Exception {
		deploySleepingOffer();
		send(seller, selection);
		arm();
		idle(escrow, DEADLINE + 2 - repo.getBlockRepository().getBlockchainHeight());
		int fork = repo.getBlockRepository().getBlockchainHeight();
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		String address = escrow.getAddress();
		var messages = repo.getMessageRepository().getMessagesByParticipants(seller.getPublicKey(), address, 64, 0, true)
				.stream().filter(m -> m.getBlockHeight() != null && m.getBlockHeight() > fork
						&& Arrays.equals(m.getData(), refund)).toList();
		assertEquals(1, messages.size());
		byte[] saved = TransactionTransformer.toBytes(messages.get(0));

		BlockUtils.mintBlocks(repo, 12);
		BlockUtils.orphanBlocks(repo, repo.getBlockRepository().getBlockchainHeight() - fork);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		var original = (MessageTransactionData) TransactionTransformer.fromBytes(saved);
		assertFalse(repo.getTransactionRepository().exists(original.getSignature()));
		assertEquals(LOCKED, read(state()).mode());
		idle(escrow, 2);
		var observer = Common.getTestAccount(repo, "dilbert");
		send(observer, new byte[32]);
		assertEquals(LOCKED, read(state()).mode());

		// The observer signs its own message using only the previously disclosed payload.
		assertTrue(new MessageTransaction(repo, original).isSignatureValid());
		assertArrayEquals(seller.getPublicKey(), original.getSenderPublicKey());
		assertEquals(address, original.getRecipient());
		assertArrayEquals(Arrays.copyOfRange(binding(state()), 64, 96), Crypto.digest(original.getData()));
		send(observer, original.getData());
		assertFalse(repo.getTransactionRepository().exists(original.getSignature()));
		assertEquals(REFUNDED, read(state()).mode());
		assertArrayEquals(original.getData(), read(state()).witness());
		assertSellerRefund();
	}

	@Test
	public void sleepingRelayIgnoresEarlyTrafficAndWakesTheSleepingEscrow() throws Exception {
		deploySleepingOffer();
		bindTestShares();
		Account relay = deployRelay(refund);
		BlockUtils.mintBlock(repo);
		idle(relay, 1);
		sendTo(buyer, relay, new byte[1]);
		idle(relay, 2);
		assertEquals(LOCKED, read(state()).mode());
		checkRelay(relay, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
	}

	// A commitment to a transition is public data. Test it as an additional
	// decryption input, not as a certificate that the block is final.
	private byte[] transition(byte[] parent, byte[] before, int height, byte[] after) throws Exception {
		byte[] code = repo.getATRepository().fromATAddress(escrow.getAddress()).getCodeHash();
		return Crypto.digest(ByteBuffer.allocate(32 * 4 + 4).put(Crypto.digest(parent))
				.put(code).put(before).putInt(height).put(after).array());
	}

	@Test
	public void transitionDigestCanBeReplayedBeforeExpiryBlockExists() throws Exception {
		deploySleepingOffer();
		send(seller, selection);
		idle(escrow, DEADLINE - 1 - repo.getBlockRepository().getBlockchainHeight());
		assertEquals(RESERVED, read(state()).mode());
		var tip = repo.getBlockRepository().getLastBlock();
		byte[] before = Crypto.digest(state());
		// Execute the candidate twice from public parent data, without minting
		// or saving either result. Give the sender an ideal preview at H-1.
		byte[] expected = previewExpiry(tip.getTimestamp() + 1);
		byte[] token = transition(tip.getSignature(), before, DEADLINE, expected);
		byte[] envelope = seal(buyer.getPublicKey(), refund, token);
		byte[] predicted = previewExpiry(tip.getTimestamp() + 60_000);
		byte[] early = transition(tip.getSignature(), before, DEADLINE, predicted);
		assertArrayEquals(refund, unseal(buyer, envelope, early));
		assertEquals(DEADLINE - 1, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(RESERVED, read(state()).mode());
		assertNull(repo.getATRepository().getATStateAtHeight(escrow.getAddress(), DEADLINE));
		BlockUtils.mintBlock(repo);
		assertEquals(EXPIRED, read(state()).mode());
		assertArrayEquals(expected, Crypto.digest(state()));
		assertSellerRefund();
	}

	private byte[] previewExpiry(long timestamp) throws Exception {
		var preview = new org.qortal.at.AT(repo, repo.getATRepository().fromATAddress(escrow.getAddress()));
		preview.run(DEADLINE, timestamp);
		var result = preview.getATStateData();
		assertEquals(EXPIRED, read(result.getStateData()).mode());
		return result.getStateHash();
	}

	@Test
	public void blockSpecificDecryptionInputSurvivesLossOfItsPayout() throws Exception {
		deploySleepingOffer();
		bindTestShares();
		send(seller, Crypto.digest(refund));
		assertEquals(READY, read(state()).mode());
		byte[] before = Crypto.digest(state());
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		var payout = repo.getBlockRepository().getLastBlock();
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(), payout.getHeight()));
		byte[] receipt = transition(payout.getReference(), before, payout.getHeight(), Crypto.digest(state()));
		byte[] token = blockToken(receipt, payout.getSignature());

		// Deliberately grant the sender the actual signed block. This isolates
		// rollback safety and does not solve how to encrypt before funding.
		byte[] payload = new byte[32];
		new SecureRandom().nextBytes(payload);
		byte[] envelope = seal(seller.getPublicKey(), payload, token);
		BlockUtils.orphanBlocks(repo, 2);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(READY, read(state()).mode());
		idle(escrow, DEADLINE - repo.getBlockRepository().getBlockchainHeight());
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		var replacement = repo.getBlockRepository().fromHeight(payout.getHeight());
		// Old signature rules can give two empty blocks with different
		// parents the same signature. Compare the actual transition records.
		assertFalse(Arrays.equals(payout.getReference(), replacement.getReference()));
		assertNull(repo.getATRepository().getATStateAtHeight(escrow.getAddress(), payout.getHeight()));
		var returned = repo.getBlockRepository().getLastBlock();
		byte[] refundReceipt = transition(returned.getReference(), before, returned.getHeight(), Crypto.digest(state()));
		byte[] refundToken = blockToken(refundReceipt, returned.getSignature());
		assertThrows(AEADBadTagException.class, () -> unseal(seller, envelope, refundToken));
		assertArrayEquals(payload, unseal(seller, envelope, blockToken(receipt, payout.getSignature())));
	}

	private static byte[] blockToken(byte[] receipt, byte[] signature) {
		return Crypto.digest(ByteBuffer.allocate(receipt.length + signature.length).put(receipt).put(signature).array());
	}

	// Model Hub's disposable spend shares. The fixture uses a synthetic address
	// commitment and does not create a Monero deposit or a signed XMR spend.
	private byte[] bindTestShares() throws Exception {
		new SecureRandom().nextBytes(refund);
		return bindTestShares(refund);
	}

	private byte[] bindTestShares(byte[] sellerSpendSeed) throws Exception {
		new SecureRandom().nextBytes(claim);
		byte[] joint = Qortal25519Extras.aggregatePublicKeys(
				List.of(Crypto.toPublicKey(claim), Crypto.toPublicKey(sellerSpendSeed)));
		assertNotNull(joint);
		ByteBuffer.wrap(selection).position(32).put(Crypto.digest(claim)).put(Crypto.digest(refund))
				.put(Crypto.digest(joint));
		send(seller, selection);
		arm();
		return joint;
	}

	private Account deployRelay(byte[] message, byte[]... attachments) throws Exception {
		return AtUtils.doDeployAT(repo, seller, MoneroRefundRelay.create(escrow.getAddress(), DEADLINE, message, attachments),
				10_000_000L).getATAccount();
	}

	private byte[] publicData(Account relay) throws Exception {
		byte[] snapshot = repo.getATRepository().getLatestATState(relay.getAddress()).getStateData();
		return MachineState.extractDataBytes(snapshot);
	}

	private void checkRelay(Account relay, byte[] expected) throws Exception {
		assertTrue(repo.getBlockRepository().getBlockchainHeight() < DEADLINE);
		while (repo.getBlockRepository().getBlockchainHeight() < DEADLINE) {
			assertFalse(repo.getATRepository().fromATAddress(relay.getAddress()).getIsFinished());
			BlockUtils.mintBlock(repo);
			var block = repo.getBlockRepository().getLastBlock();
			var messages = repo.getBlockRepository().getTransactionsFromSignature(block.getSignature()).stream()
					.filter(ATTransactionData.class::isInstance).map(ATTransactionData.class::cast)
					.filter(tx -> relay.getAddress().equals(tx.getATAddress()) && tx.getMessage() != null).toList();
			if (block.getHeight() < DEADLINE) {
				assertTrue(messages.isEmpty());
			} else {
				assertEquals(1, messages.size());
				assertEquals(escrow.getAddress(), messages.getFirst().getRecipient());
				assertArrayEquals(expected, messages.getFirst().getMessage());
			}
		}
		assertTrue(repo.getATRepository().fromATAddress(relay.getAddress()).getIsFinished());
		BlockUtils.mintBlock(repo);
	}

	@Test
	public void timedRelayDelaysMessageButExposesSpendShareImmediately() throws Exception {
		byte[] joint = bindTestShares();
		Account relay = deployRelay(refund);
		assertEquals(LOCKED, read(state()).mode());
		byte[] observed = Arrays.copyOf(publicData(relay), 32);
		assertArrayEquals(refund, observed);
		assertArrayEquals(joint, TestSpend.publicFromSeeds(claim, observed));
		checkRelay(relay, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertArrayEquals(observed, read(state()).witness());
		assertSellerRefund();
	}

	@Test
	public void timedCommitmentAloneLeavesActivatedEscrowLocked() throws Exception {
		bindTestShares();
		byte[] commitment = Crypto.digest(refund);
		Account relay = deployRelay(commitment);
		checkRelay(relay, commitment);
		assertEquals(LOCKED, read(state()).mode());
		assertTrue(escrow.getConfirmedBalance(Asset.QORT) >= price);
		assertFalse(repo.getATRepository().fromATAddress(escrow.getAddress()).getIsFinished());
	}

	private byte[] releaseInput(byte[] token, byte[] context) {
		return Crypto.digest(ByteBuffer.allocate(64).put(token).put(context).array());
	}

	private void exerciseLinkedSettlement(boolean sale) throws Exception {
		var random = new SecureRandom();
		byte[] context = new byte[32], buyerShare = new byte[32], sellerShare = new byte[32];
		for (byte[] value : List.of(context, buyerShare, sellerShare, claim, refund))
			random.nextBytes(value);
		byte[] joint = Qortal25519Extras.aggregatePublicKeys(
				List.of(Crypto.toPublicKey(buyerShare), Crypto.toPublicKey(sellerShare)));
		assertNotNull(joint);
		byte[] program = linkedTrade(seller.getAddress(), buyer.getAddress(), Crypto.digest(claim),
				Crypto.digest(refund), joint, price, 50_000_000_000L, DEADLINE);
		assertNull(offerTerms(program, seller.getAddress()));
		assertFalse(isProgram(program, seller.getAddress()));
		escrow = AtUtils.doDeployAT(repo, seller, program, price + 10_000_000L).getATAccount();
		String id = escrow.getAddress();
		byte[] companion = MoneroSettlementRelay.create(id, seller.getAddress(), buyer.getAddress(),
				Crypto.digest(claim), Crypto.digest(refund), context);
		Account relay = AtUtils.doDeployAT(repo, seller, companion, 10_000_000L).getATAccount();
		BlockUtils.mintBlock(repo);
		assertEquals(RESERVED, read(state()).mode());
		byte[] target = Arrays.copyOf(Base58.decode(relay.getAddress()), 32);
		send(seller, ByteBuffer.allocate(33).put((byte) 3).put(joint).array());
		assertEquals(RESERVED, read(state()).mode());
		send(seller, ByteBuffer.allocate(65).put((byte) 3).put(joint).put(target).array());
		assertEquals(LOCKED, read(state()).mode());
		assertArrayEquals(target, linkedDestination(state()));
		assertArrayEquals(context, MoneroSettlementRelay.context(publicData(relay)));

		byte[] token = sale ? claim : refund;
		var recipient = sale ? seller : buyer;
		byte[] share = sale ? buyerShare : sellerShare;
		byte[] packet = seal(recipient.getPublicKey(), share, releaseInput(token, context));
		assertThrows(AEADBadTagException.class, () -> unseal(recipient, packet, context));
		assertThrows(AEADBadTagException.class, () -> unseal(recipient, packet, token));

		// A correct token from a different sender cannot trigger the relay.
		// Orphan this deliberately revealing control before exercising settlement.
		sendTo(buyer, relay, token);
		var ats = repo.getATRepository();
		var blocks = repo.getBlockRepository();
		assertFalse(ats.fromATAddress(relay.getAddress()).getIsFinished());
		assertTrue(exchangeMessages(relay, blocks.getBlockchainHeight()).isEmpty());
		BlockUtils.orphanBlocks(repo, 2);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		byte[] approval = ByteBuffer.allocate(64).put(joint).put(Crypto.digest(program)).array();
		send(seller, approval);
		if (sale)
			send(buyer, approval);
		else
			idle(escrow, DEADLINE - blocks.getBlockchainHeight());
		assertEquals(sale ? CLAIM_COMMITTED : READY, read(state()).mode());
		idle(relay, 2);
		queueApproval(sale ? buyer : seller, token, System.currentTimeMillis());
		BlockUtils.mintBlock(repo);
		int inputHeight = blocks.getBlockchainHeight();
		assertFalse(ats.fromATAddress(id).getIsFinished());
		assertTrue(exchangeMessages(escrow, inputHeight).isEmpty());
		assertTrue(exchangeMessages(relay, inputHeight).isEmpty());

		// Use the public incoming message and relay state, without running either AT.
		var block = blocks.getLastBlock();
		var inputs = blocks.getTransactionsFromSignature(block.getSignature()).stream()
				.filter(MessageTransactionData.class::isInstance).map(MessageTransactionData.class::cast)
				.filter(m -> id.equals(m.getRecipient())).toList();
		assertEquals(1, inputs.size());
		byte[] early = releaseInput(inputs.getFirst().getData(), MoneroSettlementRelay.context(publicData(relay)));
		assertArrayEquals(share, unseal(recipient, packet, early));

		BlockUtils.mintBlock(repo);
		int payout = blocks.getBlockchainHeight();
		assertTrue(ats.fromATAddress(id).getIsFinished());
		assertEquals(sale ? PAID : REFUNDED, read(state()).mode());
		if (sale)
			assertEquals(price, paidToAddress(repo, id, buyer.getAddress(), payout));
		else
			assertSellerRefund();
		var signals = exchangeMessages(escrow, payout);
		assertEquals(1, signals.size());
		assertEquals(relay.getAddress(), signals.getFirst().getRecipient());
		assertArrayEquals(token, signals.getFirst().getMessage());
		assertFalse(ats.fromATAddress(relay.getAddress()).getIsFinished());
		assertTrue(exchangeMessages(relay, payout).isEmpty());

		BlockUtils.mintBlock(repo);
		assertTrue(ats.fromATAddress(relay.getAddress()).getIsFinished());
		var output = exchangeMessages(relay, payout + 1);
		assertEquals(1, output.size());
		assertEquals(recipient.getAddress(), output.getFirst().getRecipient());
		byte[] released = output.getFirst().getMessage();
		assertArrayEquals(early, released);
		assertArrayEquals(joint, TestSpend.publicFromSeeds(sale ? sellerShare : buyerShare,
				unseal(recipient, packet, released)));

		BlockUtils.orphanBlocks(repo, 3);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertFalse(ats.fromATAddress(id).getIsFinished());
		assertFalse(ats.fromATAddress(relay.getAddress()).getIsFinished());
		assertEquals(sale ? CLAIM_COMMITTED : READY, read(state()).mode());
		idle(relay, 3);
		assertArrayEquals(share, unseal(recipient, packet, released));
	}

	@Test
	public void linkedSaleNotifiesSellerAfterPayoutButInputIsPublicEarlier() throws Exception {
		exerciseLinkedSettlement(true);
	}

	@Test
	public void linkedRefundNotifiesBuyerAfterPayoutButInputIsPublicEarlier() throws Exception {
		exerciseLinkedSettlement(false);
	}

	private Account deployExchange() throws Exception {
		byte[] program = MoneroEnvelopeExchange.create(seller.getAddress(), buyer.getAddress());
		return AtUtils.doDeployAT(repo, seller, program, 10_000_000L).getATAccount();
	}

	private List<ATTransactionData> exchangeMessages(Account exchange, int height) throws Exception {
		var block = repo.getBlockRepository().fromHeight(height);
		return repo.getBlockRepository().getTransactionsFromSignature(block.getSignature()).stream()
				.filter(ATTransactionData.class::isInstance).map(ATTransactionData.class::cast)
				.filter(tx -> exchange.getAddress().equals(tx.getATAddress()) && tx.getMessage() != null).toList();
	}

	private byte[] delivered(List<ATTransactionData> messages, Account recipient) {
		var packet = ByteBuffer.allocate(MoneroEnvelopeExchange.LENGTH);
		for (var message : messages) {
			if (recipient.getAddress().equals(message.getRecipient())) {
				assertEquals(32, message.getMessage().length);
				packet.put(message.getMessage());
			}
		}
		assertFalse(packet.hasRemaining());
		return packet.array();
	}

	@Test
	public void sameBlockDeliveryCannotDelayAccessToFirstEncryptedShare() throws Exception {
		byte[] joint = bindTestShares();
		Account exchange = deployExchange();
		var blocks = repo.getBlockRepository();
		int deployed = blocks.getBlockchainHeight();
		byte[] forBuyer = seal(buyer.getPublicKey(), refund);
		byte[] forSeller = seal(seller.getPublicKey(), claim);
		var base = new BaseTransactionData(System.currentTimeMillis(), Group.NO_GROUP,
				seller.getLastReference(), seller.getPublicKey(), null, null);
		var submission = new MessageTransactionData(base, 4, 0, exchange.getAddress(), 0, null, forBuyer, false, false);
		submission.setFee(new MessageTransaction(repo, submission).calcRecommendedFee());
		TransactionUtils.signAndImportValid(repo, submission, seller);
		var pending = repo.getTransactionRepository().getUnconfirmedTransactions().stream()
				.filter(MessageTransactionData.class::isInstance).map(MessageTransactionData.class::cast)
				.filter(m -> exchange.getAddress().equals(m.getRecipient())).toList();
		assertEquals(1, pending.size());
		assertEquals(deployed, blocks.getBlockchainHeight());
		assertArrayEquals(refund, unseal(buyer, pending.getFirst().getData()));
		BlockUtils.mintBlocks(repo, 2);

		// The buyer can stop here. No buyer packet or outgoing AT message is needed.
		byte[] early = MoneroEnvelopeExchange.forBuyer(publicData(exchange));
		assertArrayEquals(forBuyer, early);
		assertArrayEquals(joint, TestSpend.publicFromSeeds(claim, unseal(buyer, early)));
		var outsider = Common.getTestAccount(repo, "dilbert");
		assertThrows(AEADBadTagException.class, () -> unseal(outsider, early));
		sendTo(outsider, exchange, new byte[96]);
		sendTo(buyer, exchange, new byte[32]);
		sendTo(seller, exchange, new byte[96]);
		assertArrayEquals(early, MoneroEnvelopeExchange.forBuyer(publicData(exchange)));
		assertFalse(repo.getATRepository().fromATAddress(exchange.getAddress()).getIsFinished());

		sendTo(buyer, exchange, forSeller);
		int released = blocks.getBlockchainHeight();
		for (int h = deployed; h < released; h++)
			assertTrue(exchangeMessages(exchange, h).isEmpty());
		var messages = exchangeMessages(exchange, released);
		assertEquals(6, messages.size());
		assertArrayEquals(forBuyer, delivered(messages, buyer));
		assertArrayEquals(forSeller, delivered(messages, seller));
		assertArrayEquals(joint, TestSpend.publicFromSeeds(refund, unseal(seller, delivered(messages, seller))));
		assertTrue(repo.getATRepository().fromATAddress(exchange.getAddress()).getIsFinished());

		// Remove the second input and the output block. Neither party forgets delivered data.
		BlockUtils.orphanBlocks(repo, 2);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertFalse(repo.getATRepository().fromATAddress(exchange.getAddress()).getIsFinished());
		assertArrayEquals(early, MoneroEnvelopeExchange.forBuyer(publicData(exchange)));
		assertArrayEquals(claim, unseal(seller, delivered(messages, seller)));
		assertEquals(LOCKED, read(state()).mode());
	}

	@Test
	public void sameBlockDeliveryDoesNotValidateEncryptedContents() throws Exception {
		bindTestShares();
		Account exchange = deployExchange();
		byte[] unrelated = Crypto.digest(refund);
		sendTo(buyer, exchange, seal(seller.getPublicKey(), claim));
		sendTo(seller, exchange, seal(buyer.getPublicKey(), unrelated));
		var messages = exchangeMessages(exchange, repo.getBlockRepository().getBlockchainHeight());
		assertEquals(6, messages.size());
		byte[] sellerReceived = unseal(seller, delivered(messages, seller));
		byte[] buyerReceived = unseal(buyer, delivered(messages, buyer));
		byte[] commitments = binding(state());
		assertArrayEquals(Arrays.copyOfRange(commitments, 32, 64), Crypto.digest(sellerReceived));
		assertArrayEquals(unrelated, buyerReceived);
		assertFalse(Arrays.equals(Arrays.copyOfRange(commitments, 64, 96), Crypto.digest(buyerReceived)));
		assertEquals(LOCKED, read(state()).mode());
	}

	@Test
	public void accountEncryptionRestrictsReadersButBothRecipientsCanOpenBeforeRelease() throws Exception {
		byte[] joint = bindTestShares();
		// Each party independently wraps its own disposable seed for the other.
		byte[] forBuyer = seal(buyer.getPublicKey(), refund);
		byte[] forSeller = seal(seller.getPublicKey(), claim);
		byte[] commitment = Crypto.digest(refund);
		Account relay = deployRelay(commitment, forBuyer, forSeller);

		// Use only the publicly readable AT data and each reader's local keys.
		var data = ByteBuffer.wrap(publicData(relay)).position(MoneroRefundRelay.ATTACHMENT_OFFSET);
		byte[] first = new byte[forBuyer.length], second = new byte[forSeller.length];
		data.get(first).get(second);
		var outsider = Common.getTestAccount(repo, "alice");
		assertThrows(AEADBadTagException.class, () -> unseal(outsider, first));
		assertThrows(AEADBadTagException.class, () -> unseal(outsider, second));
		assertThrows(AEADBadTagException.class, () -> unseal(seller, first));
		assertThrows(AEADBadTagException.class, () -> unseal(buyer, second));
		assertEquals(LOCKED, read(state()).mode());
		assertFalse(repo.getATRepository().fromATAddress(relay.getAddress()).getIsFinished());
		assertArrayEquals(joint, TestSpend.publicFromSeeds(claim, unseal(buyer, first)));
		assertArrayEquals(joint, TestSpend.publicFromSeeds(refund, unseal(seller, second)));
		checkRelay(relay, commitment);
		assertEquals(LOCKED, read(state()).mode());
	}

	@Test
	public void accountPlusRefundSecretStillRequiresAnOnlinePublisher() throws Exception {
		// Experimental semantics. V3 checks the hash of an independent release
		// token here. Current Hub expects the witness itself to be the spend seed.
		byte[] sellerSeed = new byte[32];
		new SecureRandom().nextBytes(sellerSeed);
		new SecureRandom().nextBytes(refund);
		byte[] joint = bindTestShares(sellerSeed);
		byte[] commitment = Crypto.digest(refund);
		byte[] encrypted = seal(buyer.getPublicKey(), sellerSeed, refund);
		Account relay = deployRelay(commitment, encrypted);
		byte[] copy = Arrays.copyOfRange(publicData(relay), MoneroRefundRelay.ATTACHMENT_OFFSET,
				MoneroRefundRelay.ATTACHMENT_OFFSET + encrypted.length);
		assertThrows(AEADBadTagException.class, () -> unseal(buyer, copy));
		checkRelay(relay, commitment);
		assertEquals(LOCKED, read(state()).mode());
		assertThrows(AEADBadTagException.class, () -> unseal(buyer, copy, commitment));

		// The missing input becomes useful as soon as the seller discloses it.
		// Waiting for confirmation is voluntary for the recipient.
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		byte[] released = read(state()).witness();
		var outsider = Common.getTestAccount(repo, "alice");
		assertThrows(AEADBadTagException.class, () -> unseal(outsider, copy, released));
		assertArrayEquals(joint, TestSpend.publicFromSeeds(claim, unseal(buyer, copy, released)));
		assertSellerRefund();
	}

	// Test fixture only. Each envelope contains a fresh public key, a 12-byte
	// nonce, ciphertext and tag, then four bytes of AT word alignment.
	private byte[] seal(byte[] recipient, byte[] seed, byte... token) throws Exception {
		byte[] ephemeral = new byte[32], nonce = new byte[12];
		var random = new SecureRandom();
		random.nextBytes(ephemeral);
		random.nextBytes(nonce);
		byte[] shared = Crypto.getSharedSecret(ephemeral, recipient);
		byte[] encrypted = cipher(Cipher.ENCRYPT_MODE, shared, nonce, token).doFinal(seed);
		return ByteBuffer.allocate(96).put(Crypto.toPublicKey(ephemeral)).put(nonce).put(encrypted).array();
	}

	private byte[] unseal(PrivateKeyAccount reader, byte[] envelope, byte... token) throws Exception {
		byte[] sender = new byte[32], nonce = new byte[12], ciphertext = new byte[48];
		ByteBuffer.wrap(envelope).get(sender).get(nonce).get(ciphertext);
		return cipher(Cipher.DECRYPT_MODE, reader.getSharedSecret(sender), nonce, token).doFinal(ciphertext);
	}

	private Cipher cipher(int mode, byte[] shared, byte[] nonce, byte[] token) throws Exception {
		var cipher = Cipher.getInstance("AES/GCM/NoPadding");
		byte[] key = Crypto.digest(ByteBuffer.allocate(shared.length + token.length).put(shared).put(token).array());
		cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
		cipher.updateAAD(Base58.decode(escrow.getAddress()));
		return cipher;
	}

	@Test
	public void orphanedPayoutCannotRevokeDisclosedClaimShare() throws Exception {
		byte[] joint = bindTestShares();
		send(seller, Crypto.digest(refund)); // Synthetic funding authorization
		assertEquals(READY, read(state()).mode());
		send(buyer, claim);
		assertEquals(PAID, read(state()).mode());
		byte[] observed = read(state()).witness();
		assertEquals(price, paidToAddress(repo, escrow.getAddress(), buyer.getAddress(),
				repo.getBlockRepository().getBlockchainHeight()));
		BlockUtils.orphanBlocks(repo, 2);
		TransactionUtils.deleteUnconfirmedTransactions(repo);
		assertEquals(READY, read(state()).mode());
		while (repo.getBlockRepository().getBlockchainHeight() < DEADLINE) BlockUtils.mintBlock(repo);
		send(seller, refund);
		assertEquals(REFUNDED, read(state()).mode());
		assertSellerRefund();
		assertArrayEquals(joint, TestSpend.publicFromSeeds(refund, observed));
	}

	private static class TestSpend extends Qortal25519Extras {
		// Same scalar addition as Hub unlock(). Only use synthetic seeds.
		static byte[] publicFromSeeds(byte[] first, byte[] second) {
			var a = new BigInteger(1, org.bouncycastle.util.Arrays.reverse(toX25519PrivateKey(first)));
			var b = new BigInteger(1, org.bouncycastle.util.Arrays.reverse(toX25519PrivateKey(second)));
			byte[] sum = org.bouncycastle.util.Arrays.reverse(a.add(b).toByteArray());
			byte[] point = new byte[32];
			scalarMultBaseEncoded(reduceScalar(Arrays.copyOf(sum, 64)), point, 0);
			return point;
		}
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
