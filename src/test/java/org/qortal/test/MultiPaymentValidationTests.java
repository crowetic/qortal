package org.qortal.test;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.data.PaymentData;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.MultiPaymentTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.AssetUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.MultiPaymentTransaction;
import org.qortal.utils.Amounts;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.qortal.transaction.Transaction.ValidationResult.*;

public class MultiPaymentValidationTests extends Common {
	private Repository repository;
	private PrivateKeyAccount sender;
	private BaseTransactionData base;
	private String bob;
	private String chloe;
	private Map<String, Long> triggers;
	private long originalHeight;
	private long originalTotalsHeight;
	private long nextHeight;
	private static final String TRIGGER = BlockChain.FeatureTrigger.multiPaymentBalanceHeight.name();
	private static final String TOTALS = BlockChain.FeatureTrigger.paymentValidationHeight.name();

	@Before
	@SuppressWarnings("unchecked")
	public void setUp() throws Exception {
		Common.useDefaultSettings();
		repository = RepositoryManager.getRepository();
		sender = Common.getTestAccount(repository, "alice");
		bob = Common.getTestAccount(repository, "bob").getAddress();
		chloe = Common.getTestAccount(repository, "chloe").getAddress();
		base = TestTransaction.generateBase(sender);
		triggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		originalHeight = triggers.get(TRIGGER);
		nextHeight = repository.getBlockRepository().getBlockchainHeight() + 1L;
		originalTotalsHeight = triggers.put(TOTALS, nextHeight);
	}

	@After
	public void tearDown() throws Exception {
		if (triggers != null) {
			triggers.put(TRIGGER, originalHeight);
			triggers.put(TOTALS, originalTotalsHeight);
		}
		if (repository != null)
			repository.close();
	}

	private MultiPaymentTransaction transaction(List<PaymentData> payments) {
		return new MultiPaymentTransaction(repository, new MultiPaymentTransactionData(base, payments));
	}

	private MultiPaymentTransaction pay(long first, long second) {
		return transaction(List.of(new PaymentData(bob, Asset.QORT, first), new PaymentData(chloe, Asset.QORT, second)));
	}

	@Test
	public void repeatedRecipientSurvivesMintOrphanAndRemint() throws Exception {
		triggers.put(TRIGGER, nextHeight);
		PrivateKeyAccount recipient = Common.generateRandomSeedAccount(repository);
		PrivateKeyAccount other = Common.generateRandomSeedAccount(repository);
		PaymentData payment = new PaymentData(recipient.getAddress(), Asset.QORT, Amounts.MULTIPLIER);
		MultiPaymentTransactionData data = new MultiPaymentTransactionData(base,
				List.of(payment, new PaymentData(other.getAddress(), Asset.QORT, 3 * Amounts.MULTIPLIER), payment));
		TransactionUtils.signAndMint(repository, data, sender);
		for (int round = 0; round < 2; round++) {
			if (round > 0)
				BlockUtils.mintBlock(repository);
			assertEquals(2 * Amounts.MULTIPLIER, recipient.getConfirmedBalance(Asset.QORT));
			assertEquals(3 * Amounts.MULTIPLIER, other.getConfirmedBalance(Asset.QORT));
			BlockUtils.orphanLastBlock(repository);
			assertEquals(0, recipient.getConfirmedBalance(Asset.QORT));
			assertEquals(0, other.getConfirmedBalance(Asset.QORT));
		}
	}

	@Test
	public void bothActivationsAreRequiredForMultiPayment() throws Exception {
		assertEquals(Long.MAX_VALUE, originalTotalsHeight);
		MultiPaymentTransaction payment = pay(Amounts.MULTIPLIER, Amounts.MULTIPLIER);
		assertEquals(NO_BALANCE, payment.isValid());
		triggers.put(TOTALS, originalTotalsHeight);
		assertEquals(NO_BALANCE, payment.isValid());
		triggers.put(TRIGGER, nextHeight);
		assertEquals(NO_BALANCE, payment.isValid());
		triggers.put(TOTALS, nextHeight);
		assertEquals(OK, payment.isValid());
	}

	@Test
	public void activationUsesCandidateHeightAndRevertsWithIt() throws Exception {
		MultiPaymentTransaction payment = pay(Amounts.MULTIPLIER, Amounts.MULTIPLIER);
		assertEquals(Long.MAX_VALUE, originalHeight);
		assertEquals(NO_BALANCE, payment.isValid());
		triggers.put(TRIGGER, nextHeight + 1);
		assertEquals(NO_BALANCE, payment.isValid());
		BlockUtils.mintBlock(repository);
		try {
			assertEquals(OK, payment.isValid());
			assertEquals(OK, payment.isProcessable());
		} finally {
			BlockUtils.orphanLastBlock(repository);
		}
		assertEquals(NO_BALANCE, payment.isValid());
	}

	@Test
	public void mixedAssetsUseSeparateBalances() throws Exception {
		triggers.put(TRIGGER, nextHeight);
		long qort = sender.getConfirmedBalance(Asset.QORT) - base.getFee();
		long asset = sender.getConfirmedBalance(AssetUtils.testAssetId);
		assertEquals(OK, transaction(List.of(new PaymentData(bob, Asset.QORT, qort),
				new PaymentData(chloe, AssetUtils.testAssetId, asset))).isValid());
		assertEquals(NO_BALANCE, transaction(List.of(new PaymentData(bob, Asset.QORT, 1L),
				new PaymentData(chloe, AssetUtils.testAssetId, asset + Amounts.MULTIPLIER))).isValid());
	}

	@Test
	public void combinedBalanceIncludesFeeExactlyOnce() throws Exception {
		triggers.put(TRIGGER, nextHeight);
		long balance = sender.getConfirmedBalance(Asset.QORT);
		long remaining = balance - base.getFee() - Amounts.MULTIPLIER;
		assertEquals(OK, pay(Amounts.MULTIPLIER, remaining).isValid());
		assertEquals(NO_BALANCE, pay(Amounts.MULTIPLIER, remaining + 1).isValid());
		assertEquals(balance, sender.getConfirmedBalance(Asset.QORT));
	}

	@Test
	public void paymentRulesStillApply() throws Exception {
		triggers.put(TRIGGER, nextHeight);
		assertEquals(INVALID_PAYMENTS_COUNT, transaction(List.of()).isValid());
		assertEquals(INVALID_PAYMENTS_COUNT, transaction(Collections.nCopies(401, new PaymentData(bob, Asset.QORT, 1L))).isValid());
		assertEquals(NEGATIVE_AMOUNT, pay(1, 0).isValid());
		assertEquals(INVALID_ADDRESS, transaction(List.of(new PaymentData("invalid", Asset.QORT, 1L))).isValid());
	}

	@Test
	public void totalsOutsideAmountRangeAreRejected() throws Exception {
		MultiPaymentTransaction payment = pay(Long.MAX_VALUE - base.getFee(), 1);
		assertEquals(NO_BALANCE, payment.isProcessable());
		triggers.put(TRIGGER, nextHeight);
		assertEquals(NO_BALANCE, payment.isValid());
		assertEquals(NO_BALANCE, payment.isProcessable());
	}
}
