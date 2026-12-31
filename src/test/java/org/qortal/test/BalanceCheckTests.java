package org.qortal.test;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.qortal.block.BlockChain;
import java.util.Map;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.data.PaymentData;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.BuyNameTransactionData;
import org.qortal.data.transaction.DeployAtTransactionData;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.data.transaction.SellNameTransactionData;
import org.qortal.group.Group;
import org.qortal.payment.Payment;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.BuyNameTransaction;
import org.qortal.transaction.DeployAtTransaction;
import org.qortal.transaction.RegisterNameTransaction;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.utils.Amounts;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class BalanceCheckTests extends Common {

	private static final long FEE = Amounts.MULTIPLIER / 100;

	private static final String TOTALS = BlockChain.FeatureTrigger.paymentValidationHeight.name();
	private Map<String, Long> triggers;
	private Long original;

	@Before
	@SuppressWarnings("unchecked")
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();
		triggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		original = triggers.put(TOTALS, 0L);
	}

	@After
	public void restoreHeight() {
		if (triggers != null)
			triggers.put(TOTALS, original);
	}

	@Test
	public void testBeforeActivation() throws DataException {
		triggers.put(TOTALS, Long.MAX_VALUE);
		try (Repository repository = RepositoryManager.getRepository()) {
			assertTrue(new Payment(repository).canCoverAmountAndFee(0, Long.MAX_VALUE, 1));
		}
	}

	@Test
	public void testAmountPlusFeeTooLarge() throws DataException {
		assertEquals(ValidationResult.NO_BALANCE, this.validate(Long.MAX_VALUE));
	}

	@Test
	public void testSumOfAmountsTooLarge() throws DataException {
		assertEquals(ValidationResult.NO_BALANCE, this.validate(Long.MAX_VALUE / 2 + 1, Long.MAX_VALUE / 2 + 1));
	}

	@Test
	public void testNoBalance() throws DataException {
		assertEquals(ValidationResult.NO_BALANCE, this.validate(Amounts.MULTIPLIER));
	}

	@Test
	public void testDeployAtAmountPlusFeeTooLarge() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount creator = Common.generateRandomSeedAccount(repository);

			DeployAtTransactionData transactionData = new DeployAtTransactionData(this.generateBase(creator, FEE),
					"name", "description", "type", "tags", new byte[64], Long.MAX_VALUE, Asset.QORT);
			DeployAtTransaction.ensureATAddress(transactionData);
			DeployAtTransaction transaction = new DeployAtTransaction(repository, transactionData);

			assertEquals(ValidationResult.NO_BALANCE, transaction.isValid());
			assertEquals(ValidationResult.NO_BALANCE, transaction.isProcessable());
		}
	}

	@Test
	public void testBuyNamePricePlusFeeTooLarge() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount buyer = Common.generateRandomSeedAccount(repository);
			String name = "balance-check";
			long price = 5 * Amounts.MULTIPLIER;

			RegisterNameTransactionData registerData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "{}");
			registerData.setFee(new RegisterNameTransaction(null, null).getUnitFee(registerData.getTimestamp()));
			TransactionUtils.signAndMint(repository, registerData, alice);
			TransactionUtils.signAndMint(repository, new SellNameTransactionData(TestTransaction.generateBase(alice), name, price), alice);

			BuyNameTransactionData buyData = new BuyNameTransactionData(this.generateBase(buyer, Long.MAX_VALUE), name, price, alice.getAddress());
			assertEquals(ValidationResult.NO_BALANCE, new BuyNameTransaction(repository, buyData).isValid());
		}
	}

	@Test
	public void testIsEnough() throws DataException {
		try (Repository repository = RepositoryManager.getRepository()) {
			Payment payment = new Payment(repository);
			assertTrue(payment.canCoverAmountAndFee(10, 7, 3));
			assertFalse(payment.canCoverAmountAndFee(10, 8, 3));
			assertTrue(payment.canCoverAmountAndFee(Long.MAX_VALUE, Long.MAX_VALUE - 1, 1));
			assertFalse(payment.canCoverAmountAndFee(Long.MAX_VALUE, Long.MAX_VALUE, 1));
		}
	}

	private BaseTransactionData generateBase(PrivateKeyAccount account, long fee) {
		return new BaseTransactionData(System.currentTimeMillis(), Group.NO_GROUP, new byte[64], account.getPublicKey(), fee, null);
	}

	/** Validates QORT payments of these amounts from an account without a balance. Nothing is processed. */
	private ValidationResult validate(long... amounts) throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount sender = Common.generateRandomSeedAccount(repository);
			String recipient = Common.getTestAccount(repository, "bob").getAddress();

			PaymentData[] payments = Arrays.stream(amounts)
					.mapToObj(amount -> new PaymentData(recipient, Asset.QORT, amount))
					.toArray(PaymentData[]::new);

			List<PaymentData> paymentList = Collections.unmodifiableList(Arrays.asList(payments));
			return new Payment(repository).isValid(sender.getPublicKey(), paymentList, FEE);
		}
	}

}
