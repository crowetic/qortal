package org.qortal.test.naming;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.Block;
import org.qortal.block.BlockChain;
import org.qortal.controller.Synchronizer;
import org.qortal.controller.TransactionImporter;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.data.transaction.SellNameTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UpdateNameTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.PaymentTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.utils.Amounts;
import org.qortal.utils.Base58;

import java.util.Collections;
import java.util.Map;

import static org.junit.Assert.*;

/** Names of an account without a primary name, and transactions that can't be checked. */
public class NoPrimaryNameTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testSellAndUpdateWithoutPrimaryName() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			BlockUtils.mintBlocks(repository, BlockChain.getInstance().getMultipleNamesPerAccountHeight());

			registerName(repository, alice, "first-name");
			assertEquals("Only name can be sold", ValidationResult.OK, sell(repository, alice, "first-name"));

			registerName(repository, alice, "second-name");
			assertEquals(ValidationResult.NOT_SUPPORTED, sell(repository, alice, "first-name"));
			assertEquals(ValidationResult.NOT_SUPPORTED, update(repository, alice, "first-name"));
			assertEquals(ValidationResult.OK, sell(repository, alice, "second-name"));
			assertEquals(ValidationResult.OK, update(repository, alice, "second-name"));

			alice.removePrimaryName();
			for (String name : new String[] { "first-name", "second-name" }) {
				assertEquals(ValidationResult.NOT_SUPPORTED, sell(repository, alice, name));
				assertEquals(ValidationResult.NOT_SUPPORTED, update(repository, alice, name));
			}
		}
	}

	@Test
	public void testBlockWithTransactionThatCannotBeChecked() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			TransactionData transactionData = payment(alice);
			TransactionUtils.signAndMint(repository, transactionData, alice);

			Block block = new Block(repository, repository.getBlockRepository().getLastBlock());
			assertEquals(1, block.getTransactions().size());
			BlockUtils.orphanLastBlock(repository);
			TransactionUtils.deleteUnconfirmedTransactions(repository);
			assertEquals(Block.ValidationResult.OK, MethodUtils.invokeMethod(block, true, "areTransactionsValid"));

			Transaction transaction = new PaymentTransaction(repository, transactionData) {
				@Override
				public ValidationResult isValid() {
					throw new IllegalStateException("Can't be checked");
				}
			};
			FieldUtils.writeField(block, "transactions", Collections.singletonList(transaction), true);
			// An exception rejects this attempt without permanently blaming the signed block.
			Object result = MethodUtils.invokeMethod(block, true, "areTransactionsValid");
			assertEquals(Block.ValidationResult.TRANSACTION_PROCESSING_FAILED, result);
			java.lang.reflect.Method cacheable = Synchronizer.class.getDeclaredMethod("isCoveredBySignature", Block.ValidationResult.class);
			cacheable.setAccessible(true);
			assertEquals(Boolean.FALSE, cacheable.invoke(null, result));
		}
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testQueueWithTransactionThatCannotBeChecked() throws Exception {
		TransactionImporter importer = TransactionImporter.getInstance();
		Map<TransactionData, Boolean> queue = (Map<TransactionData, Boolean>) FieldUtils.readField(importer, "incomingTransactions", true);
		Map<String, Long> doNotRequest = (Map<String, Long>) FieldUtils.readField(importer, "invalidUnconfirmedTransactions", true);

		TransactionData transactionData;
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			transactionData = payment(alice);
			Transaction.fromData(repository, transactionData).sign(alice);
		}
		FieldUtils.writeField(transactionData, "recipient", null, true);
		String signature58 = Base58.encode(transactionData.getSignature());

		queue.put(transactionData, Boolean.TRUE);
		try {
			MethodUtils.invokeMethod(importer, true, "importTransactionsInQueue");

			assertTrue("Transaction should be taken out of the queue", queue.isEmpty());
			assertTrue("Transaction shouldn't be requested again", doNotRequest.containsKey(signature58));
		} finally {
			queue.clear();
			doNotRequest.remove(signature58);
		}
	}

	private static TransactionData payment(PrivateKeyAccount sender) throws DataException {
		return new PaymentTransactionData(TestTransaction.generateBase(sender), sender.getAddress(), Amounts.MULTIPLIER);
	}

	private static void registerName(Repository repository, PrivateKeyAccount account, String name) throws DataException {
		TransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(account), name, "");
		transactionData.setFee(Transaction.fromData(repository, transactionData).calcRecommendedFee());
		TransactionUtils.signAndMint(repository, transactionData, account);
	}

	private static ValidationResult sell(Repository repository, PrivateKeyAccount account, String name) throws DataException {
		return Transaction.fromData(repository, new SellNameTransactionData(TestTransaction.generateBase(account), name, Amounts.MULTIPLIER)).isValid();
	}

	private static ValidationResult update(Repository repository, PrivateKeyAccount account, String name) throws DataException {
		return Transaction.fromData(repository, new UpdateNameTransactionData(TestTransaction.generateBase(account), name, "", "new data")).isValid();
	}

}
