package org.qortal.test.block;

import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.Block;
import org.qortal.block.Block.ValidationResult;
import org.qortal.data.block.BlockData;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.utils.Amounts;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.Assert.assertEquals;

public class RepeatedTransactionTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testTransactionOnlyOnceInBlock() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			TransactionData first = payment(repository, bob, 1);
			TransactionData second = payment(repository, bob, 2);

			BlockData blockData = BlockUtils.mintBlock(repository).getBlockData();
			BlockUtils.orphanLastBlock(repository);

			assertEquals(ValidationResult.OK, validate(repository, blockData, first));
			assertEquals(ValidationResult.OK, validate(repository, blockData, first, second));
			assertEquals(ValidationResult.TRANSACTION_ALREADY_PROCESSED, validate(repository, blockData, first, first));
		}
	}

	private static ValidationResult validate(Repository repository, BlockData blockData, TransactionData... transactions) throws DataException {
		Block block = new Block(repository, new BlockData(blockData), Arrays.asList(transactions), Collections.emptyList());
		for (Transaction transaction : block.getTransactions())
			transaction.setInitialApprovalStatus();

		return block.isValid();
	}

	private static TransactionData payment(Repository repository, PrivateKeyAccount sender, long amount) throws DataException {
		TransactionData transactionData = new PaymentTransactionData(TestTransaction.generateBase(sender), sender.getAddress(), amount * Amounts.MULTIPLIER);
		Transaction.fromData(repository, transactionData).sign(sender);
		return transactionData;
	}

}
