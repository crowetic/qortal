package org.qortal.test.arbitrary;

import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.ValidationResult;

import java.util.Collections;

import static org.junit.Assert.*;

public class ArbitraryServiceNumberTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testUnconfirmedTransactions() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			for (int service : new int[] { 0, Service.ARBITRARY_DATA.value, Short.MAX_VALUE })
				assertEquals("Service " + service, ValidationResult.OK, transaction(repository, service).isValidUnconfirmed());

			for (int service : new int[] { -1, Short.MAX_VALUE + 1 })
				assertEquals("Service " + service, ValidationResult.NOT_SUPPORTED, transaction(repository, service).isValidUnconfirmed());
		}
	}

	/** Transactions in blocks are checked with isValid() */
	@Test
	public void testTransactionsInBlocks() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			for (int service : new int[] { -1, Service.ARBITRARY_DATA.value, Short.MAX_VALUE + 1 })
				assertEquals("Service " + service, ValidationResult.OK, transaction(repository, service).isValid());
		}
	}

	private static Transaction transaction(Repository repository, int service) throws DataException {
		PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
		byte[] data = new byte[] { 1, 2, 3 };

		ArbitraryTransactionData transactionData = new ArbitraryTransactionData(TestTransaction.generateBase(alice), 5, service, 0, data.length,
				null, null, ArbitraryTransactionData.Method.PUT, null, ArbitraryTransactionData.Compression.NONE, data,
				ArbitraryTransactionData.DataType.RAW_DATA, null, Collections.emptyList());
		Transaction transaction = Transaction.fromData(repository, transactionData);
		transactionData.setFee(transaction.calcRecommendedFee());
		return transaction;
	}

}
