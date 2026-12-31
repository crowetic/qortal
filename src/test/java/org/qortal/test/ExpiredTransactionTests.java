package org.qortal.test;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.controller.Controller;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.TransactionRepository;
import org.qortal.settings.Settings;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.utils.Amounts;
import org.qortal.utils.NTP;

import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.*;

/** Deleting unconfirmed transactions after their deadline. */
public class ExpiredTransactionTests extends Common {

	private static final long TWO_DAYS = 2 * 24 * 60 * 60 * 1000L;

	private byte[] signature;

	@Before
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();

		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			TransactionData transactionData = new PaymentTransactionData(TestTransaction.generateBase(alice), alice.getAddress(), Amounts.MULTIPLIER);
			TransactionUtils.signAndImportValid(repository, transactionData, alice);
			this.signature = transactionData.getSignature();
		}
	}

	@After
	public void afterTest() {
		NTP.setFixedOffset(Settings.getInstance().getTestNtpOffset());
	}

	@Test
	public void testExpiredTransactionIsDeleted() throws Exception {
		Controller.getInstance().deleteExpiredTransactions();
		assertTrue(isInRepository());

		NTP.setFixedOffset(TWO_DAYS);
		Controller.getInstance().deleteExpiredTransactions();
		assertFalse(isInRepository());
	}

	/** Old blocks can still confirm an expired transaction, e.g. when synchronizing after a longer break. */
	@Test(timeout = 30_000)
	public void testTransactionConfirmedInTheMeantimeIsKept() throws Exception {
		NTP.setFixedOffset(TWO_DAYS);

		ReentrantLock blockchainLock = Controller.getInstance().getBlockchainLock();
		blockchainLock.lock();
		try (final Repository repository = RepositoryManager.getRepository()) {
			TransactionRepository transactionRepository = repository.getTransactionRepository();
			transactionRepository.updateBlockHeight(this.signature, 2);
			transactionRepository.confirmTransaction(this.signature);

			Thread thread = new Thread(() -> Controller.getInstance().deleteExpiredTransactions());
			thread.start();
			thread.join(1000L);

			repository.saveChanges();
			thread.join();
		} finally {
			blockchainLock.unlock();
		}

		assertTrue(isInRepository());
	}

	private boolean isInRepository() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			return repository.getTransactionRepository().exists(this.signature);
		}
	}

}
