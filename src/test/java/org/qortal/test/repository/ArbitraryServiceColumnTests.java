package org.qortal.test.repository;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryFactory;
import org.qortal.repository.hsqldb.HSQLDBRepositoryFactory;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Collections;

import static org.junit.Assert.*;

/** Service numbers in a database on disk, where values are stored in the size of their column. */
public class ArbitraryServiceColumnTests extends Common {

	private static final int SMALL_SERVICE = 100;
	private static final int LARGE_SERVICE = 40000;

	@Rule
	public TemporaryFolder folder = new TemporaryFolder();

	private String connectionUrl;

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
		this.connectionUrl = String.format(Common.testConnectionUrlDisk, this.folder.getRoot().getPath());
	}

	@Test
	public void testLargeServiceNumber() throws Exception {
		byte[] signature = save(LARGE_SERVICE);
		assertStored(LARGE_SERVICE, signature);
	}

	/** Database from before the column was changed */
	@Test
	public void testExistingRowsAreKept() throws Exception {
		checkExistingRows(55);
	}

	@Test
	public void testGroupBranchVersionCollision() throws Exception {
		checkExistingRows(56);
	}

	private void checkExistingRows(int version) throws Exception {
		byte[] smallSignature = save(SMALL_SERVICE);

		try (Connection connection = DriverManager.getConnection(this.connectionUrl); Statement statement = connection.createStatement()) {
			statement.execute("ALTER TABLE ArbitraryTransactions ALTER COLUMN service SET DATA TYPE SMALLINT");
			statement.execute("UPDATE DatabaseInfo SET version = " + version);
			statement.execute("SHUTDOWN");
		}

		assertStored(SMALL_SERVICE, smallSignature);
		byte[] largeSignature = save(LARGE_SERVICE);
		assertStored(LARGE_SERVICE, largeSignature);
	}

	/** Opens the database, saves a transaction, and closes it again. */
	private byte[] save(int service) throws DataException {
		RepositoryFactory repositoryFactory = new HSQLDBRepositoryFactory(this.connectionUrl);
		try (final Repository repository = repositoryFactory.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			byte[] data = new byte[] { 1, 2, 3 };

			ArbitraryTransactionData transactionData = new ArbitraryTransactionData(TestTransaction.generateBase(alice), 5, service, 0, data.length,
					null, null, ArbitraryTransactionData.Method.PUT, null, ArbitraryTransactionData.Compression.NONE, data,
					ArbitraryTransactionData.DataType.RAW_DATA, null, Collections.emptyList());
			transactionData.setReference(new byte[64]);
			Transaction transaction = Transaction.fromData(repository, transactionData);
			transaction.setInitialApprovalStatus();
			transaction.sign(alice);

			repository.getTransactionRepository().save(transactionData);
			repository.saveChanges();
			return transactionData.getSignature();
		} finally {
			repositoryFactory.close();
		}
	}

	private void assertStored(int service, byte[] signature) throws DataException {
		RepositoryFactory repositoryFactory = new HSQLDBRepositoryFactory(this.connectionUrl);
		try (final Repository repository = repositoryFactory.getRepository()) {
			TransactionData transactionData = repository.getTransactionRepository().fromSignature(signature);
			assertEquals(service, ((ArbitraryTransactionData) transactionData).getServiceInt());
			assertTrue(Transaction.fromData(repository, transactionData).isSignatureValid());
		} finally {
			repositoryFactory.close();
		}
	}

}
