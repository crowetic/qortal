package org.qortal.test;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.BlockChain;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.TransactionRepository;
import org.qortal.repository.hsqldb.HSQLDBDatabaseUpdates;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.utils.Amounts;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;

import static org.junit.Assert.*;

/** Last references of accounts after their transactions were undone. */
public class UndoneReferenceTests extends Common {

	private Map<String, Long> featureTriggers;
	private Long disableReferenceTimestamp;

	@Before
	@SuppressWarnings("unchecked")
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();

		// Transactions can have any reference
		this.featureTriggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		this.disableReferenceTimestamp = this.featureTriggers.put("disableReferenceTimestamp", 0L);
	}

	@After
	public void afterTest() {
		this.featureTriggers.put("disableReferenceTimestamp", this.disableReferenceTimestamp);
	}

	@Test
	public void testUndoneTransactions() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount newAccount = Common.generateRandomSeedAccount(repository);
			int height = repository.getBlockRepository().getBlockchainHeight();
			byte[] alicesReference = alice.getLastReference();

			TransactionData firstPayment = payment(alice, newAccount, 10, alicesReference);
			TransactionUtils.signAndMint(repository, firstPayment, alice);

			// Two in the same block
			TransactionUtils.signAndImportValid(repository, payment(newAccount, alice, 1, new byte[64]), newAccount);
			TransactionData lastPayment = payment(newAccount, alice, 2, new byte[64]);
			TransactionUtils.signAndMint(repository, lastPayment, newAccount);
			assertNotNull(repository.getTransactionRepository().getPreviousReference(lastPayment.getSignature()));

			BlockUtils.orphanLastBlock(repository);
			assertArrayEquals(firstPayment.getSignature(), newAccount.getLastReference());
			assertNull(repository.getTransactionRepository().getPreviousReference(lastPayment.getSignature()));

			BlockUtils.orphanToBlock(repository, height);
			assertNull(newAccount.getLastReference());
			assertArrayEquals(alicesReference, alice.getLastReference());
		}
	}

	@Test
	public void testSavedReferences() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			TransactionRepository transactionRepository = repository.getTransactionRepository();
			byte[] signature = new byte[] { 1 };
			assertNull("Not saved", transactionRepository.getPreviousReference(signature));

			transactionRepository.savePreviousReference(signature, null);
			assertEquals("No last reference", 0, transactionRepository.getPreviousReference(signature).length);

			transactionRepository.savePreviousReference(signature, new byte[] { 2 });
			assertArrayEquals(new byte[] { 2 }, transactionRepository.getPreviousReference(signature));
			repository.discardChanges();
		}
	}

	@Test
	public void testDatabaseUpdate() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:hsqldb:mem:references-" + System.nanoTime(), "SA", "");
				Statement statement = connection.createStatement()) {
			statement.execute("CREATE TABLE DatabaseInfo (version INT)");
			statement.execute("INSERT INTO DatabaseInfo VALUES (56)");
			statement.execute("CREATE TABLE TradeBotStates (acct_name VARCHAR(40))");
			statement.execute("CREATE TABLE Accounts (account VARCHAR(36) PRIMARY KEY, reference VARBINARY(64))");
			statement.execute("CREATE TABLE Transactions (signature VARBINARY(64) PRIMARY KEY, block_height INT)");
			statement.execute("CREATE TABLE TransactionParticipants (signature VARBINARY(64), participant VARCHAR(36))");

			statement.execute("INSERT INTO Transactions VALUES (X'01', 10), (X'02', NULL)");
			statement.execute("INSERT INTO TransactionParticipants VALUES (X'01', 'active')");
			statement.execute("INSERT INTO Accounts VALUES ('confirmed', X'01'), ('unconfirmed', X'02'), ('unknown', X'03'), ('active', X'03'), ('new', NULL)");

			HSQLDBDatabaseUpdates.updateDatabase(connection);

			try (ResultSet resultSet = statement.executeQuery("SELECT account FROM Accounts WHERE reference IS NOT NULL ORDER BY account")) {
				assertTrue(resultSet.next());
				assertEquals("active", resultSet.getString(1));
				assertTrue(resultSet.next());
				assertEquals("confirmed", resultSet.getString(1));
				assertFalse(resultSet.next());
			}
			statement.execute("SHUTDOWN");
		}
	}

	private static TransactionData payment(PrivateKeyAccount sender, PrivateKeyAccount recipient, long amount, byte[] reference) throws DataException {
		BaseTransactionData base = TestTransaction.generateBase(sender);
		base.setReference(reference);
		return new PaymentTransactionData(base, recipient.getAddress(), amount * Amounts.MULTIPLIER);
	}

}
