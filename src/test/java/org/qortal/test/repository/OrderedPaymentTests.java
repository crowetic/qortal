package org.qortal.test.repository;

import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.data.PaymentData;
import org.qortal.data.transaction.MultiPaymentTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.hsqldb.HSQLDBDatabaseUpdates;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;

import java.sql.*;
import java.util.List;

import static org.junit.Assert.*;

public class OrderedPaymentTests extends Common {
	@Before
	public void setup() throws Exception {
		Common.useDefaultSettings();
	}

	@Test
	public void reloadResaveAndRollbackPreserveDuplicates() throws Exception {
		byte[] signature;
		List<PaymentData> payments;
		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount sender = Common.getTestAccount(repository, "alice");
			PaymentData first = new PaymentData(Common.getTestAccount(repository, "bob").getAddress(), Asset.QORT, 300);
			PaymentData second = new PaymentData(Common.getTestAccount(repository, "chloe").getAddress(), Asset.QORT, 100);
			payments = List.of(first, second, first);
			MultiPaymentTransactionData data = new MultiPaymentTransactionData(TestTransaction.generateBase(sender), payments);
			Transaction tx = Transaction.fromData(repository, data);
			tx.setInitialApprovalStatus();
			tx.sign(sender);
			signature = data.getSignature();
			repository.getTransactionRepository().save(data);
			repository.saveChanges();
		}
		try (Repository repository = RepositoryManager.getRepository()) {
			MultiPaymentTransactionData data = check(repository, signature, payments);
			repository.getTransactionRepository().save(data);
			repository.saveChanges();
			data = check(repository, signature, payments);
			data.getPayments().remove(2);
			repository.getTransactionRepository().save(data);
			check(repository, signature, payments.subList(0, 2));
			repository.discardChanges();
			check(repository, signature, payments);
		}
	}

	private MultiPaymentTransactionData check(Repository repository, byte[] signature, List<PaymentData> expected) throws Exception {
		MultiPaymentTransactionData data = (MultiPaymentTransactionData) repository.getTransactionRepository().fromSignature(signature);
		assertEquals(expected.size(), data.getPayments().size());
		for (int i = 0; i < expected.size(); i++) {
			PaymentData actual = data.getPayments().get(i);
			assertEquals(expected.get(i).getRecipient(), actual.getRecipient());
			assertEquals(expected.get(i).getAssetId(), actual.getAssetId());
			assertEquals(expected.get(i).getAmount(), actual.getAmount());
		}
		return data;
	}

	@Test
	public void upgradePreservesKnownRowAndCascade() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:hsqldb:mem:payments" + System.nanoTime(), "SA", "");
			 Statement stmt = connection.createStatement()) {
			stmt.execute("CREATE TABLE DatabaseInfo (version INT)");
			stmt.execute("CREATE TABLE TradeBotStates (acct_name VARCHAR(40))");
			stmt.execute("INSERT INTO DatabaseInfo VALUES (57)");
			stmt.execute("CREATE TABLE Transactions (signature VARBINARY(64) PRIMARY KEY)");
			stmt.execute("INSERT INTO Transactions VALUES (X'01')");
			stmt.execute("CREATE TABLE SharedTransactionPayments (signature VARBINARY(64) PRIMARY KEY, amount BIGINT, "
					+ "FOREIGN KEY (signature) REFERENCES Transactions(signature) ON DELETE CASCADE)");
			stmt.execute("INSERT INTO SharedTransactionPayments VALUES (X'01', 42)");
			HSQLDBDatabaseUpdates.updateDatabase(connection);
			stmt.execute("INSERT INTO SharedTransactionPayments VALUES (X'01', 43, 1)");
			stmt.execute("UPDATE DatabaseInfo SET version = 57");
			HSQLDBDatabaseUpdates.updateDatabase(connection);
			try (ResultSet rows = stmt.executeQuery("SELECT amount, payment_index FROM SharedTransactionPayments ORDER BY payment_index")) {
				assertTrue(rows.next());
				assertEquals(42, rows.getLong(1));
				assertEquals(0, rows.getInt(2));
				assertTrue(rows.next());
				assertEquals(43, rows.getLong(1));
				assertFalse(rows.next());
			}
			stmt.execute("DELETE FROM Transactions");
			try (ResultSet rows = stmt.executeQuery("SELECT * FROM SharedTransactionPayments")) {
				assertFalse(rows.next());
			}
			stmt.execute("SHUTDOWN");
		}
	}
}
