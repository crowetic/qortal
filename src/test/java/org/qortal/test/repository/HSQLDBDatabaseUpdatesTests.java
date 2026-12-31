package org.qortal.test.repository;

import org.junit.Before;
import org.junit.Test;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.hsqldb.HSQLDBDatabaseUpdates;
import org.qortal.test.common.Common;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Exercises the arbitrary size column widening directly against an HSQLDB schema.
 */
public class HSQLDBDatabaseUpdatesTests {

	@Before
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();
	}

	@Test
	public void widensLegacyArbitrarySizeColumnsAndIsIdempotent() throws Exception {
		try (Repository repository = RepositoryManager.getRepository();
			 Statement statement = repository.getConnection().createStatement()) {
			Connection connection = repository.getConnection();

			// Confirm a freshly updated schema is already widened.
			assertBigIntColumn(connection, "ArbitraryTransactions", "0", "NO");
			assertBigIntColumn(connection, "ArbitraryResourcesCache", null, "NO");

			// Simulate a schema created before the widening, then advance its version
			// beyond the number this migration used to use.
			statement.execute("ALTER TABLE ArbitraryTransactions ALTER COLUMN size SET DATA TYPE INT");
			statement.execute("ALTER TABLE ArbitraryResourcesCache ALTER COLUMN size SET DATA TYPE INT");
			statement.execute("UPDATE DatabaseInfo SET version = 60");
			statement.execute("INSERT INTO ArbitraryResourcesCache (service, name, identifier, size, created_when) "
					+ "VALUES (0, 'name', 'identifier', 1073741824, 1000)");
			repository.saveChanges();

			HSQLDBDatabaseUpdates.updateDatabase(connection);

			assertEquals(60, HSQLDBDatabaseUpdates.fetchDatabaseVersion(connection));
			assertBigIntColumn(connection, "ArbitraryTransactions", "0", "NO");
			assertBigIntColumn(connection, "ArbitraryResourcesCache", null, "NO");

			try (ResultSet row = statement.executeQuery("SELECT size FROM ArbitraryResourcesCache WHERE identifier = 'identifier'")) {
				assertTrue(row.next());
				assertEquals(1073741824L, row.getLong(1));
			}

			// New values beyond the 32-bit signed range must fit.
			statement.execute("INSERT INTO Transactions (signature, reference, type, creator, created_when, fee, "
					+ "tx_group_id, approval_status) VALUES (X'04', X'04', 66, X'02', 2000, 0, 0, 0)");
			statement.execute("INSERT INTO ArbitraryTransactions (signature, sender, version, service, is_data_raw, data, size, created_when) "
					+ "VALUES (X'04', X'02', 6, 0, FALSE, X'03', 5000000000, 2000)");
			try (ResultSet row = statement.executeQuery("SELECT size FROM ArbitraryTransactions WHERE signature = X'04'")) {
				assertTrue(row.next());
				assertEquals(5_000_000_000L, row.getLong(1));
			}

			// Existing indexes must survive the ALTER.
			assertIndexExists(connection, "ArbitraryTransactions", "ArbitraryServiceIndex");
			assertIndexExists(connection, "ArbitraryTransactions", "ArbitraryNameCreatedIndex");
			assertIndexExists(connection, "ArbitraryResourcesCache", "ArbitraryResourcesServiceIndex");

			// Re-running the update must be a no-op.
			HSQLDBDatabaseUpdates.updateDatabase(connection);
			assertEquals(60, HSQLDBDatabaseUpdates.fetchDatabaseVersion(connection));
			assertBigIntColumn(connection, "ArbitraryTransactions", "0", "NO");
			assertBigIntColumn(connection, "ArbitraryResourcesCache", null, "NO");
		}
	}

	@Test
	public void widensNullableArbitrarySizeColumn() throws Exception {
		try (Repository repository = RepositoryManager.getRepository();
			 Statement statement = repository.getConnection().createStatement()) {
			Connection connection = repository.getConnection();

			statement.execute("ALTER TABLE ArbitraryResourcesCache ALTER COLUMN size SET DATA TYPE INT");
			statement.execute("ALTER TABLE ArbitraryResourcesCache ALTER COLUMN size SET NULL");
			statement.execute("UPDATE DatabaseInfo SET version = 60");

			HSQLDBDatabaseUpdates.updateDatabase(connection);

			assertBigIntColumn(connection, "ArbitraryResourcesCache", null, "YES");
		}
	}

	@Test
	public void toleratesMissingArbitraryTables() throws Exception {
		try (Repository repository = RepositoryManager.getRepository();
			 Statement statement = repository.getConnection().createStatement()) {
			statement.execute("DROP TABLE ArbitraryTransactions CASCADE");
			statement.execute("DROP TABLE ArbitraryResourcesCache CASCADE");
			statement.execute("UPDATE DatabaseInfo SET version = 60");

			HSQLDBDatabaseUpdates.updateDatabase(repository.getConnection());

			assertEquals(60, HSQLDBDatabaseUpdates.fetchDatabaseVersion(repository.getConnection()));
		}
	}

	private static void assertBigIntColumn(Connection connection, String tableName, String expectedDefault,
			String expectedNullable) throws Exception {
		try (ResultSet columns = connection.getMetaData().getColumns(null, "PUBLIC", tableName.toUpperCase(), "SIZE")) {
			assertTrue("Expected " + tableName + ".size to exist", columns.next());
			assertEquals("BIGINT", columns.getString("TYPE_NAME"));
			assertEquals("Expected nullability preserved", expectedNullable, columns.getString("IS_NULLABLE"));
			assertEquals("Expected DEFAULT preserved", expectedDefault, columns.getString("COLUMN_DEF"));
			assertFalse(columns.next());
		}
	}

	private static void assertIndexExists(Connection connection, String tableName, String indexName) throws Exception {
		boolean found = false;
		try (ResultSet indexes = connection.getMetaData().getIndexInfo(null, "PUBLIC", tableName.toUpperCase(), false, false)) {
			while (indexes.next()) {
				if (indexName.equalsIgnoreCase(indexes.getString("INDEX_NAME"))) {
					found = true;
					break;
				}
			}
		}
		assertTrue("Expected index " + indexName + " on " + tableName, found);
	}

}
