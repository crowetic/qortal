package org.qortal.repository.hsqldb.transaction;

import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UnshieldTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.hsqldb.HSQLDBRepository;
import org.qortal.repository.hsqldb.HSQLDBSaver;

import java.sql.ResultSet;
import java.sql.SQLException;

public class HSQLDBUnshieldTransactionRepository extends HSQLDBTransactionRepository {

	public HSQLDBUnshieldTransactionRepository(HSQLDBRepository repository) {
		this.repository = repository;
	}

	TransactionData fromBase(BaseTransactionData baseTransactionData) throws DataException {
		String sql = "SELECT recipient, payload, value_balance FROM UnshieldTransactions WHERE signature = ?";

		try (ResultSet resultSet = this.repository.checkedExecute(sql, baseTransactionData.getSignature())) {
			if (resultSet == null)
				return null;

			String recipient = resultSet.getString(1);
			byte[] payload = resultSet.getBytes(2);
			long valueBalance = resultSet.getLong(3);

			return new UnshieldTransactionData(baseTransactionData, recipient, payload, valueBalance);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch unshield transaction from repository", e);
		}
	}

	@Override
	public void save(TransactionData transactionData) throws DataException {
		UnshieldTransactionData unshieldTransactionData = (UnshieldTransactionData) transactionData;

		HSQLDBSaver saveHelper = new HSQLDBSaver("UnshieldTransactions");

		saveHelper.bind("signature", unshieldTransactionData.getSignature()).bind("sender", unshieldTransactionData.getSenderPublicKey())
				.bind("recipient", unshieldTransactionData.getRecipient())
				.bind("payload", unshieldTransactionData.getPayload()).bind("value_balance", unshieldTransactionData.getValueBalance());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save unshield transaction into repository", e);
		}
	}

}
