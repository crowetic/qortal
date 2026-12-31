package org.qortal.repository.hsqldb.transaction;

import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.hsqldb.HSQLDBRepository;
import org.qortal.repository.hsqldb.HSQLDBSaver;

import java.sql.ResultSet;
import java.sql.SQLException;

public class HSQLDBShieldTransactionRepository extends HSQLDBTransactionRepository {

	public HSQLDBShieldTransactionRepository(HSQLDBRepository repository) {
		this.repository = repository;
	}

	TransactionData fromBase(BaseTransactionData baseTransactionData) throws DataException {
		String sql = "SELECT payload, value_balance FROM ShieldTransactions WHERE signature = ?";

		try (ResultSet resultSet = this.repository.checkedExecute(sql, baseTransactionData.getSignature())) {
			if (resultSet == null)
				return null;

			byte[] payload = resultSet.getBytes(1);
			long valueBalance = resultSet.getLong(2);

			return new ShieldTransactionData(baseTransactionData, payload, valueBalance);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shield transaction from repository", e);
		}
	}

	@Override
	public void save(TransactionData transactionData) throws DataException {
		ShieldTransactionData shieldTransactionData = (ShieldTransactionData) transactionData;

		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldTransactions");

		saveHelper.bind("signature", shieldTransactionData.getSignature()).bind("sender", shieldTransactionData.getSenderPublicKey())
				.bind("payload", shieldTransactionData.getPayload()).bind("value_balance", shieldTransactionData.getValueBalance());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shield transaction into repository", e);
		}
	}

}
