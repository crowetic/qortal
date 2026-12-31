package org.qortal.repository.hsqldb.transaction;

import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.ShieldedPaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.hsqldb.HSQLDBRepository;
import org.qortal.repository.hsqldb.HSQLDBSaver;

import java.sql.ResultSet;
import java.sql.SQLException;

public class HSQLDBShieldedPaymentTransactionRepository extends HSQLDBTransactionRepository {

	public HSQLDBShieldedPaymentTransactionRepository(HSQLDBRepository repository) {
		this.repository = repository;
	}

	TransactionData fromBase(BaseTransactionData baseTransactionData) throws DataException {
		String sql = "SELECT payload, value_balance FROM ShieldedPaymentTransactions WHERE signature = ?";

		try (ResultSet resultSet = this.repository.checkedExecute(sql, baseTransactionData.getSignature())) {
			if (resultSet == null)
				return null;

			byte[] payload = resultSet.getBytes(1);
			long valueBalance = resultSet.getLong(2);

			return new ShieldedPaymentTransactionData(baseTransactionData, payload, valueBalance);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded payment transaction from repository", e);
		}
	}

	@Override
	public void save(TransactionData transactionData) throws DataException {
		ShieldedPaymentTransactionData shieldedPaymentTransactionData = (ShieldedPaymentTransactionData) transactionData;

		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldedPaymentTransactions");

		saveHelper.bind("signature", shieldedPaymentTransactionData.getSignature()).bind("sender", shieldedPaymentTransactionData.getSenderPublicKey())
				.bind("payload", shieldedPaymentTransactionData.getPayload()).bind("value_balance", shieldedPaymentTransactionData.getValueBalance());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shielded payment transaction into repository", e);
		}
	}

}
