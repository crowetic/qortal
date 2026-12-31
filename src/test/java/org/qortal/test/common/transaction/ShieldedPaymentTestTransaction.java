package org.qortal.test.common.transaction;

import org.qortal.account.PrivateKeyAccount;
import org.qortal.data.transaction.ShieldedPaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.shielded.QsvpPayload;

public class ShieldedPaymentTestTransaction extends TestTransaction {

	public static TransactionData randomTransaction(Repository repository, PrivateKeyAccount account, boolean wantValid) throws DataException {
		byte[] payload = new byte[QsvpPayload.expectedPayloadSize(2)];

		return new ShieldedPaymentTransactionData(generateBase(account), payload, QsvpPayload.valueBalance(payload));
	}

}
