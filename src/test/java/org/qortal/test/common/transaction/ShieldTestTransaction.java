package org.qortal.test.common.transaction;

import org.qortal.account.PrivateKeyAccount;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.shielded.QsvpPayload;

public class ShieldTestTransaction extends TestTransaction {

	public static TransactionData randomTransaction(Repository repository, PrivateKeyAccount account, boolean wantValid) throws DataException {
		byte[] payload = new byte[QsvpPayload.expectedPayloadSize(2)];

		return new ShieldTransactionData(generateBase(account), payload, QsvpPayload.valueBalance(payload));
	}

}
