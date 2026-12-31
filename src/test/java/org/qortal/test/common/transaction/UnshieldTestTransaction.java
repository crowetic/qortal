package org.qortal.test.common.transaction;

import org.qortal.account.PrivateKeyAccount;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UnshieldTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.shielded.QsvpPayload;

public class UnshieldTestTransaction extends TestTransaction {

	public static TransactionData randomTransaction(Repository repository, PrivateKeyAccount account, boolean wantValid) throws DataException {
		String recipient = account.getAddress();
		byte[] payload = new byte[QsvpPayload.expectedPayloadSize(2)];

		return new UnshieldTransactionData(generateBase(account), recipient, payload, QsvpPayload.valueBalance(payload));
	}

}
