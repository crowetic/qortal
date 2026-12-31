package org.qortal.transaction;

import org.qortal.account.Account;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.util.Collections;
import java.util.List;

/**
 * {@code SHIELD} (T→S) transaction: moves native QORT from the creator's transparent balance into
 * the Qortal Shielded Value Pool (QSVP).
 */
public class ShieldTransaction extends Transaction {

	// Properties

	private ShieldTransactionData shieldTransactionData;

	// Constructors

	public ShieldTransaction(Repository repository, TransactionData transactionData) {
		super(repository, transactionData);

		this.shieldTransactionData = (ShieldTransactionData) this.transactionData;
	}

	// More information

	@Override
	public List<String> getRecipientAddresses() throws DataException {
		return Collections.emptyList();
	}

	// Navigation

	public Account getSender() {
		return this.getCreator();
	}

	// Processing

	@Override
	public ValidationResult isValid() throws DataException {
		return ShieldedTransactionSupport.validate(this.repository, this.transactionData,
				ShieldedTransactionSupport.Category.SHIELD,
				this.shieldTransactionData.getSenderPublicKey(),
				this.shieldTransactionData.getPayload(),
				null,
				this.shieldTransactionData.getFee());
	}

	@Override
	public ValidationResult isProcessable() throws DataException {
		return isValid();
	}

	@Override
	public void preProcess() throws DataException {
		// Nothing to do
	}

	@Override
	public void process() throws DataException {
		ShieldedTransactionSupport.process(this.repository, this.transactionData,
				ShieldedTransactionSupport.Category.SHIELD,
				this.shieldTransactionData.getSenderPublicKey(),
				this.shieldTransactionData.getPayload(),
				null);
	}

	@Override
	public void orphan() throws DataException {
		ShieldedTransactionSupport.orphan(this.repository, this.transactionData,
				ShieldedTransactionSupport.Category.SHIELD,
				this.shieldTransactionData.getSenderPublicKey(),
				this.shieldTransactionData.getPayload(),
				null);
	}

}
