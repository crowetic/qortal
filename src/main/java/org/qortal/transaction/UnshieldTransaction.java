package org.qortal.transaction;

import org.qortal.account.Account;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UnshieldTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * {@code UNSHIELD} (S→T) transaction: moves native QORT out of the Qortal Shielded Value Pool to
 * a transparent recipient address.
 */
public class UnshieldTransaction extends Transaction {

	// Properties

	private UnshieldTransactionData unshieldTransactionData;

	// Constructors

	public UnshieldTransaction(Repository repository, TransactionData transactionData) {
		super(repository, transactionData);

		this.unshieldTransactionData = (UnshieldTransactionData) this.transactionData;
	}

	// More information

	@Override
	public List<String> getRecipientAddresses() throws DataException {
		return Collections.singletonList(this.unshieldTransactionData.getRecipient());
	}

	// Navigation

	public Account getSender() {
		return this.getCreator();
	}

	// Processing

	@Override
	public ValidationResult isValid() throws DataException {
		return ShieldedTransactionSupport.validate(this.repository, this.transactionData,
				ShieldedTransactionSupport.Category.UNSHIELD,
				this.unshieldTransactionData.getSenderPublicKey(),
				this.unshieldTransactionData.getPayload(),
				this.unshieldTransactionData.getRecipient(),
				this.unshieldTransactionData.getFee());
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
				ShieldedTransactionSupport.Category.UNSHIELD,
				this.unshieldTransactionData.getSenderPublicKey(),
				this.unshieldTransactionData.getPayload(),
				this.unshieldTransactionData.getRecipient());
	}

	@Override
	public void processReferencesAndFees() throws DataException {
		// Creator fee + reference from the base class
		super.processReferencesAndFees();

		// Mirror Payment: initialize the transparent recipient's reference on first receipt
		Account recipient = new Account(this.repository, this.unshieldTransactionData.getRecipient());
		if (recipient.getLastReference() == null)
			recipient.setLastReference(this.unshieldTransactionData.getSignature());
	}

	@Override
	public void orphan() throws DataException {
		ShieldedTransactionSupport.orphan(this.repository, this.transactionData,
				ShieldedTransactionSupport.Category.UNSHIELD,
				this.unshieldTransactionData.getSenderPublicKey(),
				this.unshieldTransactionData.getPayload(),
				this.unshieldTransactionData.getRecipient());
	}

	@Override
	public void orphanReferencesAndFees() throws DataException {
		// Creator fee refund + reference restore from the base class
		super.orphanReferencesAndFees();

		// Mirror Payment: clear the recipient reference if this transaction set it
		Account recipient = new Account(this.repository, this.unshieldTransactionData.getRecipient());
		if (Arrays.equals(recipient.getLastReference(), this.unshieldTransactionData.getSignature()))
			recipient.setLastReference(null);
	}

}
