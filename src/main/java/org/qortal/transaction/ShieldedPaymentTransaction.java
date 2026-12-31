package org.qortal.transaction;

import org.qortal.account.Account;
import org.qortal.data.transaction.ShieldedPaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.util.Collections;
import java.util.List;

/**
 * {@code SHIELDED_PAYMENT} (S→S) transaction: spends shielded notes and creates new shielded
 * outputs with a zero bundle value balance.
 */
public class ShieldedPaymentTransaction extends Transaction {

	// Properties

	private ShieldedPaymentTransactionData shieldedPaymentTransactionData;

	// Constructors

	public ShieldedPaymentTransaction(Repository repository, TransactionData transactionData) {
		super(repository, transactionData);

		this.shieldedPaymentTransactionData = (ShieldedPaymentTransactionData) this.transactionData;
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
				ShieldedTransactionSupport.Category.SHIELDED_PAYMENT,
				this.shieldedPaymentTransactionData.getSenderPublicKey(),
				this.shieldedPaymentTransactionData.getPayload(),
				null,
				this.shieldedPaymentTransactionData.getFee());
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
				ShieldedTransactionSupport.Category.SHIELDED_PAYMENT,
				this.shieldedPaymentTransactionData.getSenderPublicKey(),
				this.shieldedPaymentTransactionData.getPayload(),
				null);
	}

	@Override
	public void orphan() throws DataException {
		ShieldedTransactionSupport.orphan(this.repository, this.transactionData,
				ShieldedTransactionSupport.Category.SHIELDED_PAYMENT,
				this.shieldedPaymentTransactionData.getSenderPublicKey(),
				this.shieldedPaymentTransactionData.getPayload(),
				null);
	}

}
