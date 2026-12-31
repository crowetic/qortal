package org.qortal.data.transaction;

import io.swagger.v3.oas.annotations.media.Schema;
import org.qortal.transaction.Transaction.TransactionType;

import javax.xml.bind.Unmarshaller;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;

/**
 * Data for a {@code SHIELDED_PAYMENT} transaction: shielded-to-shielded transfer inside the
 * Qortal Shielded Value Pool, with a zero bundle value balance.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@Schema(allOf = { TransactionData.class })
public class ShieldedPaymentTransactionData extends TransactionData {

	// Properties

	@Schema(description = "sender's public key", example = "2tiMr5LTpaWCgbRvkPK8TFd7k63DyHJMMFFsz9uBf1ZP")
	private byte[] senderPublicKey;

	@Schema(description = "QSVP payload: Orchard bundle envelope (header, effecting data, authorizing data)")
	private byte[] payload;

	@Schema(description = "bundle value balance in unscaled QORT (always zero for SHIELDED_PAYMENT)", example = "0")
	private long valueBalance;

	// Constructors

	// For JAXB
	protected ShieldedPaymentTransactionData() {
		super(TransactionType.SHIELDED_PAYMENT);
	}

	public void afterUnmarshal(Unmarshaller u, Object parent) {
		this.creatorPublicKey = this.senderPublicKey;
	}

	/** From repository / transformer. */
	public ShieldedPaymentTransactionData(BaseTransactionData baseTransactionData, byte[] payload, long valueBalance) {
		super(TransactionType.SHIELDED_PAYMENT, baseTransactionData);

		this.senderPublicKey = baseTransactionData.creatorPublicKey;
		this.payload = payload;
		this.valueBalance = valueBalance;
	}

	// Getters/Setters

	public byte[] getSenderPublicKey() {
		return this.senderPublicKey;
	}

	public byte[] getPayload() {
		return this.payload;
	}

	public long getValueBalance() {
		return this.valueBalance;
	}

}
