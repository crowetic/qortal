package org.qortal.data.transaction;

import io.swagger.v3.oas.annotations.media.Schema;
import org.qortal.transaction.Transaction.TransactionType;

import javax.xml.bind.Unmarshaller;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.adapters.XmlJavaTypeAdapter;

/**
 * Data for an {@code UNSHIELD} transaction: native QORT moved out of the Qortal Shielded Value
 * Pool to a transparent recipient address. The transparent recipient is part of the outer
 * transaction envelope and is covered by both the outer Ed25519 signature and the QSVP sighash.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@Schema(allOf = { TransactionData.class })
public class UnshieldTransactionData extends TransactionData {

	// Properties

	@Schema(description = "sender's public key", example = "2tiMr5LTpaWCgbRvkPK8TFd7k63DyHJMMFFsz9uBf1ZP")
	private byte[] senderPublicKey;

	@Schema(description = "recipient's transparent address", example = "QgV4s3xnzLhVBEJxcYui4u4q11yhUHsd9v")
	private String recipient;

	@Schema(description = "QSVP payload: Orchard bundle envelope (header, effecting data, authorizing data)")
	private byte[] payload;

	@Schema(description = "bundle value balance in unscaled QORT (positive for UNSHIELD)", example = "100000000")
	@XmlJavaTypeAdapter(value = org.qortal.api.AmountTypeAdapter.class)
	private long valueBalance;

	// Constructors

	// For JAXB
	protected UnshieldTransactionData() {
		super(TransactionType.UNSHIELD);
	}

	public void afterUnmarshal(Unmarshaller u, Object parent) {
		this.creatorPublicKey = this.senderPublicKey;
	}

	/** From repository / transformer. */
	public UnshieldTransactionData(BaseTransactionData baseTransactionData, String recipient, byte[] payload, long valueBalance) {
		super(TransactionType.UNSHIELD, baseTransactionData);

		this.senderPublicKey = baseTransactionData.creatorPublicKey;
		this.recipient = recipient;
		this.payload = payload;
		this.valueBalance = valueBalance;
	}

	// Getters/Setters

	public byte[] getSenderPublicKey() {
		return this.senderPublicKey;
	}

	@Override
	public String getRecipient() {
		return this.recipient;
	}

	public byte[] getPayload() {
		return this.payload;
	}

	public long getValueBalance() {
		return this.valueBalance;
	}

}
