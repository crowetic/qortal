package org.qortal.data.transaction;

import io.swagger.v3.oas.annotations.media.Schema;
import org.qortal.transaction.Transaction.TransactionType;

import javax.xml.bind.Unmarshaller;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.adapters.XmlJavaTypeAdapter;

/**
 * Data for a {@code SHIELD} transaction: native QORT moved from the transparent balance into the
 * Qortal Shielded Value Pool (QSVP).
 */
@XmlAccessorType(XmlAccessType.FIELD)
@Schema(allOf = { TransactionData.class })
public class ShieldTransactionData extends TransactionData {

	// Properties

	@Schema(description = "sender's public key", example = "2tiMr5LTpaWCgbRvkPK8TFd7k63DyHJMMFFsz9uBf1ZP")
	private byte[] senderPublicKey;

	@Schema(description = "QSVP payload: Orchard bundle envelope (header, effecting data, authorizing data)")
	private byte[] payload;

	@Schema(description = "bundle value balance in unscaled QORT (negative for SHIELD)", example = "-100000000")
	@XmlJavaTypeAdapter(value = org.qortal.api.AmountTypeAdapter.class)
	private long valueBalance;

	// Constructors

	// For JAXB
	protected ShieldTransactionData() {
		super(TransactionType.SHIELD);
	}

	public void afterUnmarshal(Unmarshaller u, Object parent) {
		this.creatorPublicKey = this.senderPublicKey;
	}

	/** From repository / transformer. */
	public ShieldTransactionData(BaseTransactionData baseTransactionData, byte[] payload, long valueBalance) {
		super(TransactionType.SHIELD, baseTransactionData);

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
