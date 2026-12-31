package org.qortal.api.model;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;

/**
 * Public commitment leaf in the Qortal Shielded Value Pool (QSVP) commitment tree.
 *
 * <p>Commitments are intentionally public chain data (they are appended by shielded transactions
 * and are required for wallet sync). No note ownership or key material is exposed.
 */
@Schema(description = "Qortal Shielded Value Pool commitment leaf")
@XmlAccessorType(XmlAccessType.FIELD)
public class ShieldedCommitmentInfo {

	@XmlElement(name = "position")
	@Schema(description = "Zero-based leaf position in the commitment tree", example = "0")
	public long position;

	@XmlElement(name = "cmx")
	@Schema(description = "Note commitment value, Base58 encoded")
	public byte[] cmx;

	@XmlElement(name = "transactionSignature")
	@Schema(description = "Signature of the shielded transaction that added this commitment, Base58 encoded")
	public byte[] transactionSignature;

	@XmlElement(name = "blockHeight")
	@Schema(description = "Block height containing the transaction, or null if unconfirmed", example = "2")
	public Integer blockHeight;

	// For JAX-RS / JSON
	protected ShieldedCommitmentInfo() {
	}

	public ShieldedCommitmentInfo(long position, byte[] cmx, byte[] transactionSignature, Integer blockHeight) {
		this.position = position;
		this.cmx = cmx;
		this.transactionSignature = transactionSignature;
		this.blockHeight = blockHeight;
	}
}
