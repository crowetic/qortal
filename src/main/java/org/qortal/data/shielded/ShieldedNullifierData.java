package org.qortal.data.shielded;

/**
 * A spent Orchard nullifier.
 */
public class ShieldedNullifierData {

	private byte[] nullifier;
	private byte[] transactionSignature;
	private Integer blockHeight;

	public ShieldedNullifierData(byte[] nullifier, byte[] transactionSignature, Integer blockHeight) {
		this.nullifier = nullifier;
		this.transactionSignature = transactionSignature;
		this.blockHeight = blockHeight;
	}

	public byte[] getNullifier() {
		return this.nullifier;
	}

	public byte[] getTransactionSignature() {
		return this.transactionSignature;
	}

	public Integer getBlockHeight() {
		return this.blockHeight;
	}
}
