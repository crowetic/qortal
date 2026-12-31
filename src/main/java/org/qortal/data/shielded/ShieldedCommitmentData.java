package org.qortal.data.shielded;

/**
 * A single Orchard note commitment leaf in the shielded commitment tree.
 */
public class ShieldedCommitmentData {

	private long position;
	private byte[] cmx;
	private byte[] transactionSignature;
	private Integer blockHeight;

	public ShieldedCommitmentData(long position, byte[] cmx, byte[] transactionSignature, Integer blockHeight) {
		this.position = position;
		this.cmx = cmx;
		this.transactionSignature = transactionSignature;
		this.blockHeight = blockHeight;
	}

	public long getPosition() {
		return this.position;
	}

	public byte[] getCmx() {
		return this.cmx;
	}

	public byte[] getTransactionSignature() {
		return this.transactionSignature;
	}

	public Integer getBlockHeight() {
		return this.blockHeight;
	}
}
