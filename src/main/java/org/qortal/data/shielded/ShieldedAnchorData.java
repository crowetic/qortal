package org.qortal.data.shielded;

/**
 * A retained anchor (root of the shielded commitment tree).
 */
public class ShieldedAnchorData {

	private byte[] anchor;
	private long treeSize;
	private byte[] transactionSignature;
	private long createdWhen;

	public ShieldedAnchorData(byte[] anchor, long treeSize, byte[] transactionSignature, long createdWhen) {
		this.anchor = anchor;
		this.treeSize = treeSize;
		this.transactionSignature = transactionSignature;
		this.createdWhen = createdWhen;
	}

	public byte[] getAnchor() {
		return this.anchor;
	}

	public long getTreeSize() {
		return this.treeSize;
	}

	public byte[] getTransactionSignature() {
		return this.transactionSignature;
	}

	public long getCreatedWhen() {
		return this.createdWhen;
	}
}
