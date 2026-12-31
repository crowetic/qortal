package org.qortal.data.shielded;

/**
 * Per-transaction before-image of shielded pool state, used by orphan() to restore the exact
 * previous state without needing to reconstruct the Orchard tree in Java.
 */
public class ShieldedJournalData {

	private byte[] signature;
	private long prevPoolValue;
	private long prevTreeSize;
	private byte[] prevTreeFrontier;
	private byte[] prevCurrentRoot;
	private long poolDelta;
	private int commitmentCount;
	private int nullifierCount;
	private Integer blockHeight;

	public ShieldedJournalData(byte[] signature, long prevPoolValue, long prevTreeSize, byte[] prevTreeFrontier,
			byte[] prevCurrentRoot, long poolDelta, int commitmentCount, int nullifierCount, Integer blockHeight) {
		this.signature = signature;
		this.prevPoolValue = prevPoolValue;
		this.prevTreeSize = prevTreeSize;
		this.prevTreeFrontier = prevTreeFrontier;
		this.prevCurrentRoot = prevCurrentRoot;
		this.poolDelta = poolDelta;
		this.commitmentCount = commitmentCount;
		this.nullifierCount = nullifierCount;
		this.blockHeight = blockHeight;
	}

	public byte[] getSignature() {
		return this.signature;
	}

	public long getPrevPoolValue() {
		return this.prevPoolValue;
	}

	public long getPrevTreeSize() {
		return this.prevTreeSize;
	}

	public byte[] getPrevTreeFrontier() {
		return this.prevTreeFrontier;
	}

	public byte[] getPrevCurrentRoot() {
		return this.prevCurrentRoot;
	}

	public long getPoolDelta() {
		return this.poolDelta;
	}

	public int getCommitmentCount() {
		return this.commitmentCount;
	}

	public int getNullifierCount() {
		return this.nullifierCount;
	}

	public Integer getBlockHeight() {
		return this.blockHeight;
	}
}
