package org.qortal.data.shielded;

/**
 * Shielded Value Pool state (single row) for the Qortal Shielded Value Pool (QSVP).
 */
public class ShieldedPoolStateData {

	private int id;
	private int protocolVersion;
	private long poolValue;
	private long treeSize;
	private byte[] treeFrontier;
	private byte[] currentRoot;

	public ShieldedPoolStateData(int protocolVersion, long poolValue, long treeSize, byte[] treeFrontier, byte[] currentRoot) {
		this.id = 1;
		this.protocolVersion = protocolVersion;
		this.poolValue = poolValue;
		this.treeSize = treeSize;
		this.treeFrontier = treeFrontier;
		this.currentRoot = currentRoot;
	}

	public int getId() {
		return this.id;
	}

	public int getProtocolVersion() {
		return this.protocolVersion;
	}

	public void setProtocolVersion(int protocolVersion) {
		this.protocolVersion = protocolVersion;
	}

	public long getPoolValue() {
		return this.poolValue;
	}

	public void setPoolValue(long poolValue) {
		this.poolValue = poolValue;
	}

	public long getTreeSize() {
		return this.treeSize;
	}

	public void setTreeSize(long treeSize) {
		this.treeSize = treeSize;
	}

	public byte[] getTreeFrontier() {
		return this.treeFrontier;
	}

	public void setTreeFrontier(byte[] treeFrontier) {
		this.treeFrontier = treeFrontier;
	}

	public byte[] getCurrentRoot() {
		return this.currentRoot;
	}

	public void setCurrentRoot(byte[] currentRoot) {
		this.currentRoot = currentRoot;
	}
}
