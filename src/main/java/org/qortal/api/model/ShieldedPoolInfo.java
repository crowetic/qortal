package org.qortal.api.model;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.adapters.XmlJavaTypeAdapter;

/**
 * Public aggregate state of the Qortal Shielded Value Pool (QSVP).
 *
 * <p>Contains only chain-public data: no spending keys, viewing keys, notes or address links.
 */
@Schema(description = "Qortal Shielded Value Pool aggregate state")
@XmlAccessorType(XmlAccessType.FIELD)
public class ShieldedPoolInfo {

	@XmlElement(name = "protocolVersion")
	@Schema(description = "QSVP protocol version", example = "1")
	public int protocolVersion;

	@XmlElement(name = "poolValue")
	@XmlJavaTypeAdapter(value = org.qortal.api.AmountTypeAdapter.class)
	@Schema(description = "Total native QORT held in the shielded pool", example = "60.00000000")
	public long poolValue;

	@XmlElement(name = "treeSize")
	@Schema(description = "Number of leaves in the shielded commitment tree", example = "6")
	public long treeSize;

	@XmlElement(name = "commitmentCount")
	@Schema(description = "Number of stored commitment rows", example = "6")
	public long commitmentCount;

	@XmlElement(name = "currentRoot")
	@Schema(description = "Current shielded commitment tree root, Base58 encoded")
	public byte[] currentRoot;

	@XmlElement(name = "activationHeight")
	@Schema(description = "Blockchain height at which QSVP activates", example = "0")
	public long activationHeight;

	@XmlElement(name = "blockchainHeight")
	@Schema(description = "Current blockchain height", example = "1")
	public int blockchainHeight;

	@XmlElement(name = "active")
	@Schema(description = "Whether QSVP is active at the next block height", example = "true")
	public boolean active;

	// For JAX-RS / JSON
	protected ShieldedPoolInfo() {
	}

	public ShieldedPoolInfo(int protocolVersion, long poolValue, long treeSize, long commitmentCount,
			byte[] currentRoot, long activationHeight, int blockchainHeight, boolean active) {
		this.protocolVersion = protocolVersion;
		this.poolValue = poolValue;
		this.treeSize = treeSize;
		this.commitmentCount = commitmentCount;
		this.currentRoot = currentRoot;
		this.activationHeight = activationHeight;
		this.blockchainHeight = blockchainHeight;
		this.active = active;
	}
}
