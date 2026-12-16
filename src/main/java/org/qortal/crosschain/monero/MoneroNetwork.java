package org.qortal.crosschain.monero;

import java.util.List;

/** Monero address prefixes and operator-selectable daemon seeds. Network selection must always be explicit. */
public enum MoneroNetwork {

	MAINNET(18, 19, 42),
	TESTNET(53, 54, 63),
	STAGENET(24, 25, 36);

	private final int standardPrefix;
	private final int integratedPrefix;
	private final int subaddressPrefix;

	MoneroNetwork(int standardPrefix, int integratedPrefix, int subaddressPrefix) {
		this.standardPrefix = standardPrefix;
		this.integratedPrefix = integratedPrefix;
		this.subaddressPrefix = subaddressPrefix;
	}

	/** The wallet transport remains restricted to STAGENET. No testnet fallback. */
	public List<String> getDaemonSeeds() {
		return switch (this) {
			case STAGENET -> List.of("https://xmr.nodely.dev:38089", "https://stagenet.xmr.kernal.eu:38089");
			case MAINNET -> List.of("https://xmr.nodely.dev:18089", "https://xmr-node.cakewallet.com:18081",
					"https://node2.monerodevs.org:18089");
			case TESTNET -> List.of();
		};
	}

	MoneroAddress.Type addressType(int prefix) {
		if (prefix == this.standardPrefix)
			return MoneroAddress.Type.STANDARD;
		if (prefix == this.integratedPrefix)
			return MoneroAddress.Type.INTEGRATED;
		if (prefix == this.subaddressPrefix)
			return MoneroAddress.Type.SUBADDRESS;
		return null;
	}
}
