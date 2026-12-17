package org.qortal.settings;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Test;
import org.qortal.block.BlockChain;
import org.qortal.test.common.Common;

import static org.junit.Assert.*;

public class TestnetPeerSettingsTests extends Common {
	@Test
	public void requiresExplicitTestNetworkAndTestChain() throws Exception {
		Common.useDefaultSettings();
		Settings settings = Settings.getInstance();
		BlockChain chain = BlockChain.getInstance();
		boolean original = settings.isTestNet();
		assertTrue(chain.isTestChain());
		try {
			FieldUtils.writeField(settings, "isTestNet", true, true);
			assertFalse(settings.acceptsTestnetInboundPeers());
			assertFalse(settings.usesTestnetLoopbackApi());
			FieldUtils.writeField(settings, "testnetAcceptInboundPeers", true, true);
			FieldUtils.writeField(settings, "testnetApiLoopbackOnly", true, true);
			assertTrue(settings.acceptsTestnetInboundPeers());
			assertTrue(settings.usesTestnetLoopbackApi());
			FieldUtils.writeField(settings, "isTestNet", false, true);
			assertFalse(settings.acceptsTestnetInboundPeers());
			assertFalse(settings.usesTestnetLoopbackApi());
			FieldUtils.writeField(settings, "isTestNet", true, true);
			FieldUtils.writeField(chain, "isTestChain", false, true);
			assertFalse(settings.acceptsTestnetInboundPeers());
			assertFalse(settings.usesTestnetLoopbackApi());
		} finally {
			FieldUtils.writeField(chain, "isTestChain", true, true);
			FieldUtils.writeField(settings, "isTestNet", original, true);
			FieldUtils.writeField(settings, "testnetAcceptInboundPeers", false, true);
			FieldUtils.writeField(settings, "testnetApiLoopbackOnly", false, true);
		}
	}
}
