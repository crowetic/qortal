package org.qortal.test;

import org.eclipse.persistence.jaxb.JAXBContextFactory;
import org.eclipse.persistence.jaxb.UnmarshallerProperties;
import org.json.JSONObject;
import org.junit.Test;
import org.qortal.crosschain.PirateChain.PirateChainNet;
import org.qortal.settings.Settings;

import javax.xml.transform.stream.StreamSource;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.*;

public class TestnetTemplateTests {
	@Test
	public void testnetUsesLocalAdministrationAndIsolatedWalletSettings() throws Exception {
		// Read the template without replacing the running test suite's Settings singleton.
		var context = JAXBContextFactory.createContext(new Class<?>[] { Settings.class }, null);
		var reader = context.createUnmarshaller();
		reader.setProperty(UnmarshallerProperties.MEDIA_TYPE, "application/json");
		reader.setProperty(UnmarshallerProperties.JSON_INCLUDE_ROOT, false);
		var source = new StreamSource(Path.of("testnet", "settings-test.json").toFile());
		Settings settings = reader.unmarshal(source, Settings.class).getValue();

		assertTrue(settings.isTestNet());
		assertTrue(settings.isApiRestricted());
		assertFalse(settings.isApiDocumentationEnabled());
		assertFalse(settings.isLocalAuthBypassEnabled());
		assertArrayEquals(new String[] {"127.0.0.1", "::1"}, settings.getApiWhitelist());
		assertFalse(settings.isAutoUpdateEnabled());
		assertEquals("TEST3", settings.getBitcoinNet().name());
		assertEquals("TEST3", settings.getLitecoinNet().name());
		assertEquals("TEST3", settings.getDogecoinNet().name());
		assertEquals("TEST3", settings.getDigibyteNet().name());
		assertEquals("TEST3", settings.getRavencoinNet().name());
		assertEquals("STAGENET", settings.getMoneroNetwork().name());
		assertEquals(PirateChainNet.TEST3, settings.getPirateChainNet());
		assertFalse(settings.isWalletEnabled("ARRR"));

		assertEquals("testchain.json", settings.getBlockchainConfig());
		var chain = new JSONObject(Files.readString(Path.of("testnet", settings.getBlockchainConfig())));
		assertTrue(chain.getBoolean("isTestChain"));
		assertEquals(0, chain.getJSONObject("featureTriggers").getInt("atValidateHeight"));
	}
}
