package org.qortal.test.api;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.eclipse.persistence.jaxb.JAXBContextFactory;
import org.eclipse.persistence.jaxb.MarshallerProperties;
import org.eclipse.persistence.jaxb.UnmarshallerProperties;
import org.junit.Before;
import org.junit.Test;
import org.qortal.api.ApiError;
import org.qortal.api.ApiException;
import org.qortal.api.restricted.resource.AdminResource;
import org.qortal.repository.DataException;
import org.qortal.settings.Settings;
import org.qortal.test.common.ApiCommon;
import org.qortal.test.common.Common;

import javax.xml.bind.Marshaller;
import javax.xml.bind.Unmarshaller;
import javax.xml.transform.stream.StreamSource;
import java.io.StringReader;
import java.io.StringWriter;

import static org.junit.Assert.*;

public class AdminApiTests extends ApiCommon {

	private AdminResource adminResource;

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Before
	public void buildResource() {
		this.adminResource = (AdminResource) ApiCommon.buildResource(AdminResource.class);
	}

	@Test
	public void testInfo() {
		assertNotNull(this.adminResource.info());
	}

	@Test
	public void testSettingsDoNotContainSecrets() throws Exception {
		FieldUtils.writeField(Settings.getInstance(), "apiKey", "legacy-api-key", true);
		FieldUtils.writeField(Settings.getInstance(), "sslKeystorePassword", "keystore-password", true);

		// Convert to JSON in the same way as the API
		Marshaller marshaller = JAXBContextFactory.createContext(new Class[] { Settings.class }, null).createMarshaller();
		marshaller.setProperty(MarshallerProperties.MEDIA_TYPE, "application/json");
		marshaller.setProperty(MarshallerProperties.JSON_INCLUDE_ROOT, false);
		StringWriter json = new StringWriter();
		marshaller.marshal(this.adminResource.settings(), json);

		assertFalse(json.toString().contains("legacy-api-key"));
		assertFalse(json.toString().contains("keystore-password"));

		// The UI needs these before it has an API key
		assertTrue(json.toString().contains("\"apiKeyPath\""));
		assertEquals("false", this.adminResource.setting("localAuthBypassEnabled"));
	}

	@Test
	public void testSingleSettingRefusesSecrets() throws IllegalAccessException {
		FieldUtils.writeField(Settings.getInstance(), "apiKey", "legacy-api-key", true);

		for (String setting : new String[] { "apiKey", "sslKeystorePassword" }) {
			try {
				this.adminResource.setting(setting);
				fail("Setting should be refused: " + setting);
			} catch (ApiException e) {
				assertEquals(ApiError.UNAUTHORIZED, ApiError.fromCode(e.error));
			}
		}
	}

	@Test
	public void testSecretsAreReadFromSettingsFile() throws Exception {
		Unmarshaller unmarshaller = JAXBContextFactory.createContext(new Class[] { Settings.class }, null).createUnmarshaller();
		unmarshaller.setProperty(UnmarshallerProperties.MEDIA_TYPE, "application/json");
		unmarshaller.setProperty(UnmarshallerProperties.JSON_INCLUDE_ROOT, false);

		String json = "{\"apiKey\": \"legacy-api-key\", \"sslKeystorePassword\": \"keystore-password\"}";
		Settings settings = unmarshaller.unmarshal(new StreamSource(new StringReader(json)), Settings.class).getValue();

		assertEquals("legacy-api-key", settings.getApiKey());
		assertEquals("keystore-password", settings.getSslKeystorePassword());
	}

	@Test
	public void testSummary() throws IllegalAccessException {
		// Set localAuthBypassEnabled to true, since we don't need to test authentication here
		FieldUtils.writeField(Settings.getInstance(), "localAuthBypassEnabled", true, true);

		assertNotNull(this.adminResource.summary());
	}

	@Test
	public void testGetMintingAccounts() {
		assertNotNull(this.adminResource.getMintingAccounts());
	}

}
