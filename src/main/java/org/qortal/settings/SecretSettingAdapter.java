package org.qortal.settings;

import javax.xml.bind.annotation.adapters.XmlAdapter;

/** For settings that can be read from the settings file, but that must never be included in API responses. */
public class SecretSettingAdapter extends XmlAdapter<String, String> {

	@Override
	public String unmarshal(String input) {
		return input;
	}

	@Override
	public String marshal(String output) {
		return null;
	}

}
