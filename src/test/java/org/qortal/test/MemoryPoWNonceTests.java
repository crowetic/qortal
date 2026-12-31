package org.qortal.test;

import org.junit.Before;
import org.junit.Test;
import org.qortal.crypto.MemoryPoW;
import org.qortal.repository.DataException;
import org.qortal.test.common.Common;

import static org.junit.Assert.*;

/** Which nonces are valid, with a small work buffer to be quick. */
public class MemoryPoWNonceTests {

	private static final byte[] DATA = new byte[] { (byte) 0xaa, (byte) 0xbb, (byte) 0xcc };
	private static final int WORK_BUFFER_LENGTH = 8 * 1024;

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testFirstValidNonceIsTheComputedOne() {
		for (byte i = 0; i < 20; ++i) {
			byte[] data = new byte[] { i };
			int computedNonce = MemoryPoW.compute2(data, WORK_BUFFER_LENGTH, 6);

			for (int nonce = 0; nonce < computedNonce; ++nonce)
				assertFalse(MemoryPoW.verify2(data, WORK_BUFFER_LENGTH, 6, nonce));

			assertTrue(MemoryPoW.verify2(data, WORK_BUFFER_LENGTH, 6, computedNonce));
		}
	}

	/** Results of multiplying the seed once per nonce. */
	@Test
	public void testKnownResults() {
		assertEquals("1111111101111000", results(-8));
		assertEquals("0011010001010101", results(1_000_000));
		assertEquals("1110001100100100", results(Integer.MAX_VALUE - 16));
	}

	@Test(timeout = 10_000)
	public void testLargestNonce() {
		// Any result would do with this difficulty
		assertTrue(MemoryPoW.verify2(DATA, WORK_BUFFER_LENGTH, 0, Integer.MAX_VALUE - 1));
		assertFalse(MemoryPoW.verify2(DATA, WORK_BUFFER_LENGTH, 0, Integer.MAX_VALUE));
	}

	private static String results(int firstNonce) {
		StringBuilder results = new StringBuilder();
		for (int i = 0; i < 16; ++i)
			results.append(MemoryPoW.verify2(DATA, WORK_BUFFER_LENGTH, 1, firstNonce + i) ? '1' : '0');

		return results.toString();
	}

}
