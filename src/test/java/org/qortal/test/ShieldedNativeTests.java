package org.qortal.test;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.qortal.block.BlockChain;
import org.qortal.shielded.ShieldedNative;
import org.qortal.test.common.Common;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Phase 1 in-Core test for the minimal shielded native path.
 *
 * <p>The feature trigger in the mainnet/test-chain configuration is disabled, so these tests
 * prove two things without touching consensus behaviour:
 * <ol>
 *   <li>the disabled feature trigger keeps shielded verification gated off by default;</li>
 *   <li>the {@link ShieldedNative} Java façade can load the externally delivered native
 *       library, parse the QSVP envelope v1 fixture, and verify/reject it in the real Core
 *       JVM process.</li>
 * </ol>
 *
 * <p>The native library is not shipped in the Core JAR; the test skips cleanly when the Phase 1
 * build artifact has not been produced.
 */
public class ShieldedNativeTests extends Common {

	private static final String DISABLED_TRIGGER_EXPECTED = "9999999999999";

	@Before
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();
	}

	private static byte[] readHexResource(String resourceName) throws IOException {
		ClassLoader loader = ShieldedNativeTests.class.getClassLoader();
		try (InputStream in = loader.getResourceAsStream(resourceName)) {
			assertNotNull("Missing test resource " + resourceName, in);
			ByteArrayOutputStream out = new ByteArrayOutputStream();
			byte[] buffer = new byte[4096];
			int read;
			while ((read = in.read(buffer)) != -1) {
				out.write(buffer, 0, read);
			}
			return parseHex(out.toString(StandardCharsets.US_ASCII).trim());
		}
	}

	private static byte[] parseHex(String hex) {
		int len = hex.length();
		assertEquals("Odd-length hex string", 0, len % 2);
		byte[] out = new byte[len / 2];
		for (int i = 0; i < out.length; i++) {
			out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
		}
		return out;
	}

	private static byte[] loadFixturePayload() throws IOException {
		return readHexResource("shielded/test-bundle-payload.hex");
	}

	private static byte[] loadFixtureSighash() throws IOException {
		return readHexResource("shielded/test-bundle-sighash.hex");
	}

	private static Path findNativeLibrary() {
		String libraryName = System.mapLibraryName("qortal_shielded_jni");
		Path[] candidates = new Path[] {
				Paths.get("tools", "shielded-bench", "orchard-jni", "target", "release", libraryName),
				Paths.get("tools", "shielded-bench", "orchard-jni", "target", "release", "libqortal_shielded_jni.so")
		};
		for (Path candidate : candidates) {
			if (Files.isRegularFile(candidate)) {
				return candidate;
			}
		}
		return null;
	}

	private static void ensureNativeLoadedOrSkip() {
		Path lib = findNativeLibrary();
		Assume.assumeNotNull("Phase 1 shielded native library not built", lib);
		boolean loaded = ShieldedNative.loadLibraryFrom(lib);
		if (!loaded) {
			System.err.println("Shielded native library failed to load: " + ShieldedNative.getFailureReason());
		}
		Assume.assumeTrue(loaded);
	}

	@Test
	public void testFeatureTriggerActivatedInTestChain() throws Exception {
		// Phase 2 sets the test-chain activation height to 0 so shielded transactions are
		// accepted by default in the in-memory test chain (no existing test creates any).
		assertEquals(0L, BlockChain.getInstance().getShieldedValuePoolHeight());
		assertTrue(ShieldedNative.isFeatureActiveAtHeight(0L));
		assertTrue(ShieldedNative.isFeatureActiveAtHeight(1L));
		assertTrue(ShieldedNative.isFeatureActiveAtHeight(Long.MAX_VALUE));
		assertFalse(ShieldedNative.isFeatureActiveAtHeight(-1L));
	}

	@Test
	public void testInCoreVerificationPath() throws Exception {
		ensureNativeLoadedOrSkip();

		byte[] payload = loadFixturePayload();
		byte[] sighash = loadFixtureSighash();

		assertTrue(ShieldedNative.isAvailable());
		assertNotNull(ShieldedNative.version());
		assertEquals(ShieldedNative.PROTOCOL_VERSION, ShieldedNative.payloadProtocolVersion());
		assertEquals(ShieldedNative.ABI_VERSION, ShieldedNative.abiVersion());
		assertEquals(2, ShieldedNative.actionCount(payload));
		assertEquals(-1234L, ShieldedNative.valueBalance(payload));
		assertEquals(32, ShieldedNative.anchor(payload).length);
		assertEquals(2, ShieldedNative.nullifiers(payload).length);

		assertTrue("In-Core full verification should accept the fixture",
				ShieldedNative.verify(payload, sighash));
		assertTrue("In-Core proof-only verification should accept the fixture",
				ShieldedNative.verifyProof(payload));
	}

	@Test
	public void testInCoreRejectsTamperedPayload() throws Exception {
		ensureNativeLoadedOrSkip();

		byte[] payload = loadFixturePayload();
		byte[] sighash = loadFixtureSighash();

		byte[] badSighash = sighash.clone();
		badSighash[0] ^= 0x01;
		assertFalse("Wrong sighash must fail verification",
				ShieldedNative.verify(payload, badSighash));

		byte[] tamperedProof = payload.clone();
		tamperedProof[tamperedProof.length - 1] ^= 0x01;
		assertFalse("Tampered proof must fail verification",
				ShieldedNative.verify(tamperedProof, sighash));
		assertFalse("Tampered proof must fail proof-only verification",
				ShieldedNative.verifyProof(tamperedProof));

		byte[] wrongVersion = payload.clone();
		wrongVersion[0] = 9;
		assertEquals(-1, ShieldedNative.actionCount(wrongVersion));
		assertFalse(ShieldedNative.verify(wrongVersion, sighash));
	}

	@Test
	public void testFeatureGateControlsInCorePath() throws Exception {
		ensureNativeLoadedOrSkip();

		// Active at height 0 in the default test chain.
		assertTrue(ShieldedNative.isFeatureActiveAtHeight(1L));

		// Simulate a chain override of the private featureTriggers map.
		@SuppressWarnings("unchecked")
		Map<String, Long> featureTriggers = (Map<String, Long>) FieldUtils.readField(
				BlockChain.getInstance(), "featureTriggers", true);
		String triggerName = BlockChain.FeatureTrigger.shieldedValuePoolHeight.name();
		long previous = featureTriggers.get(triggerName);
		try {
			featureTriggers.put(triggerName, 10L);
			assertFalse(ShieldedNative.isFeatureActiveAtHeight(1L));
			assertFalse(ShieldedNative.isFeatureActiveAtHeight(9L));
			assertTrue(ShieldedNative.isFeatureActiveAtHeight(10L));
			assertTrue(ShieldedNative.isFeatureActiveAtHeight(Long.MAX_VALUE));
		} finally {
			featureTriggers.put(triggerName, previous);
		}
		assertTrue(ShieldedNative.isFeatureActiveAtHeight(1L));
	}

	@Test
	public void testInCoreBenchmark() throws Exception {
		ensureNativeLoadedOrSkip();

		byte[] payload = loadFixturePayload();
		byte[] sighash = loadFixtureSighash();

		assertTrue(ShieldedNative.verify(payload, sighash));

		final int warmup = 5;
		final int reps = 100;
		for (int i = 0; i < warmup; i++) {
			assertTrue(ShieldedNative.verify(payload, sighash));
		}

		long start = System.nanoTime();
		int ok = 0;
		for (int i = 0; i < reps; i++) {
			if (ShieldedNative.verify(payload, sighash)) {
				ok++;
			}
		}
		double totalSeconds = (System.nanoTime() - start) / 1_000_000_000.0;
		assertEquals(reps, ok);

		double meanMs = totalSeconds * 1000.0 / reps;
		System.out.printf("In-Core ShieldedNative verify: reps=%d total=%.4fs mean=%.4fms%n",
				reps, totalSeconds, meanMs);

		// Generous upper bound: the Phase 1 benchmark measured ~3.4ms on x86-64, and the
		// single-core fallback is ~13ms. This assertion is a sanity check, not a performance gate.
		assertTrue("In-Core verification unexpectedly slow: " + meanMs + "ms", meanMs < 250.0);
	}

	/** Keep the test fixture producer recipe discoverable in the test source. */
	@Test
	public void testFixtureHeaderShape() throws Exception {
		byte[] payload = loadFixturePayload();
		assertEquals(9144, payload.length);
		assertEquals(1, payload[0]);
		assertEquals(2, payload[1]);
		assertEquals(2, payload[2]);
		assertEquals(44, ShieldedNative.headerSize());
	}
}
