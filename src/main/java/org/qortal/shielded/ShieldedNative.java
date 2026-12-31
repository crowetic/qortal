package org.qortal.shielded;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.qortal.settings.Settings;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

/**
 * Minimal Phase 1 native boundary for the Qortal Shielded Value Pool (QSVP).
 *
 * <p>This class defines the node-side API surface and the native library loading policy. It is
 * deliberately small and is <strong>not wired into consensus</strong> in Phase 1: no
 * transaction type, block-validation branch or repository code calls it. It exists so the
 * Java-facing boundary can be exercised behind a disabled feature trigger without changing
 * transparent behaviour.
 *
 * <p>See {@code docs/Anon QORT/phase1-native-boundary-and-protocol-versioning.md} for the full
 * design. The native library is a Rust {@code cdylib} exposing the QSVP payload envelope v1
 * parser and Orchard verifier; it carries no Qortal consensus state. Nodes never need spending
 * or viewing keys.
 */
public final class ShieldedNative {

	private static final Logger LOGGER = LogManager.getLogger(ShieldedNative.class);

	/** QSVP payload envelope version implemented by the current shim. */
	public static final int PROTOCOL_VERSION = 1;

	/** ABI version of the Java/native entry point contract. */
	public static final int ABI_VERSION = 1;

	/** Maximum number of Orchard actions in a single QSVP payload. */
	public static final int MAX_ACTIONS = 16;

	/** QSVP payload header size in bytes. */
	public static final int HEADER_SIZE = 44;

	/** QSVP per-action effecting-data size in bytes. */
	public static final int ACTION_SIZE = 820;

	/** Maximum serialized QSVP payload size accepted by the node. */
	public static final int MAX_PAYLOAD_SIZE = 65536;

	/** {@link #verifyBatch} result when every payload verifies. */
	public static final int BATCH_ALL_OK = -1;

	/** {@link #verifyBatch} result for an argument/conversion error. */
	public static final int BATCH_ARGUMENT_ERROR = -2;

	/** {@link #verifyBatch} result when the native library is unavailable. */
	public static final int BATCH_UNAVAILABLE = -3;

	/** Disabled placeholder used by {@code blockchain.json} until an activation height is agreed. */
	public static final long DISABLED_FEATURE_TRIGGER_HEIGHT = 9999999999999L;

	/**
	 * Structured verification result returned by {@link #verifyResult(byte[], byte[])}.
	 * The ordinals match the native {@code nativeVerifyResult} codes, with {@link #UNAVAILABLE}
	 * reserved for the Java side when the native library has not loaded.
	 */
	public enum VerifyResult {
		OK(0),
		INVALID_VERSION(1),
		INVALID_ACTION_COUNT(2),
		INVALID_FLAGS(3),
		INVALID_ANCHOR(4),
		MALFORMED(5),
		PROOF_INVALID(6),
		SPEND_AUTH_INVALID(7),
		BINDING_INVALID(8),
		UNAVAILABLE(9);

		private final int nativeCode;

		VerifyResult(int nativeCode) {
			this.nativeCode = nativeCode;
		}

		public int getNativeCode() {
			return nativeCode;
		}

		/** Maps a native result code (0..8) to a {@link VerifyResult}, or {@link #MALFORMED} otherwise. */
		public static VerifyResult fromNativeCode(int code) {
			for (VerifyResult result : values()) {
				if (result != UNAVAILABLE && result.nativeCode == code) {
					return result;
				}
			}
			return MALFORMED;
		}
	}

	private static final String NATIVE_VERSION_PREFIX = "qortal-shielded-jni ";

	private static final Object LOAD_LOCK = new Object();
	private static volatile boolean loadAttempted = false;
	private static volatile boolean loaded = false;
	private static volatile String failureReason = "not attempted";

	private ShieldedNative() {
	}

	/**
	 * Native ABI probe. Mirrors the Phase 1 harness {@code nativeVersion} entry point and is the
	 * first call after a successful {@code System.load}.
	 */
	private static native String nativeVersion();

	/** Native parse-only check. Returns the action count or a negative error code. */
	private static native int nativeParseOnly(byte[] payload);

	/** Native proof-only verification. Returns 0 on success or a negative error code. */
	private static native int nativeVerifyProofOnly(byte[] payload);

	/** Native full verification for a caller-supplied sighash. Returns 0 on success or a negative error code. */
	private static native int nativeVerify(byte[] payload, byte[] sighash);

	/** Structured native verification. Returns a {@link VerifyResult} native code, or -1 on arg error. */
	private static native int nativeVerifyResult(byte[] payload, byte[] sighash);

	/**
	 * Batch native verification. Returns the index of the first failing payload, -1 when all
	 * payloads verify, or -2 on an argument/conversion error.
	 */
	private static native int nativeVerifyBatch(byte[][] payloads, byte[][] sighashes);

	/** Canonical empty frontier serialization. */
	private static native byte[] nativeTreeEmptyFrontier();

	/** Empty-tree root (32 bytes). */
	private static native byte[] nativeTreeDefaultRoot();

	/** Append cmx values to a serialized frontier; returns the new frontier or null on failure. */
	private static native byte[] nativeTreeAppend(byte[] frontier, byte[][] cmx);

	/** Root of the tree represented by a serialized frontier (32 bytes). */
	private static native byte[] nativeTreeRoot(byte[] frontier);

	/** Number of leaves in a serialized frontier, or -1 on invalid input. */
	private static native long nativeTreeSize(byte[] frontier);

	// Test-only wallet entry points (non-consensus).
	private static native void nativeTestReset();

	private static native byte[] nativeTestShield(int walletId, long value, byte[] outerSigningPrefix);

	private static native byte[] nativeTestSpend(int walletId, int noteIndex, long outputValue,
			int recipientWalletId, long unshieldValue, byte[] outerSigningPrefix);

	/**
	 * Attempt to load the shielded native library following the documented search order:
	 * explicit setting path, then the platform default library directory.
	 *
	 * <p>Failures are captured and logged once; a node with the feature trigger disabled must
	 * continue to run normally without the library.
	 */
	public static boolean load() {
		synchronized (LOAD_LOCK) {
			if (loadAttempted) {
				return loaded;
			}
			loadAttempted = true;

			Path candidate = locateLibrary();
			if (candidate == null) {
				failureReason = "no shielded native library found for this platform";
				LOGGER.info("Shielded native library unavailable: {}", failureReason);
				return false;
			}

			try {
				System.load(candidate.toAbsolutePath().toString());
				String version = nativeVersion();
				if (version == null || !version.startsWith(NATIVE_VERSION_PREFIX)) {
					failureReason = "unexpected native version string: " + version;
					LOGGER.warn("Shielded native library rejected: {}", failureReason);
					return false;
				}
				loaded = true;
				failureReason = null;
				LOGGER.info("Loaded shielded native library {} from {}", version, candidate.toAbsolutePath());
			} catch (UnsatisfiedLinkError | SecurityException e) {
				failureReason = e.getClass().getSimpleName() + ": " + e.getMessage();
				LOGGER.info("Unable to load shielded native library from {}: {}", candidate.toAbsolutePath(), failureReason);
			}
			return loaded;
		}
	}

	/** True only if the library loaded and passed the ABI probe. */
	public static boolean isAvailable() {
		return loaded;
	}

	/** Human-readable reason the library is unavailable, or {@code null} when loaded. */
	public static String getFailureReason() {
		return failureReason;
	}

	/**
	 * Explicit load path, matching the existing {@code LiteWalletJni.loadLibraryFrom} pattern.
	 * Intended for tests and tools that stage the native library outside the default directory.
	 */
	public static synchronized boolean loadLibraryFrom(Path libPath) {
		if (loaded) {
			return true;
		}
		loadAttempted = true;
		try {
			System.load(libPath.toAbsolutePath().toString());
			String version = nativeVersion();
			if (version == null || !version.startsWith(NATIVE_VERSION_PREFIX)) {
				failureReason = "unexpected native version string: " + version;
				LOGGER.warn("Shielded native library rejected: {}", failureReason);
				return false;
			}
			loaded = true;
			failureReason = null;
			LOGGER.info("Loaded shielded native library {} from {}", version, libPath.toAbsolutePath());
		} catch (UnsatisfiedLinkError | SecurityException e) {
			failureReason = e.getClass().getSimpleName() + ": " + e.getMessage();
			LOGGER.info("Unable to load shielded native library from {}: {}", libPath.toAbsolutePath(), failureReason);
		}
		return loaded;
	}

	/** Platform file name, following the existing ARRR JNI naming convention. */
	public static String getLibraryFilename() {
		String osName = System.getProperty("os.name");
		String osArchitecture = System.getProperty("os.arch");
		if (osName == null || osArchitecture == null) {
			return null;
		}

		if (osName.equals("Mac OS X") && osArchitecture.equals("x86_64")) {
			return "libshielded-macos-x86_64.dylib";
		} else if (osName.equals("Mac OS X") && osArchitecture.equals("aarch64")) {
			return "libshielded-macos-aarch64.dylib";
		} else if (osName.equals("Linux") && osArchitecture.equals("aarch64")) {
			return "libshielded-linux-aarch64.so";
		} else if (osName.equals("Linux") && osArchitecture.equals("amd64")) {
			return "libshielded-linux-x86_64.so";
		} else if (osName.contains("Windows") && osArchitecture.equals("amd64")) {
			return "libshielded-windows-x86_64.dll";
		}

		return null;
	}

	private static Path locateLibrary() {
		String explicit = Settings.getInstance().getShieldedLibraryPath();
		if (explicit != null && !explicit.isBlank()) {
			Path explicitPath = Paths.get(explicit);
			if (Files.isRegularFile(explicitPath)) {
				return explicitPath;
			}
			LOGGER.warn("Shielded native library path setting does not exist: {}", explicit);
		}

		String filename = getLibraryFilename();
		if (filename == null) {
			return null;
		}

		// Delivered externally next to the Core jar / working directory, as with ARRR JNI.
		Path defaultPath = Paths.get("shielded", "lib", filename);
		if (Files.isRegularFile(defaultPath)) {
			return defaultPath;
		}

		return null;
	}

	/** Diagnostic native version string; requires a loaded library. */
	public static String version() {
		ensureLoaded();
		return loaded ? nativeVersion() : null;
	}

	/** Highest supported QSVP payload version. */
	public static int payloadProtocolVersion() {
		return PROTOCOL_VERSION;
	}

	/** Native ABI version. */
	public static int abiVersion() {
		return ABI_VERSION;
	}

	/** Parse-only action count; no cryptographic verification. */
	public static int actionCount(byte[] payload) {
		ensureLoaded();
		if (!loaded || payload == null) {
			return -1;
		}
		return nativeParseOnly(payload);
	}

	/**
	 * Envelope-only value balance (i64 LE at bytes 4..12). No cryptographic checks; use only
	 * for fast rejection or indexing after an envelope-shape check.
	 */
	public static long valueBalance(byte[] payload) {
		if (payload == null || payload.length < 44) {
			return 0L;
		}
		long value = 0L;
		for (int i = 0; i < 8; i++) {
			value |= ((long) (payload[4 + i] & 0xFF)) << (8 * i);
		}
		return value;
	}

	/** Envelope-only anchor bytes (bytes 12..44). */
	public static byte[] anchor(byte[] payload) {
		if (payload == null || payload.length < 44) {
			return null;
		}
		return Arrays.copyOfRange(payload, 12, 44);
	}

	/** Envelope-only nullifiers, one 32-byte array per action (action size 820 bytes). */
	public static byte[][] nullifiers(byte[] payload) {
		if (payload == null || payload.length < 44) {
			return null;
		}
		int actions = payload[2] & 0xFF;
		if (actions == 0 || payload.length < 44 + actions * 820) {
			return null;
		}
		byte[][] nullifiers = new byte[actions][32];
		for (int i = 0; i < actions; i++) {
			System.arraycopy(payload, 44 + i * 820, nullifiers[i], 0, 32);
		}
		return nullifiers;
	}

	/**
	 * Verify a shielded payload for a 32-byte sighash. Returns {@code true} only when the
	 * envelope, proof, spend-auth signatures and binding signature are all valid.
	 */
	public static boolean verify(byte[] payload, byte[] sighash) {
		ensureLoaded();
		if (!loaded || payload == null || sighash == null || sighash.length != 32) {
			return false;
		}
		return nativeVerify(payload, sighash) == 0;
	}

	/** Proof-only verification, for benchmark/optimisation paths. Not a substitute for {@link #verify}. */
	public static boolean verifyProof(byte[] payload) {
		ensureLoaded();
		if (!loaded || payload == null) {
			return false;
		}
		return nativeVerifyProofOnly(payload) == 0;
	}

	/**
	 * Structured verification used by consensus validation. Never throws for malformed payloads;
	 * returns {@link VerifyResult#UNAVAILABLE} when the native library is not loaded.
	 */
	public static VerifyResult verifyResult(byte[] payload, byte[] sighash) {
		ensureLoaded();
		if (!loaded || payload == null || sighash == null || sighash.length != 32) {
			return VerifyResult.UNAVAILABLE;
		}
		int code = nativeVerifyResult(payload, sighash);
		if (code < 0) {
			return VerifyResult.MALFORMED;
		}
		return VerifyResult.fromNativeCode(code);
	}

	/**
	 * Verify a batch of payloads in a single native call. Returns the index of the first
	 * failing payload, {@link #BATCH_ALL_OK} when all verify, {@link #BATCH_ARGUMENT_ERROR}
	 * or {@link #BATCH_UNAVAILABLE}.
	 */
	public static int verifyBatch(byte[][] payloads, byte[][] sighashes) {
		ensureLoaded();
		if (!loaded) {
			return BATCH_UNAVAILABLE;
		}
		if (payloads == null || sighashes == null || payloads.length != sighashes.length) {
			return BATCH_ARGUMENT_ERROR;
		}
		byte[][] payloadCopy = new byte[payloads.length][];
		byte[][] sighashCopy = new byte[sighashes.length][];
		for (int i = 0; i < payloads.length; i++) {
			if (payloads[i] == null || sighashes[i] == null || sighashes[i].length != 32) {
				return BATCH_ARGUMENT_ERROR;
			}
			payloadCopy[i] = payloads[i];
			sighashCopy[i] = sighashes[i];
		}
		return nativeVerifyBatch(payloadCopy, sighashCopy);
	}

	/** Canonical empty frontier serialization, or null when unavailable. */
	public static byte[] treeEmptyFrontier() {
		ensureLoaded();
		if (!loaded) {
			return null;
		}
		return nativeTreeEmptyFrontier();
	}

	/** Empty-tree root (32 bytes), or null when unavailable. */
	public static byte[] treeDefaultRoot() {
		ensureLoaded();
		if (!loaded) {
			return null;
		}
		return nativeTreeDefaultRoot();
	}

	/** Append commitment bytes (each 32 bytes) to a serialized frontier; null on failure. */
	public static byte[] treeAppend(byte[] frontier, byte[][] commitments) {
		ensureLoaded();
		if (!loaded || frontier == null || commitments == null) {
			return null;
		}
		return nativeTreeAppend(frontier, commitments);
	}

	/** Root of the tree represented by a serialized frontier (32 bytes), or null on failure. */
	public static byte[] treeRoot(byte[] frontier) {
		ensureLoaded();
		if (!loaded || frontier == null) {
			return null;
		}
		return nativeTreeRoot(frontier);
	}

	/** Number of leaves in a serialized frontier, or -1 on failure. */
	public static long treeSize(byte[] frontier) {
		ensureLoaded();
		if (!loaded || frontier == null) {
			return -1L;
		}
		return nativeTreeSize(frontier);
	}

	/** Test-only: clear the deterministic native test wallet. */
	public static void testReset() {
		ensureLoaded();
		if (loaded) {
			nativeTestReset();
		}
	}

	/**
	 * Test-only: build a SHIELD payload for the test wallet. {@code outerSigningPrefix} is the
	 * Qortal outer signing bytes including the payload-length prefix.
	 */
	public static byte[] testShield(int walletId, long value, byte[] outerSigningPrefix) {
		ensureLoaded();
		if (!loaded || outerSigningPrefix == null) {
			return null;
		}
		return nativeTestShield(walletId, value, outerSigningPrefix);
	}

	/**
	 * Test-only: build a SHIELDED_PAYMENT (unshieldValue == 0) or UNSHIELD (unshieldValue > 0)
	 * payload spending a stored test-wallet note.
	 */
	public static byte[] testSpend(int walletId, int noteIndex, long outputValue, int recipientWalletId,
			long unshieldValue, byte[] outerSigningPrefix) {
		ensureLoaded();
		if (!loaded || outerSigningPrefix == null) {
			return null;
		}
		return nativeTestSpend(walletId, noteIndex, outputValue, recipientWalletId, unshieldValue, outerSigningPrefix);
	}

	// Envelope accessors used by consensus validation.

	/** Payload envelope version byte (offset 0), or -1 when unavailable. */
	public static int payloadVersion(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE) {
			return -1;
		}
		return payload[0] & 0xFF;
	}

	/** Bundle version byte (offset 1), or -1 when unavailable. */
	public static int bundleVersionByte(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE) {
			return -1;
		}
		return payload[1] & 0xFF;
	}

	/** Action count byte (offset 2), or -1 when unavailable. */
	public static int actionCountByte(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE) {
			return -1;
		}
		return payload[2] & 0xFF;
	}

	/** Flags byte (offset 3), or -1 when unavailable. */
	public static int flagsByte(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE) {
			return -1;
		}
		return payload[3] & 0xFF;
	}

	/** True when the envelope's flags byte has the "spends enabled" bit (bit 0) set. */
	public static boolean spendsEnabled(byte[] payload) {
		int flags = flagsByte(payload);
		return flags >= 0 && (flags & 0x01) != 0;
	}

	/** True when the envelope's flags byte has the "outputs enabled" bit (bit 1) set. */
	public static boolean outputsEnabled(byte[] payload) {
		int flags = flagsByte(payload);
		return flags >= 0 && (flags & 0x02) != 0;
	}

	/** Expected serialized payload size for a given action count and proof length. */
	public static int expectedPayloadSize(int actionCount, int proofLength) {
		return HEADER_SIZE + actionCount * ACTION_SIZE + actionCount * 64 + 64 + 4 + proofLength;
	}

	private static void ensureLoaded() {
		if (!loadAttempted) {
			load();
		}
	}

	/**
	 * Feature-gate helper: returns true when the shielded value pool is active at the supplied
	 * block height. The mainnet configuration keeps the trigger at
	 * {@link #DISABLED_FEATURE_TRIGGER_HEIGHT}.
	 */
	public static boolean isFeatureActiveAtHeight(long blockHeight) {
		return blockHeight >= org.qortal.block.BlockChain.getInstance().getShieldedValuePoolHeight();
	}

	/** Fixed-size constant helper used by unit tests to sanity-check the payload envelope header. */
	public static int headerSize() {
		return 44;
	}

	/** Defensive copy helper for JNI byte arrays. */
	static byte[] copy(byte[] input) {
		return input == null ? null : Arrays.copyOf(input, input.length);
	}
}
