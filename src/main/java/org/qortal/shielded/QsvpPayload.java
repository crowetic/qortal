package org.qortal.shielded;

import java.util.Arrays;

/**
 * Helpers for the Qortal Shielded Value Pool (QSVP) payload envelope v1.
 *
 * <p>Envelope layout (see {@code docs/Anon QORT/phase2-shielded-pool-design.md} §4):
 * <pre>
 *   u8  payload_version (=1)
 *   u8  bundle_version_byte (=2 => orchard_v2)
 *   u8  n_actions (1..=MAX_ACTIONS)
 *   u8  flags (bit 0 = spends enabled, bit 1 = outputs enabled)
 *   i64 value_balance (little-endian)
 *   [u8; 32] anchor
 *   n * ACTION_SIZE bytes of action effecting data (nf, rk, cmx, epk, cv_net, enc, out)
 *   n * 64 bytes spend-auth signatures
 *   64 byte binding signature
 *   u32 LE proof_length
 *   proof_length bytes proof
 * </pre>
 *
 * <p>These helpers only inspect the envelope; cryptographic validity is checked by
 * {@link ShieldedNative#verifyResult(byte[], byte[])}.
 */
public final class QsvpPayload {

	/** QSVP payload envelope version implemented by the node. */
	public static final int PAYLOAD_VERSION = 1;

	/** Orchard bundle version byte for the pinned {@code orchard_v2} bundle format. */
	public static final int BUNDLE_VERSION_ORCHARD_V2 = 2;

	/** Maximum number of Orchard actions in a single payload. */
	public static final int MAX_ACTIONS = ShieldedNative.MAX_ACTIONS;

	/** Payload header size in bytes. */
	public static final int HEADER_SIZE = ShieldedNative.HEADER_SIZE;

	/** Per-action effecting-data size in bytes. */
	public static final int ACTION_SIZE = ShieldedNative.ACTION_SIZE;

	/** Maximum serialized payload size accepted by the node. */
	public static final int MAX_PAYLOAD_SIZE = ShieldedNative.MAX_PAYLOAD_SIZE;

	/** Flags bit 0: bundle spends are enabled. */
	public static final int FLAG_SPENDS_ENABLED = 0x01;

	/** Flags bit 1: bundle outputs are enabled. */
	public static final int FLAG_OUTPUTS_ENABLED = 0x02;

	private static final int SPEND_AUTH_SIG_SIZE = 64;
	private static final int BINDING_SIG_SIZE = 64;
	private static final int PROOF_LENGTH_SIZE = 4;

	private QsvpPayload() {
	}

	/**
	 * Expected canonical proof size for {@code actionCount} actions:
	 * {@code 2720 + 2272 * actionCount} bytes (Orchard circuit FixedPostNu6_2).
	 */
	public static int expectedProofSize(int actionCount) {
		return 2720 + 2272 * actionCount;
	}

	/** Expected total serialized payload size for {@code actionCount} actions. */
	public static int expectedPayloadSize(int actionCount) {
		return HEADER_SIZE
				+ actionCount * ACTION_SIZE
				+ actionCount * SPEND_AUTH_SIG_SIZE
				+ BINDING_SIG_SIZE
				+ PROOF_LENGTH_SIZE
				+ expectedProofSize(actionCount);
	}

	/** Envelope payload version byte, or -1 if the array is too short. */
	public static int payloadVersion(byte[] payload) {
		return payload == null || payload.length < HEADER_SIZE ? -1 : payload[0] & 0xFF;
	}

	/** Envelope bundle version byte, or -1 if the array is too short. */
	public static int bundleVersion(byte[] payload) {
		return payload == null || payload.length < HEADER_SIZE ? -1 : payload[1] & 0xFF;
	}

	/** Envelope action count, or -1 if the array is too short. */
	public static int actionCount(byte[] payload) {
		return payload == null || payload.length < HEADER_SIZE ? -1 : payload[2] & 0xFF;
	}

	/** Envelope flags byte, or -1 if the array is too short. */
	public static int flags(byte[] payload) {
		return payload == null || payload.length < HEADER_SIZE ? -1 : payload[3] & 0xFF;
	}

	/** True when the envelope flags have the spends-enabled bit set. */
	public static boolean spendsEnabled(byte[] payload) {
		int flags = flags(payload);
		return flags >= 0 && (flags & FLAG_SPENDS_ENABLED) != 0;
	}

	/** True when the envelope flags have the outputs-enabled bit set. */
	public static boolean outputsEnabled(byte[] payload) {
		int flags = flags(payload);
		return flags >= 0 && (flags & FLAG_OUTPUTS_ENABLED) != 0;
	}

	/** Envelope value balance (i64 LE, bytes 4..12), or 0 if the array is too short. */
	public static long valueBalance(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE) {
			return 0L;
		}
		long value = 0L;
		for (int i = 0; i < 8; i++) {
			value |= ((long) (payload[4 + i] & 0xFF)) << (8 * i);
		}
		return value;
	}

	/** Envelope anchor (32 bytes), or null if the array is too short. */
	public static byte[] anchor(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE) {
			return null;
		}
		return Arrays.copyOfRange(payload, 12, 44);
	}

	/**
	 * Structural envelope check (no cryptography): version, bundle version, action count,
	 * canonical proof length and exact total size. Does not check flags representability or
	 * field canonicality (the native parser classifies those).
	 */
	public static boolean isWellFormedShape(byte[] payload) {
		if (payload == null || payload.length < HEADER_SIZE || payload.length > MAX_PAYLOAD_SIZE) {
			return false;
		}
		if ((payload[0] & 0xFF) != PAYLOAD_VERSION) {
			return false;
		}
		if ((payload[1] & 0xFF) != BUNDLE_VERSION_ORCHARD_V2) {
			return false;
		}
		int actionCount = payload[2] & 0xFF;
		if (actionCount == 0 || actionCount > MAX_ACTIONS) {
			return false;
		}
		int proofLengthOffset = HEADER_SIZE
				+ actionCount * ACTION_SIZE
				+ actionCount * SPEND_AUTH_SIG_SIZE
				+ BINDING_SIG_SIZE;
		if (payload.length < proofLengthOffset + PROOF_LENGTH_SIZE) {
			return false;
		}
		int proofLength = (payload[proofLengthOffset] & 0xFF)
				| ((payload[proofLengthOffset + 1] & 0xFF) << 8)
				| ((payload[proofLengthOffset + 2] & 0xFF) << 16)
				| ((payload[proofLengthOffset + 3] & 0xFF) << 24);
		if (proofLength != expectedProofSize(actionCount)) {
			return false;
		}
		return payload.length == proofLengthOffset + PROOF_LENGTH_SIZE + proofLength;
	}

	/** Envelope-only nullifiers, one 32-byte array per action (offset 44 + i*820). */
	public static byte[][] nullifiers(byte[] payload) {
		int actionCount = actionCount(payload);
		if (actionCount <= 0 || actionCount > MAX_ACTIONS
				|| payload.length < HEADER_SIZE + actionCount * ACTION_SIZE) {
			return null;
		}
		byte[][] nullifiers = new byte[actionCount][32];
		for (int i = 0; i < actionCount; i++) {
			System.arraycopy(payload, HEADER_SIZE + i * ACTION_SIZE, nullifiers[i], 0, 32);
		}
		return nullifiers;
	}

	/** Envelope-only extracted note commitments (cmx), one 32-byte array per action. */
	public static byte[][] commitments(byte[] payload) {
		int actionCount = actionCount(payload);
		if (actionCount <= 0 || actionCount > MAX_ACTIONS
				|| payload.length < HEADER_SIZE + actionCount * ACTION_SIZE) {
			return null;
		}
		byte[][] commitments = new byte[actionCount][32];
		for (int i = 0; i < actionCount; i++) {
			int cmxOffset = HEADER_SIZE + i * ACTION_SIZE + 64;
			System.arraycopy(payload, cmxOffset, commitments[i], 0, 32);
		}
		return commitments;
	}

	/**
	 * The payload prefix covered by the QSVP sighash: header plus all action effecting data
	 * (excludes spend-auth signatures, binding signature and proof).
	 */
	public static byte[] effectingPrefix(byte[] payload) {
		int actionCount = actionCount(payload);
		if (actionCount <= 0 || actionCount > MAX_ACTIONS) {
			return null;
		}
		int prefixLength = HEADER_SIZE + actionCount * ACTION_SIZE;
		if (payload.length < prefixLength) {
			return null;
		}
		return Arrays.copyOfRange(payload, 0, prefixLength);
	}
}
