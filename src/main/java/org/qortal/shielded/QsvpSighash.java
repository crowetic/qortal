package org.qortal.shielded;

import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.TransactionData;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transform.TransformationException;
import org.qortal.utils.Serialization;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Computes the QSVP transaction sighash (see
 * {@code docs/Anon QORT/phase2-shielded-pool-design.md} §5).
 *
 * <pre>
 *   sighash = SHA-256(
 *       "QortalQSVP-v1" (13 ASCII bytes, no NUL)
 *       || outerSigningBytes
 *       || payload[0 .. HEADER_SIZE + n_actions * ACTION_SIZE]
 *   )
 * </pre>
 *
 * <p>{@code outerSigningBytes} is the transaction wire bytes written before the payload,
 * including the big-endian {@code payloadLength} prefix: transaction type, timestamp,
 * txGroupId, reference, creator public key, and (UNSHIELD only) the 25-byte recipient.
 * The signed prefix excludes the outer Ed25519 signature and the Orchard authorizing data
 * (spend-auth signatures, binding signature, proof), which breaks the circular dependency
 * between the outer signature and the Orchard signatures.
 */
public final class QsvpSighash {

	/** Domain separation tag (13 ASCII bytes, no NUL terminator). */
	public static final byte[] DOMAIN = new byte[] {
			'Q', 'o', 'r', 't', 'a', 'l', 'Q', 'S', 'V', 'P', '-', 'v', '1'
	};

	private QsvpSighash() {
	}

	/**
	 * Builds the outer signing bytes for a shielded transaction: the exact bytes written by
	 * the transformer before the payload bytes, plus the big-endian {@code payloadLength}
	 * prefix. SHIELDED_PAYMENT and SHIELD have no recipient; UNSHIELD writes the 25-byte
	 * recipient address via {@link Serialization#serializeAddress}.
	 */
	public static byte[] outerSigningBytes(TransactionData transactionData, int payloadLength)
			throws TransformationException {
		try {
			ByteArrayOutputStream bytes = new ByteArrayOutputStream();
			bytes.write(Ints.toByteArray(transactionData.getType().value));
			bytes.write(Longs.toByteArray(transactionData.getTimestamp()));
			bytes.write(Ints.toByteArray(transactionData.getTxGroupId()));
			bytes.write(transactionData.getReference());
			bytes.write(transactionData.getCreatorPublicKey());
			if (transactionData.getType() == TransactionType.UNSHIELD
					&& transactionData.getRecipient() != null) {
				Serialization.serializeAddress(bytes, transactionData.getRecipient());
			}
			bytes.write(Ints.toByteArray(payloadLength));
			return bytes.toByteArray();
		} catch (IOException e) {
			throw new TransformationException("Unable to serialize QSVP outer signing bytes", e);
		}
	}

	/**
	 * Computes the QSVP sighash from pre-built outer signing bytes and the serialized payload.
	 * Returns {@code null} if the payload is too short to contain an action count prefix.
	 */
	public static byte[] compute(byte[] outerSigningBytes, byte[] payload) {
		if (outerSigningBytes == null || payload == null || payload.length < QsvpPayload.HEADER_SIZE) {
			return null;
		}
		int actionCount = payload[2] & 0xFF;
		if (actionCount == 0 || actionCount > QsvpPayload.MAX_ACTIONS) {
			return null;
		}
		int prefixLength = QsvpPayload.HEADER_SIZE + actionCount * QsvpPayload.ACTION_SIZE;
		if (payload.length < prefixLength) {
			return null;
		}
		byte[] input = new byte[DOMAIN.length + outerSigningBytes.length + prefixLength];
		System.arraycopy(DOMAIN, 0, input, 0, DOMAIN.length);
		System.arraycopy(outerSigningBytes, 0, input, DOMAIN.length, outerSigningBytes.length);
		System.arraycopy(payload, 0, input, DOMAIN.length + outerSigningBytes.length, prefixLength);
		return Crypto.digest(input);
	}

	/** Convenience overload: builds outer signing bytes from the transaction data and hashes. */
	public static byte[] compute(TransactionData transactionData, byte[] payload) throws TransformationException {
		if (payload == null) {
			return null;
		}
		return compute(outerSigningBytes(transactionData, payload.length), payload);
	}
}
