package org.qortal.transform.transaction;

import com.google.common.primitives.Ints;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.shielded.QsvpPayload;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transform.TransformationException;
import org.qortal.utils.Serialization;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Transformer for {@code SHIELD} (T→S) transactions.
 *
 * <p>Wire layout: common bytes, u32 big-endian payloadLength, payload bytes, i64 fee,
 * 64-byte outer signature (omitted for signing).
 */
public class ShieldTransactionTransformer extends TransactionTransformer {

	private static final int PAYLOAD_LENGTH_LENGTH = INT_LENGTH;

	protected static final TransactionLayout layout;

	static {
		layout = new TransactionLayout();
		layout.add("txType: " + TransactionType.SHIELD.valueString, TransformationType.INT);
		layout.add("timestamp", TransformationType.TIMESTAMP);
		layout.add("transaction's groupID", TransformationType.INT);
		layout.add("reference", TransformationType.SIGNATURE);
		layout.add("sender's public key", TransformationType.PUBLIC_KEY);
		layout.add("QSVP payload length", TransformationType.INT);
		layout.add("QSVP payload", TransformationType.DATA);
		layout.add("fee", TransformationType.AMOUNT);
		layout.add("signature", TransformationType.SIGNATURE);
	}

	public static TransactionData fromByteBuffer(ByteBuffer byteBuffer) throws TransformationException {
		long timestamp = byteBuffer.getLong();

		int txGroupId = byteBuffer.getInt();

		byte[] reference = new byte[REFERENCE_LENGTH];
		byteBuffer.get(reference);

		byte[] senderPublicKey = Serialization.deserializePublicKey(byteBuffer);

		int payloadLength = byteBuffer.getInt();
		if (payloadLength <= 0 || payloadLength > QsvpPayload.MAX_PAYLOAD_SIZE)
			throw new TransformationException("ShieldTransaction payload length invalid: " + payloadLength);

		byte[] payload = new byte[payloadLength];
		byteBuffer.get(payload);

		long fee = byteBuffer.getLong();

		byte[] signature = new byte[SIGNATURE_LENGTH];
		byteBuffer.get(signature);

		BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, senderPublicKey, fee, signature);

		return new ShieldTransactionData(baseTransactionData, payload, QsvpPayload.valueBalance(payload));
	}

	public static int getDataLength(TransactionData transactionData) throws TransformationException {
		ShieldTransactionData shieldTransactionData = (ShieldTransactionData) transactionData;

		byte[] payload = shieldTransactionData.getPayload();
		if (payload == null || payload.length > QsvpPayload.MAX_PAYLOAD_SIZE)
			throw new TransformationException("ShieldTransaction payload missing or too large");

		return getBaseLength(transactionData) + PAYLOAD_LENGTH_LENGTH + payload.length;
	}

	public static byte[] toBytes(TransactionData transactionData) throws TransformationException {
		try {
			ShieldTransactionData shieldTransactionData = (ShieldTransactionData) transactionData;

			byte[] payload = shieldTransactionData.getPayload();
			if (payload == null || payload.length > QsvpPayload.MAX_PAYLOAD_SIZE)
				throw new TransformationException("ShieldTransaction payload missing or too large");

			ByteArrayOutputStream bytes = new ByteArrayOutputStream();

			transformCommonBytes(transactionData, bytes);

			bytes.write(Ints.toByteArray(payload.length));
			bytes.write(payload);

			bytes.write(com.google.common.primitives.Longs.toByteArray(shieldTransactionData.getFee()));

			if (shieldTransactionData.getSignature() != null)
				bytes.write(shieldTransactionData.getSignature());

			return bytes.toByteArray();
		} catch (IOException | ClassCastException e) {
			throw new TransformationException(e);
		}
	}

}
