package org.qortal.test.arbitrary;

import com.google.common.primitives.Longs;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.misc.Service;
import org.qortal.block.BlockChain;
import org.qortal.data.PaymentData;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.group.Group;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.transaction.ArbitraryTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.transform.TransformationException;
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.NTP;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * Covers the transaction version 6 arbitrary data size field: 8-byte wire encoding,
 * and the size validation rules that apply from version 6 onwards.
 */
public class ArbitraryTransactionSizeTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@After
	public void afterTest() throws DataException {
		Common.orphanCheck();
	}

	@Test
	public void testVersion6LargeSizeSerializationRoundTrip() throws DataException, IOException, IllegalAccessException, TransformationException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			final long size = 5_000_000_000L; // Larger than the maximum signed 32-bit value

			ArbitraryTransactionData transactionData = buildTransactionData(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, size);
			Transaction transaction = Transaction.fromData(repository, transactionData);
			transaction.sign(alice);

			final int claimedLength = TransactionTransformer.getDataLength(transactionData);
			byte[] serialized = TransactionTransformer.toBytes(transactionData);
			assertEquals("Serialized v6 arbitrary transaction length differs from declared length", claimedLength, serialized.length);

			ArbitraryTransactionData deserialized = (ArbitraryTransactionData) TransactionTransformer.fromBytes(serialized);
			assertEquals(6, deserialized.getVersion());
			assertEquals("v6 size should survive serialization unchanged", size, deserialized.getSize());

			assertArrayEquals("Signature should survive round-trip unchanged",
					transactionData.getSignature(), deserialized.getSignature());

			// Re-signing the deserialized bytes must produce the same signature
			Transaction deserializedTransaction = Transaction.fromData(repository, deserialized);
			deserializedTransaction.sign(alice);
			assertArrayEquals("Re-signed v6 transaction signature differs",
					transactionData.getSignature(), deserialized.getSignature());
		}
	}

	@Test
	public void testVersion5SizeEncodingUnchanged() throws DataException, IOException, IllegalAccessException, TransformationException {
		long previousV6Timestamp = setTransactionV6Timestamp(9999999999999L);
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			final long size = 2_000_000_000L; // Fits in a signed 32-bit int

			ArbitraryTransactionData transactionData = buildTransactionData(repository, alice, 5,
					ArbitraryTransactionData.DataType.DATA_HASH, size);
			Transaction transaction = Transaction.fromData(repository, transactionData);
			transaction.sign(alice);

			byte[] serializedV5 = TransactionTransformer.toBytes(transactionData);
			ArbitraryTransactionData deserialized = (ArbitraryTransactionData) TransactionTransformer.fromBytes(serializedV5);
			assertEquals(5, deserialized.getVersion());
			assertEquals("v5 size should survive serialization unchanged", size, deserialized.getSize());

			// Compare against a v6 encoding of the same logical transaction: the size field is 4 bytes wider in v6
			setTransactionV6Timestamp(0L);
			ArbitraryTransactionData v6TransactionData = buildTransactionData(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, size);
			Transaction.fromData(repository, v6TransactionData).sign(alice);
			byte[] serializedV6 = TransactionTransformer.toBytes(v6TransactionData);
			assertEquals("v6 serialization should be 4 bytes longer than v5", serializedV5.length + 4, serializedV6.length);
		} finally {
			setTransactionV6Timestamp(previousV6Timestamp);
		}
	}

	@Test
	public void testVersion6SizeValidation() throws DataException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			// Negative sizes are rejected
			assertEquals(ValidationResult.INVALID_DATA_LENGTH, validate(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, -1L));

			// Size above the consensus cap is rejected
			assertEquals(ValidationResult.INVALID_DATA_LENGTH, validate(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, ArbitraryDataFile.MAX_FILE_SIZE + 1));

			// Size at the consensus cap is allowed
			assertEquals(ValidationResult.OK, validate(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, ArbitraryDataFile.MAX_FILE_SIZE));

			// Sizes above the legacy 2 GiB limit are allowed for v6
			assertEquals(ValidationResult.OK, validate(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, 3_000_000_000L));
		}
	}

	@Test
	public void testVersion5SizeValidationUnchanged() throws DataException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			// Legacy negative size on RAW_DATA keeps being accepted (historical replay)
			assertEquals(ValidationResult.OK, validate(repository, alice, 5,
					ArbitraryTransactionData.DataType.RAW_DATA, -1407093152L));

			// Legacy RAW_DATA size above 2 GiB is rejected
			assertEquals(ValidationResult.INVALID_DATA_LENGTH, validate(repository, alice, 5,
					ArbitraryTransactionData.DataType.RAW_DATA, ArbitraryDataFile.MAX_FILE_SIZE_V5 + 1));

			// Legacy DATA_HASH size is not checked (unchanged historical behaviour)
			assertEquals(ValidationResult.OK, validate(repository, alice, 5,
					ArbitraryTransactionData.DataType.DATA_HASH, 3_000_000_000L));
		}
	}

	@Test
	public void testVersion5HistoricalNegativeSizeRoundTrips() throws Exception {
		// Disable the v6 trigger so these transactions derive version 5 from their timestamps.
		long previousV6Timestamp = setTransactionV6Timestamp(9999999999999L);
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			ArbitraryTransactionData transactionData = buildTransactionData(alice, 5,
					ArbitraryTransactionData.DataType.RAW_DATA, -1407093152L);
			assertEquals(5, Transaction.getVersionByTimestamp(transactionData.getTimestamp()));

			new ArbitraryTransaction(repository, transactionData).sign(alice);
			byte[] serialized = TransactionTransformer.toBytes(transactionData);
			ArbitraryTransactionData deserialized = (ArbitraryTransactionData) TransactionTransformer.fromBytes(serialized);

			assertEquals(5, deserialized.getVersion());
			assertEquals("Historical negative size must survive v5 serialization unchanged",
					-1407093152L, deserialized.getSize());
		} finally {
			setTransactionV6Timestamp(previousV6Timestamp);
		}
	}

	@Test
	public void testVersion5SerializationRejectsOutOfRangeSize() throws Exception {
		// Disable the v6 trigger so the transaction derives version 5 from its timestamp.
		long previousV6Timestamp = setTransactionV6Timestamp(9999999999999L);
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			// A v5 size above Integer.MAX_VALUE would silently truncate to a negative int without the guard.
			ArbitraryTransactionData oversized = buildTransactionData(alice, 5,
					ArbitraryTransactionData.DataType.RAW_DATA, (long) Integer.MAX_VALUE + 1L);
			TransactionTransformer.toBytes(oversized);
			throw new AssertionError("Expected TransformationException for out-of-range v5 size");
		} catch (TransformationException expected) {
			// Expected
		} finally {
			setTransactionV6Timestamp(previousV6Timestamp);
		}

		// Version 6 accepts the same value because its size field is 64-bit.
		// Enable the v6 trigger so the timestamp derives version 6 during deserialization too.
		long v6PreviousTimestamp = setTransactionV6Timestamp(0L);
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			ArbitraryTransactionData v6Data = buildTransactionData(alice, 6,
					ArbitraryTransactionData.DataType.RAW_DATA, (long) Integer.MAX_VALUE + 1L);
			new ArbitraryTransaction(repository, v6Data).sign(alice);
			byte[] serialized = TransactionTransformer.toBytes(v6Data);
			ArbitraryTransactionData deserialized = (ArbitraryTransactionData) TransactionTransformer.fromBytes(serialized);
			assertEquals((long) Integer.MAX_VALUE + 1L, deserialized.getSize());
		} finally {
			setTransactionV6Timestamp(v6PreviousTimestamp);
		}
	}

	@Test
	public void testVersion6FixedSigningBytesAndSerializedBytes() throws Exception {
		// Fixed expected wire bytes for one v6 publish, including the bytes covered by the signature.
		long previousV6Timestamp = setTransactionV6Timestamp(0L);
		try {
			long timestamp = 1_700_000_000_000L;
			byte[] reference = new byte[64];
			for (int i = 0; i < reference.length; i++) reference[i] = (byte) i;
			byte[] publicKey = new byte[32];
			for (int i = 0; i < publicKey.length; i++) publicKey[i] = (byte) (i + 100);
			byte[] data = new byte[] { 1, 2, 3, 4, 5 };
			byte[] metadataHash = null;
			long size = 5_000_000_000L;
			long fee = 10_000_000L;

			BaseTransactionData base = new BaseTransactionData(timestamp, Group.NO_GROUP, reference, publicKey, fee,
					null, null, null, null);
			ArbitraryTransactionData txData = new ArbitraryTransactionData(base, 6, Service.ARBITRARY_DATA.value,
					7, size, null, null, ArbitraryTransactionData.Method.PUT, null,
					ArbitraryTransactionData.Compression.ZIP, data, ArbitraryTransactionData.DataType.RAW_DATA,
					metadataHash, new ArrayList<>());

			String expectedSigningHex =
					"0000000a" + // transaction type ARBITRARY
					"0000018bcfe56800" + // timestamp
					"00000000" + // txGroupId
					"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f" + // reference
					"6465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f80818283" + // creator public key
					"00000007" + // nonce
					"00000000" + "00000000" + // name length + identifier length
					"00000000" + "00000000" + // method + secret length
					"00000001" + // compression ZIP
					"00000000" + // payments
					"00000064" + // service ARBITRARY_DATA (100)
					"00000005" + // data length
					"74f81fe167d99b4cb41d6d0ccda82278caee9f3e2f25d5e5a3936ff3dcec60d0" + // SHA-256 of RAW_DATA payload
					"000000012a05f200" + // size as 8 bytes (v6)
					"00000000" + // metadata hash length
					"0000000000989680"; // fee

			// The signature covers everything above.
			byte[] signing = TransactionTransformer.toBytesForSigning(txData);
			assertEquals(expectedSigningHex, bytesToHex(signing));
			assertEquals(expectedSigningHex.length() / 2, signing.length);

			// Serialized bytes carry the isRaw byte and raw data instead of the digest used for signing.
			txData.setSignature(new byte[64]);
			byte[] serialized = TransactionTransformer.toBytes(txData);
			String expectedSerializedHex =
					"0000000a" + // transaction type ARBITRARY
					"0000018bcfe56800" + // timestamp
					"00000000" + // txGroupId
					"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f" + // reference
					"6465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f80818283" + // creator public key
					"00000007" + // nonce
					"00000000" + "00000000" + // name length + identifier length
					"00000000" + "00000000" + // method + secret length
					"00000001" + // compression ZIP
					"00000000" + // payments
					"00000064" + // service ARBITRARY_DATA (100)
					"01" + // RAW_DATA flag
					"00000005" + // data length
					"0102030405" + // raw data
					"000000012a05f200" + // size as 8 bytes (v6)
					"00000000" + // metadata hash length
					"0000000000989680" + // fee
					"0000000000000000000000000000000000000000000000000000000000000000" +
					"0000000000000000000000000000000000000000000000000000000000000000"; // zero signature
			assertEquals(238, serialized.length);
			assertEquals(expectedSerializedHex, bytesToHex(serialized));
		} finally {
			setTransactionV6Timestamp(previousV6Timestamp);
		}
	}

	@Test
	public void testVersion6LargeSizeSurvivesDatabaseRoundTrip() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			ArbitraryTransactionData txData = buildTransactionData(repository, alice, 6,
					ArbitraryTransactionData.DataType.DATA_HASH, 3_000_000_000L);
			txData.setSignature(new byte[64]);
			new java.util.Random(1).nextBytes(txData.getSignature());
			txData.setApprovalStatus(Transaction.ApprovalStatus.NOT_REQUIRED);

			repository.getTransactionRepository().save(txData);
			repository.saveChanges();

			ArbitraryTransactionData stored = repository.getArbitraryRepository().getSingleTransactionBySignature(txData.getSignature());
			assertEquals(6, stored.getVersion());
			assertEquals(3_000_000_000L, stored.getSize());
		}
	}

	private static String bytesToHex(byte[] bytes) {
		StringBuilder builder = new StringBuilder(bytes.length * 2);
		for (byte b : bytes)
			builder.append(String.format("%02x", b));
		return builder.toString();
	}

	private static ArbitraryTransactionData buildTransactionData(PrivateKeyAccount account, int version,
			ArbitraryTransactionData.DataType dataType, long size) throws DataException, IOException {
		long timestamp = NTP.getTime();
		byte[] lastReference = new byte[64];
		new Random().nextBytes(lastReference);

		BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, Group.NO_GROUP,
				lastReference, account.getPublicKey(), 0L, null);

		byte[] data;
		if (dataType == ArbitraryTransactionData.DataType.RAW_DATA) {
			data = new byte[] { 1, 2, 3 };
		} else {
			data = new byte[32];
			new Random().nextBytes(data);
		}

		List<PaymentData> payments = new ArrayList<>();

		return new ArbitraryTransactionData(baseTransactionData, version, Service.ARBITRARY_DATA.value, 0, size,
				null, null, ArbitraryTransactionData.Method.PUT, null, ArbitraryTransactionData.Compression.ZIP,
				data, dataType, null, payments);
	}

	private static ArbitraryTransactionData buildTransactionData(Repository repository, PrivateKeyAccount account, int version,
			ArbitraryTransactionData.DataType dataType, long size) throws DataException, IOException {
		long timestamp = NTP.getTime();
		byte[] lastReference = new byte[64];
		new Random().nextBytes(lastReference);

		BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, Group.NO_GROUP,
				lastReference, account.getPublicKey(), 0L, null);

		byte[] data;
		if (dataType == ArbitraryTransactionData.DataType.RAW_DATA) {
			data = new byte[] { 1, 2, 3 };
		} else {
			data = new byte[32];
			new Random().nextBytes(data);
		}

		List<PaymentData> payments = new ArrayList<>();

		return new ArbitraryTransactionData(baseTransactionData, version, Service.ARBITRARY_DATA.value, 0, size,
				null, null, ArbitraryTransactionData.Method.PUT, null, ArbitraryTransactionData.Compression.ZIP,
				data, dataType, null, payments);
	}

	private static ValidationResult validate(Repository repository, PrivateKeyAccount account, int version,
			ArbitraryTransactionData.DataType dataType, long size) throws DataException, IOException {
		ArbitraryTransactionData transactionData = buildTransactionData(repository, account, version, dataType, size);
		return new ArbitraryTransaction(repository, transactionData).isValid();
	}

	@SuppressWarnings("unchecked")
	private static long setTransactionV6Timestamp(long timestamp) throws IllegalAccessException {
		Map<String, Long> featureTriggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		String featureTrigger = BlockChain.FeatureTrigger.transactionV6Timestamp.name();
		long previousTimestamp = featureTriggers.get(featureTrigger);
		featureTriggers.put(featureTrigger, timestamp);
		return previousTimestamp;
	}

}
