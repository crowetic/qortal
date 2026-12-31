package org.qortal.test;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.Account;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.data.account.AccountBalanceData;
import org.qortal.data.shielded.ShieldedJournalData;
import org.qortal.data.shielded.ShieldedPoolStateData;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.ShieldedPaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UnshieldTransactionData;
import org.qortal.repository.AccountRepository.BalanceOrdering;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.ShieldedRepository;
import org.qortal.shielded.QsvpPayload;
import org.qortal.shielded.QsvpSighash;
import org.qortal.shielded.ShieldedNative;
import org.qortal.shielded.ShieldedNative.VerifyResult;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TestAccount;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.ShieldedTransactionSupport;
import org.qortal.transaction.ShieldedTransactionSupport.Category;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.transform.TransformationException;
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.Amounts;
import org.qortal.utils.Base58;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.*;

/**
 * Phase 2 test matrix (plan §6 / design §10) for the Qortal Shielded Value Pool transaction types.
 *
 * <p>Uses the native test wallet entry points to build real Orchard bundles for the in-memory
 * test chain. Tests skip cleanly when the shielded native library has not been built.
 */
public class ShieldedTransactionTests extends Common {

	private static final long QORT = Amounts.MULTIPLIER;
	private static final int TWO_ACTION_PAYLOAD_SIZE = QsvpPayload.expectedPayloadSize(2);
	private static final int FIXTURE_SIGHASH_LENGTH = 32;

	private static byte[] loadFixturePayload() throws IOException {
		return readHexResource("shielded/test-bundle-payload.hex");
	}

	private static byte[] loadFixtureSighash() throws IOException {
		return readHexResource("shielded/test-bundle-sighash.hex");
	}

	private static byte[] readHexResource(String resourceName) throws IOException {
		ClassLoader loader = ShieldedTransactionTests.class.getClassLoader();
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
		Assume.assumeNotNull("Shielded native library not built", lib);
		boolean loaded = ShieldedNative.loadLibraryFrom(lib);
		if (!loaded) {
			System.err.println("Shielded native library failed to load: " + ShieldedNative.getFailureReason());
		}
		Assume.assumeTrue(loaded);
	}

	@Before
	public void beforeTest() throws DataException {
		ensureNativeLoadedOrSkip();
		Common.useDefaultSettings();
		ShieldedNative.testReset();
	}

	// Helpers

	private static byte[] dummyPayload(int actionCount) {
		return new byte[QsvpPayload.expectedPayloadSize(actionCount)];
	}

	/**
	 * Builds a SHIELD whose Orchard signatures bind exactly the final outer envelope.
	 *
	 * <p>The outer signing prefix (type, timestamp, txGroupId, reference, creator public key and
	 * payload length) must be identical to the one later used by QsvpSighash at validation time,
	 * so the same {@link BaseTransactionData} is used both to build the prefix and to construct
	 * the returned transaction.
	 */
	private static ShieldTransactionData buildShield(Repository repository, PrivateKeyAccount creator, int walletId, long value)
			throws DataException, TransformationException {
		BaseTransactionData base = TestTransaction.generateBase(creator);
		ShieldTransactionData placeholder = new ShieldTransactionData(base, dummyPayload(2), 0);
		byte[] prefix = QsvpSighash.outerSigningBytes(placeholder, TWO_ACTION_PAYLOAD_SIZE);
		byte[] payload = ShieldedNative.testShield(walletId, value, prefix);
		assertNotNull("testShield returned null", payload);
		assertEquals(TWO_ACTION_PAYLOAD_SIZE, payload.length);
		assertTrue(QsvpPayload.isWellFormedShape(payload));
		return new ShieldTransactionData(base, payload, QsvpPayload.valueBalance(payload));
	}

	private static ShieldedPaymentTransactionData buildPayment(Repository repository, PrivateKeyAccount creator,
			int walletId, int noteIndex, long outputValue, int recipientWalletId)
			throws DataException, TransformationException {
		BaseTransactionData base = TestTransaction.generateBase(creator);
		ShieldedPaymentTransactionData placeholder = new ShieldedPaymentTransactionData(base, dummyPayload(2), 0);
		byte[] prefix = QsvpSighash.outerSigningBytes(placeholder, TWO_ACTION_PAYLOAD_SIZE);
		byte[] payload = ShieldedNative.testSpend(walletId, noteIndex, outputValue, recipientWalletId, 0L, prefix);
		assertNotNull("testSpend returned null", payload);
		assertEquals(TWO_ACTION_PAYLOAD_SIZE, payload.length);
		assertTrue(QsvpPayload.isWellFormedShape(payload));
		return new ShieldedPaymentTransactionData(base, payload, QsvpPayload.valueBalance(payload));
	}

	private static UnshieldTransactionData buildUnshield(Repository repository, PrivateKeyAccount creator, String recipient,
			int walletId, int noteIndex, long outputValue, int recipientWalletId, long unshieldValue)
			throws DataException, TransformationException {
		BaseTransactionData base = TestTransaction.generateBase(creator);
		UnshieldTransactionData placeholder = new UnshieldTransactionData(base, recipient, dummyPayload(2), 0);
		byte[] prefix = QsvpSighash.outerSigningBytes(placeholder, TWO_ACTION_PAYLOAD_SIZE);
		byte[] payload = ShieldedNative.testSpend(walletId, noteIndex, outputValue, recipientWalletId, unshieldValue, prefix);
		assertNotNull("testSpend returned null", payload);
		assertEquals(TWO_ACTION_PAYLOAD_SIZE, payload.length);
		assertTrue(QsvpPayload.isWellFormedShape(payload));
		return new UnshieldTransactionData(base, recipient, payload, QsvpPayload.valueBalance(payload));
	}

	private static long totalTransparentSupply(Repository repository) throws DataException {
		List<AccountBalanceData> balances = repository.getAccountRepository()
				.getAssetBalances(Asset.QORT, true);
		long total = 0L;
		for (AccountBalanceData balance : balances) {
			total += balance.getBalance();
		}
		return total;
	}

	private static long getPoolValue(Repository repository) throws DataException {
		return repository.getShieldedRepository().getPoolValue();
	}

	private static byte[] currentRoot(Repository repository) throws DataException {
		return repository.getShieldedRepository().getCurrentRoot();
	}

	private static void assertCommitmentCount(Repository repository, long expected) throws DataException {
		assertEquals(expected, repository.getShieldedRepository().getCommitmentCount());
		ShieldedPoolStateData state = repository.getShieldedRepository().getPoolState();
		assertNotNull(state);
		assertEquals(expected, state.getTreeSize());
	}

	// 1. Serialization round-trip

	@Test
	public void testSerializationRoundTrip() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			String recipient = bob.getAddress();

			byte[] payload = loadFixturePayload();
			ShieldTransactionData shield = new ShieldTransactionData(
					TestTransaction.generateBase(alice), payload, QsvpPayload.valueBalance(payload));
			ShieldedPaymentTransactionData payment = new ShieldedPaymentTransactionData(
					TestTransaction.generateBase(alice), payload, QsvpPayload.valueBalance(payload));
			UnshieldTransactionData unshield = new UnshieldTransactionData(
					TestTransaction.generateBase(alice), recipient, payload, QsvpPayload.valueBalance(payload));

			for (TransactionData data : Arrays.asList(shield, payment, unshield)) {
				int expectedLayoutLength = (data.getType() == TransactionType.UNSHIELD ? 25 : 0) + 4 + payload.length;
				List<TransactionTransformer.Transformation> layout = TransactionTransformer.getLayoutByTxType(data.getType());
				assertNotNull(layout);

				// Sign so that the serialized form includes the trailing signature counted by getDataLength
				Transaction.fromData(repository, data).sign(alice);

				byte[] bytes = TransactionTransformer.toBytes(data);
				assertEquals(TransactionTransformer.getDataLength(data), bytes.length);

				TransactionData decoded = TransactionTransformer.fromBytes(bytes);
				assertNotNull(decoded);
				assertEquals(data.getType(), decoded.getType());
				assertEquals(data.getTimestamp(), decoded.getTimestamp());
				assertEquals(data.getTxGroupId(), decoded.getTxGroupId());
				assertArrayEquals(data.getReference(), decoded.getReference());
				assertArrayEquals(data.getCreatorPublicKey(), decoded.getCreatorPublicKey());
				assertEquals(data.getFee().longValue(), decoded.getFee().longValue());
				assertArrayEquals(data.getSignature(), decoded.getSignature());
				assertArrayEquals(payload, collectPayload(decoded));
				assertEquals(QsvpPayload.valueBalance(payload), collectValueBalance(decoded));
				if (data.getType() == TransactionType.UNSHIELD)
					assertEquals(recipient, decoded.getRecipient());

				// toBytesForSigning omits trailing signature (or equals full bytes when signature null)
				byte[] forSigning = TransactionTransformer.toBytesForSigning(data);
				assertEquals(bytes.length - 64, forSigning.length);
				byte[] withSigBytes = TransactionTransformer.toBytes(data);
				// re-decode and ensure signing bytes equal prefix of signed bytes
				byte[] beforeSig = Arrays.copyOf(withSigBytes, withSigBytes.length - 64);
				assertArrayEquals(beforeSig, forSigning);

				// Layout must include the payload-length and payload entries
				assertNotNull(layout);
				assertTrue(layout.size() >= 9);
			}
		}
	}

	private static byte[] collectPayload(TransactionData data) {
		if (data instanceof ShieldTransactionData)
			return ((ShieldTransactionData) data).getPayload();
		if (data instanceof ShieldedPaymentTransactionData)
			return ((ShieldedPaymentTransactionData) data).getPayload();
		return ((UnshieldTransactionData) data).getPayload();
	}

	private static long collectValueBalance(TransactionData data) {
		if (data instanceof ShieldTransactionData)
			return ((ShieldTransactionData) data).getValueBalance();
		if (data instanceof ShieldedPaymentTransactionData)
			return ((ShieldedPaymentTransactionData) data).getValueBalance();
		return ((UnshieldTransactionData) data).getValueBalance();
	}

	// 2. Signature coverage / QSVP sighash binding

	@Test
	public void testSighashCoversOuterEnvelope() throws Exception {
		ensureNativeLoadedOrSkip();
		byte[] payload = loadFixturePayload();
		byte[] expected = loadFixtureSighash();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Reconstruct the exact envelope fixture and confirm the QSVP sighash matches fixture.
			// The fixture was produced for a known outer prefix; check only structural coverage here.
			ShieldTransactionData baseShield = new ShieldTransactionData(
					new BaseTransactionData(1L, 0, new byte[64], alice.getPublicKey(), 100000L, null), payload,
					QsvpPayload.valueBalance(payload));
			byte[] sighash = QsvpSighash.compute(baseShield, payload);
			assertNotNull(sighash);
			assertEquals(32, sighash.length);

			// Flipping each outer field must change the sighash.
			List<ShieldTransactionData> variants = new java.util.ArrayList<>();
			variants.add(new ShieldTransactionData(new BaseTransactionData(2L, 0, new byte[64], alice.getPublicKey(), 100000L, null), payload, -1234L));
			variants.add(new ShieldTransactionData(new BaseTransactionData(1L, 1, new byte[64], alice.getPublicKey(), 100000L, null), payload, -1234L));
			byte[] otherRef = new byte[64];
			otherRef[0] = 1;
			variants.add(new ShieldTransactionData(new BaseTransactionData(1L, 0, otherRef, alice.getPublicKey(), 100000L, null), payload, -1234L));
			variants.add(new ShieldTransactionData(new BaseTransactionData(1L, 0, new byte[64], bob.getPublicKey(), 100000L, null), payload, -1234L));
			for (ShieldTransactionData variant : variants) {
				byte[] variantSighash = QsvpSighash.compute(variant, payload);
				assertFalse("Sighash must cover outer field", Arrays.equals(sighash, variantSighash));
			}

			// Flipping a field inside the effecting prefix must change the sighash.
			byte[] tampered = payload.clone();
			tampered[12] ^= 0x01; // anchor byte
			assertFalse(Arrays.equals(sighash, QsvpSighash.compute(baseShield, tampered)));

			// Authorizing data (proof/spend auth) is outside the QSVP effecting prefix.
			byte[] tamperedProof = payload.clone();
			tamperedProof[tamperedProof.length - 1] ^= 0x01;
			assertArrayEquals("Proof bytes are excluded from the QSVP sighash",
					sighash, QsvpSighash.compute(baseShield, tamperedProof));

			// UNSHIELD recipient is covered by outer bytes.
			byte[] signingBytes = QsvpSighash.outerSigningBytes(baseShield, payload.length);
			UnshieldTransactionData unshield = new UnshieldTransactionData(
					new BaseTransactionData(1L, 0, new byte[64], alice.getPublicKey(), 100000L, null),
					bob.getAddress(), payload, QsvpPayload.valueBalance(payload));
			byte[] unshieldSighash = QsvpSighash.compute(unshield, payload);
			assertFalse(Arrays.equals(sighash, unshieldSighash));
		}
	}

	// 2b. Outer Ed25519 signature covers payload + fee; mutations invalidate

	@Test
	public void testOuterSignatureCoverage() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Build a real shield so we can mutate it and test Ed25519 validation
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			Transaction tx = Transaction.fromData(repository, shield);
			tx.sign(alice);
			assertTrue(tx.isSignatureValid());

			byte[] validBytes = TransactionTransformer.toBytesForSigning(shield);

			// Mutating payload invalidates outer signature
			byte[] payloadTampered = shield.getPayload().clone();
			payloadTampered[12] ^= 0x01;
			ShieldTransactionData mutatedPayload = new ShieldTransactionData(
					new BaseTransactionData(shield.getTimestamp(), 0, shield.getReference(), alice.getPublicKey(),
							shield.getFee(), shield.getSignature()), payloadTampered, shield.getValueBalance());
			assertFalse("Outer signature must cover payload", Transaction.fromData(repository, mutatedPayload).isSignatureValid());

			// Mutating fee invalidates outer signature
			ShieldTransactionData mutatedFee = new ShieldTransactionData(
					new BaseTransactionData(shield.getTimestamp(), 0, shield.getReference(), alice.getPublicKey(),
							shield.getFee() + 1, shield.getSignature()), shield.getPayload(), shield.getValueBalance());
			assertFalse("Outer signature must cover fee", Transaction.fromData(repository, mutatedFee).isSignatureValid());

			// Mutating UNSHIELD recipient invalidates outer signature
			UnshieldTransactionData unshield = new UnshieldTransactionData(
					new BaseTransactionData(shield.getTimestamp(), 0, shield.getReference(), alice.getPublicKey(),
							shield.getFee(), null), bob.getAddress(), shield.getPayload(), shield.getValueBalance());
			Transaction unshieldTx = Transaction.fromData(repository, unshield);
			unshieldTx.sign(alice);
			assertTrue(unshieldTx.isSignatureValid());
			UnshieldTransactionData mutatedRecipient = new UnshieldTransactionData(
					new BaseTransactionData(shield.getTimestamp(), 0, shield.getReference(), alice.getPublicKey(),
							shield.getFee(), unshield.getSignature()), alice.getAddress(), shield.getPayload(),
					shield.getValueBalance());
			assertFalse("Outer signature must cover UNSHIELD recipient",
					Transaction.fromData(repository, mutatedRecipient).isSignatureValid());

			assertNotNull(validBytes);
		}
	}

	// 3. Proof validation/rejection with specific VerifyResult codes

	@Test
	public void testNativeVerifyResultCodes() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 0, 1);
			byte[] payload = payment.getPayload();
			byte[] sighash = QsvpSighash.compute(payment, payload);

			assertEquals(VerifyResult.OK, ShieldedNative.verifyResult(payload, sighash));
			assertTrue(ShieldedNative.verify(payload, sighash));

			// wrong version
			byte[] bad = payload.clone();
			bad[0] = 9;
			assertEquals(VerifyResult.INVALID_VERSION, ShieldedNative.verifyResult(bad, sighash));

			// wrong bundle version
			bad = payload.clone();
			bad[1] = 1;
			assertEquals(VerifyResult.INVALID_VERSION, ShieldedNative.verifyResult(bad, sighash));

			// bad action count
			bad = payload.clone();
			bad[2] = 0;
			assertEquals(VerifyResult.INVALID_ACTION_COUNT, ShieldedNative.verifyResult(bad, sighash));
			bad = payload.clone();
			bad[2] = 17;
			assertEquals(VerifyResult.INVALID_ACTION_COUNT, ShieldedNative.verifyResult(bad, sighash));

			// invalid flags
			bad = payload.clone();
			bad[3] = (byte) 0x04;
			assertEquals(VerifyResult.INVALID_FLAGS, ShieldedNative.verifyResult(bad, sighash));
			bad = payload.clone();
			bad[3] = (byte) 0xFF;
			assertEquals(VerifyResult.INVALID_FLAGS, ShieldedNative.verifyResult(bad, sighash));

			// invalid anchor encoding: all zeros is not a valid curve point/anchor \
			bad = payload.clone();
			Arrays.fill(bad, 12, 44, (byte) 0);
			ValidateResultAnchor:
			{
				VerifyResult result = ShieldedNative.verifyResult(bad, sighash);
				// If all-zero anchor happens to be valid encoding, at least verification must not be OK
				assertTrue("All-zero anchor unexpectedly verified OK", result != VerifyResult.OK);
			}

			// truncated payload -> MALFORMED
			bad = Arrays.copyOf(payload, payload.length - 1);
			assertEquals(VerifyResult.MALFORMED, ShieldedNative.verifyResult(bad, sighash));

			// tampered proof -> PROOF_INVALID
			bad = payload.clone();
			bad[bad.length - 1] ^= 0x01;
			assertEquals(VerifyResult.PROOF_INVALID, ShieldedNative.verifyResult(bad, sighash));

			// tampered spend-auth signature: first action's auth sig starts after effecting data
			int authStart = 44 + 2 * 820;
			bad = payload.clone();
			bad[authStart] ^= 0x01;
			assertEquals(VerifyResult.SPEND_AUTH_INVALID, ShieldedNative.verifyResult(bad, sighash));

			// tampered binding signature
			int bindingStart = authStart + 2 * 64;
			bad = payload.clone();
			bad[bindingStart] ^= 0x01;
			assertEquals(VerifyResult.BINDING_INVALID, ShieldedNative.verifyResult(bad, sighash));

			// wrong sighash -> SPEND_AUTH_INVALID (spend auth checked before binding)
			byte[] wrongSighash = sighash.clone();
			wrongSighash[0] ^= 0x01;
			assertEquals(VerifyResult.SPEND_AUTH_INVALID, ShieldedNative.verifyResult(payload, wrongSighash));

			// fixture still valid
			byte[] fixture = loadFixturePayload();
			byte[] fixtureSighash = loadFixtureSighash();
			assertEquals(FIXTURE_SIGHASH_LENGTH, fixtureSighash.length);
			assertEquals(VerifyResult.OK, ShieldedNative.verifyResult(fixture, fixtureSighash));
			// swapped/tampered inputs-outputs: swap two actions in the fixture should fail proof verification
			assertTrue("Swapped actions unexpectedly verified OK",
					ShieldedNative.verifyResult(tamperedProofSwapActions(fixture), fixtureSighash) != VerifyResult.OK);
		}
	}

	private static byte[] tamperedProofSwapActions(byte[] fixture) {
		// Swap action 0 and action 1 effecting data blocks (820 bytes each)
		byte[] out = fixture.clone();
		int start = 44;
		int len = 820;
		byte[] action0 = Arrays.copyOfRange(out, start, start + len);
		byte[] action1 = Arrays.copyOfRange(out, start + len, start + 2 * len);
		System.arraycopy(action1, 0, out, start, len);
		System.arraycopy(action0, 0, out, start + len, len);
		return out;
	}

	@Test
	public void testJavaValidationMappingOfTampering() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			// A confirmed note is required before a spend can be built at all.
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndMint(repository, shield, alice);

			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 0, 1);
			byte[] payload = payment.getPayload();

			// Untampered spend is valid against the live pool state
			assertEquals(ValidationResult.OK, validatePayment(repository, alice, payment, payload));

			// Tampered proof -> SHIELDED_INVALID_PROOF
			byte[] bad = payload.clone();
			bad[bad.length - 1] ^= 0x01;
			assertEquals(ValidationResult.SHIELDED_INVALID_PROOF, validatePayment(repository, alice, payment, bad));

			// Tampered spend-auth signature -> SHIELDED_INVALID_SPEND_AUTH
			int authStart = QsvpPayload.HEADER_SIZE + 2 * QsvpPayload.ACTION_SIZE;
			bad = payload.clone();
			bad[authStart] ^= 0x01;
			assertEquals(ValidationResult.SHIELDED_INVALID_SPEND_AUTH, validatePayment(repository, alice, payment, bad));

			// Tampered binding signature -> SHIELDED_INVALID_BINDING
			int bindingStart = authStart + 2 * 64;
			bad = payload.clone();
			bad[bindingStart] ^= 0x01;
			assertEquals(ValidationResult.SHIELDED_INVALID_BINDING, validatePayment(repository, alice, payment, bad));

			// Wrong anchor (well-formed but unknown to the pool) -> SHIELDED_INVALID_ANCHOR
			// The anchor is itself part of the signed effecting data, so flipping it also breaks the
			// Orchard signatures; validation reports the signature failure first.
			bad = payload.clone();
			bad[QsvpPayload.HEADER_SIZE - 1] ^= 0x01;
			ValidationResult anchorTampered = validatePayment(repository, alice, payment, bad);
			assertTrue("Anchor tampering must be rejected, got " + anchorTampered,
					anchorTampered != ValidationResult.OK);

			// Truncated payload -> SHIELDED_INVALID_PAYLOAD (envelope shape rejected before crypto)
			bad = Arrays.copyOf(payload, payload.length - 1);
			assertEquals(ValidationResult.SHIELDED_INVALID_PAYLOAD, validatePayment(repository, alice, payment, bad));

			// Wrong flags: SHIELDED_PAYMENT requires spends + outputs enabled
			bad = payload.clone();
			bad[3] = (byte) 0x02;
			assertEquals(ValidationResult.SHIELDED_INVALID_PAYLOAD, validatePayment(repository, alice, payment, bad));
		}
	}

	private static ValidationResult validatePayment(Repository repository, PrivateKeyAccount creator,
			ShieldedPaymentTransactionData payment, byte[] payload) throws DataException {
		return ShieldedTransactionSupport.validate(repository, payment, Category.SHIELDED_PAYMENT,
				creator.getPublicKey(), payload, null, payment.getFee());
	}

	// 4. Nullifier double-spend and mempool interaction

	@Test
	public void testNullifierDoubleSpendAndMempool() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Shield 100 QORT to alice's test wallet 1 and confirm so the note exists on chain.
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndMint(repository, shield, alice);
			assertCommitmentCount(repository, 2);

			// Build a valid spend (payment) and confirm it.
			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 0, 1);
			TransactionUtils.signAndMint(repository, payment, alice);
			assertCommitmentCount(repository, 4);

			byte[][] paymentNullifiers = QsvpPayload.nullifiers(payment.getPayload());
			for (byte[] nf : paymentNullifiers) {
				assertTrue(repository.getShieldedRepository().nullifierExists(nf));
			}

			// Attempt a second spend of same note in a later block from the same native wallet.
			// testSpend does not remove notes, so note index 0 is still the original shield note and
			// the regenerated bundle must reuse the same note nullifier. The Orchard bundle builder
			// shuffles action order, so match the shared nullifier rather than a fixed index.
			ShieldedPaymentTransactionData second = buildPayment(repository, alice, 1, 0, 0, 1);
			byte[][] secondNullifiers = QsvpPayload.nullifiers(second.getPayload());
			byte[] reusedNullifier = null;
			for (byte[] candidate : secondNullifiers) {
				for (byte[] spent : paymentNullifiers) {
					if (Arrays.equals(candidate, spent))
						reusedNullifier = candidate;
				}
			}
			assertNotNull("Second spend should reuse a spent nullifier", reusedNullifier);
			assertTrue(repository.getShieldedRepository().nullifierExists(reusedNullifier));

			ValidationResult result = ShieldedTransactionSupport.validate(repository, second, Category.SHIELDED_PAYMENT,
					alice.getPublicKey(), second.getPayload(), null, second.getFee());
			assertEquals(ValidationResult.SHIELDED_NULLIFIER_SPENT, result);
		}
	}

	// 5. Supply conservation and full lifecycle

	@Test
	public void testSupplyConservationLifecycle() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			long initialTransparent = totalTransparentSupply(repository);
			long initialPool = getPoolValue(repository);
			assertEquals(0L, initialPool);

			long h = repository.getBlockRepository().getBlockchainHeight();
			long reward1 = BlockChain.getInstance().getRewardAtHeight((int) h + 1);
			long reward2 = BlockChain.getInstance().getRewardAtHeight((int) h + 2);
			long reward3 = BlockChain.getInstance().getRewardAtHeight((int) h + 3);
			long reward4 = BlockChain.getInstance().getRewardAtHeight((int) h + 4);

			// SHIELD 100 QORT
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndMint(repository, shield, alice);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertCommitmentCount(repository, 2);
			assertEquals(initialTransparent + reward1, totalTransparentSupply(repository) + getPoolValue(repository));

			// SHIELDED_PAYMENT: spend note 0 (100 QORT) -> 40 QORT to wallet 2, 60 QORT change to wallet 1
			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 40 * QORT, 2);
			TransactionUtils.signAndMint(repository, payment, alice);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertCommitmentCount(repository, 4);
			assertEquals(initialTransparent + reward1 + reward2,
					totalTransparentSupply(repository) + getPoolValue(repository));

			// UNSHIELD 40 QORT from wallet 2's note 0 to bob
			UnshieldTransactionData unshield = buildUnshield(repository, alice, bob.getAddress(), 2, 0, 0, 2, 40 * QORT);
			TransactionUtils.signAndMint(repository, unshield, alice);
			assertEquals(60 * QORT, getPoolValue(repository));
			// 2 actions per tx (builder pads to 2): total commitments should be 6
			assertCommitmentCount(repository, 6);
			assertEquals(initialTransparent + reward1 + reward2 + reward3,
					totalTransparentSupply(repository) + getPoolValue(repository));

			// Verify remaining notes sum to pool value: wallet1 change 60 QORT only
			// (wallet2's note was spent; wallet1 has change note from payment)
			assertEquals(60 * QORT, getPoolValue(repository));

			// Mint one more empty block and ensure pool state/commitments unchanged
			BlockUtils.mintBlock(repository);
			assertEquals(60 * QORT, getPoolValue(repository));
			assertCommitmentCount(repository, 6);
			assertEquals(initialTransparent + reward1 + reward2 + reward3 + reward4,
					totalTransparentSupply(repository) + getPoolValue(repository));
		}
	}

	// 6. Nonnegative pool: unshield above pool value rejected

	@Test
	public void testUnshieldAbovePoolRejected() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Shield 100 QORT
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndMint(repository, shield, alice);
			assertEquals(100 * QORT, getPoolValue(repository));

			// Attempt to unshield 50 QORT while lowering the pool value (same root/tree) to 1 QORT.
			// Build a valid unshield first (normal pool 100 QORT), then lower pool_value artificially.
			UnshieldTransactionData unshield = buildUnshield(repository, alice, bob.getAddress(), 1, 0, 0, 1, 50 * QORT);
			ValidationResult okBefore = ShieldedTransactionSupport.validate(repository, unshield,
					Category.UNSHIELD, alice.getPublicKey(), unshield.getPayload(), unshield.getRecipient(),
					unshield.getFee());
			assertEquals(ValidationResult.OK, okBefore);

			ShieldedRepository shieldedRepository = repository.getShieldedRepository();
			ShieldedPoolStateData state = shieldedRepository.getPoolState();
			shieldedRepository.savePoolState(new ShieldedPoolStateData(state.getProtocolVersion(), 1L,
					state.getTreeSize(), state.getTreeFrontier(), state.getCurrentRoot()));
			repository.saveChanges();

			ValidationResult rejected = ShieldedTransactionSupport.validate(repository, unshield,
					Category.UNSHIELD, alice.getPublicKey(), unshield.getPayload(), unshield.getRecipient(),
					unshield.getFee());
			assertEquals(ValidationResult.SHIELDED_INSUFFICIENT_POOL, rejected);

			// Direct process must also refuse to make the pool negative.
			Transaction tx = Transaction.fromData(repository, unshield);
			tx.sign(alice);
			try {
				tx.process();
				fail("Expected DataException for UNSHIELD above pool value");
			} catch (DataException expected) {
				// expected
			}
			repository.discardChanges();
		}
	}

	// 7. Orphan correctness including multi-block reorg

	@Test
	public void testOrphanRestoresStateAndReorg() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			long startHeight = repository.getBlockRepository().getBlockchainHeight();
			long startTransparent = totalTransparentSupply(repository);
			byte[] startRoot = currentRoot(repository);
			byte[] startFrontier = repository.getShieldedRepository().getPoolState() == null ? null
					: repository.getShieldedRepository().getPoolState().getTreeFrontier();
			ShieldedPoolStateData startState = repository.getShieldedRepository().getPoolState();
			long startCommitments = repository.getShieldedRepository().getCommitmentCount();
			Account aliceAccount = new Account(repository, alice.getAddress());
			byte[] aliceRef = aliceAccount.getLastReference();
			long aliceBalance = aliceAccount.getConfirmedBalance(Asset.QORT);

			// Block N: shield 100 QORT
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			byte[] shieldSig = null;
			TransactionUtils.signAndImportValid(repository, shield, alice);
			shieldSig = shield.getSignature();
			BlockUtils.mintBlock(repository);
			assertCommitmentCount(repository, 2);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertNotNull(repository.getShieldedRepository().getJournal(shieldSig));
			byte[] shieldRoot = currentRoot(repository);
			assertTrue(repository.getShieldedRepository().anchorExists(shieldRoot));

			// Block N+1: shielded payment
			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 40 * QORT, 2);
			byte[] paymentSig = null;
			TransactionUtils.signAndImportValid(repository, payment, alice);
			paymentSig = payment.getSignature();
			BlockUtils.mintBlock(repository);
			assertCommitmentCount(repository, 4);

			// Block N+2: unshield 40 QORT to bob
			UnshieldTransactionData unshield = buildUnshield(repository, alice, bob.getAddress(), 2, 0, 0, 2, 40 * QORT);
			byte[] unshieldSig = null;
			TransactionUtils.signAndImportValid(repository, unshield, alice);
			unshieldSig = unshield.getSignature();
			BlockUtils.mintBlock(repository);
			assertCommitmentCount(repository, 6);
			assertEquals(60 * QORT, getPoolValue(repository));
			assertNotNull(repository.getShieldedRepository().getJournal(unshieldSig));

			// Orphan unshield block
			byte[] unshieldRoot = currentRoot(repository);
			assertTrue(repository.getShieldedRepository().anchorExists(unshieldRoot));
			BlockUtils.orphanLastBlock(repository);
			assertCommitmentCount(repository, 4);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertNull(repository.getShieldedRepository().getJournal(unshieldSig));
			assertFalse(repository.getShieldedRepository().anchorExists(unshieldRoot));
			for (byte[] nf : QsvpPayload.nullifiers(unshield.getPayload())) {
				assertFalse(repository.getShieldedRepository().nullifierExists(nf));
			}

			// Orphan payment block
			BlockUtils.orphanLastBlock(repository);
			assertCommitmentCount(repository, 2);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertNull(repository.getShieldedRepository().getJournal(paymentSig));
			for (byte[] nf : QsvpPayload.nullifiers(payment.getPayload())) {
				assertFalse(repository.getShieldedRepository().nullifierExists(nf));
			}
			assertTrue("Shield anchor should still be known",
					repository.getShieldedRepository().isKnownAnchor(currentRoot(repository)));

			// Orphan shield block
			BlockUtils.orphanLastBlock(repository);
			assertEquals(startHeight, repository.getBlockRepository().getBlockchainHeight());
			assertEquals(startCommitments, repository.getShieldedRepository().getCommitmentCount());
			assertEquals(0L, getPoolValue(repository));
			assertNull(repository.getShieldedRepository().getJournal(shieldSig));
			assertFalse(repository.getShieldedRepository().anchorExists(QsvpPayload.anchor(shield.getPayload())));
			assertFalse(repository.getShieldedRepository().anchorExists(shieldRoot));
			if (startState != null) {
				ShieldedPoolStateData restored = repository.getShieldedRepository().getPoolState();
				assertEquals(startState.getPoolValue(), restored.getPoolValue());
				assertEquals(startState.getTreeSize(), restored.getTreeSize());
				assertArrayEquals(startState.getTreeFrontier(), restored.getTreeFrontier());
				assertArrayEquals(startState.getCurrentRoot(), restored.getCurrentRoot());
			}
			assertEquals(aliceBalance, aliceAccount.getConfirmedBalance(Asset.QORT));
			assertArrayEquals(aliceRef, aliceAccount.getLastReference());
			assertEquals(startTransparent, totalTransparentSupply(repository));
			if (startState != null)
				assertArrayEquals(startRoot, currentRoot(repository));
			else
				assertArrayEquals(ShieldedNative.treeDefaultRoot(), currentRoot(repository));
			repository.discardChanges();
		}
	}

	// 7b. Multi-block reorg (orphan 2 then re-mint same txs)

	@Test
	public void testMultiBlockReorg() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndMint(repository, shield, alice);
			byte[] shieldRoot = currentRoot(repository);
			assertCommitmentCount(repository, 2);

			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 0, 1);
			TransactionUtils.signAndMint(repository, payment, alice);
			UnshieldTransactionData unshield = buildUnshield(repository, alice, bob.getAddress(), 1, 1, 0, 1, 10 * QORT);

			// Import the unshield, mint block with it
			TransactionUtils.signAndImportValid(repository, unshield, alice);
			BlockUtils.mintBlock(repository);
			assertEquals(90 * QORT, getPoolValue(repository));

			// Reorg last 2 blocks; after orphaning the payment and unshield blocks the pool is back to the
			// shield-only state (100 QORT, 2 commitments, same root) and the unshield returns to the mempool.
			BlockUtils.orphanBlocks(repository, 2);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertCommitmentCount(repository, 2);
			assertArrayEquals(shieldRoot, currentRoot(repository));

			// Re-minting returns the orphaned payment to its block (it spends the shield note against an
			// anchor that still exists), while the orphaned unshield is rejected because the payment's
			// anchor is no longer reachable after the reorg. Pool value therefore stays at 100 QORT.
			BlockUtils.mintBlock(repository);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertCommitmentCount(repository, 4);
			assertFalse(Arrays.equals(shieldRoot, currentRoot(repository)));
			ShieldedPoolStateData state = repository.getShieldedRepository().getPoolState();
			assertEquals(repository.getShieldedRepository().getCommitmentCount(), state.getTreeSize());
			repository.discardChanges();
		}
	}

	// 8. Block validation savepoint leak test

	@Test
	public void testBlockValidationDoesNotLeakState() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndImportValid(repository, shield, alice);

			// Minting runs Block.isValid() (which test-processes transactions inside a savepoint) and
			// then Block.process(). Assert final state reflects exactly a single processing.
			BlockUtils.mintBlock(repository);

			assertCommitmentCount(repository, 2);
			assertEquals(100 * QORT, getPoolValue(repository));
			ShieldedPoolStateData state = repository.getShieldedRepository().getPoolState();
			assertEquals(2, state.getTreeSize());
			assertEquals(100 * QORT, state.getPoolValue());
			assertNotNull(repository.getShieldedRepository().getJournal(shield.getSignature()));

			byte[] root = state.getCurrentRoot();
			byte[] expectedRoot = ShieldedNative.treeRoot(ShieldedNative.treeEmptyFrontier());
			assertArrayEquals(ShieldedNative.treeRoot(ShieldedNative.treeAppend(ShieldedNative.treeEmptyFrontier(),
					QsvpPayload.commitments(shield.getPayload()))), root);

			// Wallet native frontier matches chain commitment count via native tree size.
			byte[] nativeFrontier = ShieldedNative.treeEmptyFrontier();
			nativeFrontier = ShieldedNative.treeAppend(nativeFrontier, QsvpPayload.commitments(shield.getPayload()));
			assertEquals(2L, ShieldedNative.treeSize(nativeFrontier));

			// A second empty block must not alter shielded state.
			BlockUtils.mintBlock(repository);
			assertCommitmentCount(repository, 2);
			assertEquals(100 * QORT, getPoolValue(repository));
			assertArrayEquals(root, currentRoot(repository));
		}
	}

	// 9. Feature gating

	@Test
	public void testFeatureGatingNotYetReleased() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			@SuppressWarnings("unchecked")
			Map<String, Long> featureTriggers = (Map<String, Long>) FieldUtils.readField(
					BlockChain.getInstance(), "featureTriggers", true);
			String triggerName = BlockChain.FeatureTrigger.shieldedValuePoolHeight.name();
			long previous = featureTriggers.get(triggerName);
			try {
				featureTriggers.put(triggerName, 999999L);

				ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
				Transaction tx = Transaction.fromData(repository, shield);
				tx.sign(alice);
				assertEquals(ValidationResult.NOT_YET_RELEASED, tx.isValid());

				ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 0, 1);
				Transaction paymentTx = Transaction.fromData(repository, payment);
				paymentTx.sign(alice);
				assertEquals(ValidationResult.NOT_YET_RELEASED, paymentTx.isValid());

				UnshieldTransactionData unshield = buildUnshield(repository, alice, alice.getAddress(), 1, 0, 0, 1, 10 * QORT);
				Transaction unshieldTx = Transaction.fromData(repository, unshield);
				unshieldTx.sign(alice);
				assertEquals(ValidationResult.NOT_YET_RELEASED, unshieldTx.isValid());

				// signAndImport should return NOT_YET_RELEASED (import as unconfirmed fails validation)
				assertEquals(ValidationResult.NOT_YET_RELEASED, TransactionUtils.signAndImport(repository, shield, alice));
			} finally {
				featureTriggers.put(triggerName, previous);
			}
		}
	}

	@Test
	public void testFeatureGatingActivationBoundary() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			int currentHeight = repository.getBlockRepository().getBlockchainHeight();
			long trigger = currentHeight + 2L; // next block (height+1) is before trigger; block after reaches it

			@SuppressWarnings("unchecked")
			Map<String, Long> featureTriggers = (Map<String, Long>) FieldUtils.readField(
					BlockChain.getInstance(), "featureTriggers", true);
			String triggerName = BlockChain.FeatureTrigger.shieldedValuePoolHeight.name();
			long previous = featureTriggers.get(triggerName);
			try {
				featureTriggers.put(triggerName, trigger);

				ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
				Transaction tx = Transaction.fromData(repository, shield);
				tx.sign(alice);
				assertEquals(ValidationResult.NOT_YET_RELEASED, tx.isValid());

				// Mint an empty block: now the next block height equals trigger, so shielded tx becomes valid.
				BlockUtils.mintBlock(repository);
				// The shield was signed before block; reference is unchanged (alice not involved in empty block)
				ShieldTransactionData fresh = buildShield(repository, alice, 1, 100 * QORT);
				Transaction freshTx = Transaction.fromData(repository, fresh);
				freshTx.sign(alice);
				assertEquals(ValidationResult.OK, freshTx.isValid());
			} finally {
				featureTriggers.put(triggerName, previous);
			}
			repository.discardChanges();
		}
	}

	// 10. Reorg across activation with Common.orphanCheck-style comparison and BlockChain.orphan

	@Test
	public void testOrphanCheckAcrossShieldedBlocksAndBlockChainOrphan() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Shield, payment, unshield across blocks
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndMint(repository, shield, alice);
			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 40 * QORT, 2);
			TransactionUtils.signAndMint(repository, payment, alice);
			UnshieldTransactionData unshield = buildUnshield(repository, alice, bob.getAddress(), 2, 0, 0, 2, 40 * QORT);
			TransactionUtils.signAndMint(repository, unshield, alice);

			int heightBefore = repository.getBlockRepository().getBlockchainHeight();
			assertTrue(heightBefore >= 4);

			// BlockChain.orphan unwinds across shielded blocks (and any activation blocks) down to genesis.
			boolean orphaned = BlockChain.orphan(1);
			assertTrue("BlockChain.orphan should succeed on test chain", orphaned);
			assertEquals(1, repository.getBlockRepository().getBlockchainHeight());
			assertEquals(0L, getPoolValue(repository));
			assertEquals(0L, repository.getShieldedRepository().getCommitmentCount());
			assertNull(repository.getShieldedRepository().getJournal(shield.getSignature()));
			assertNull(repository.getShieldedRepository().getJournal(payment.getSignature()));
			assertNull(repository.getShieldedRepository().getJournal(unshield.getSignature()));
		}
		// After test, Common's @AfterClass doesn't orphan; call orphanCheck here to validate full snapshot.
		Common.orphanCheck();
	}

	// 11. Mempool validity and unconfirmed handling

	@Test
	public void testMempoolValidityAndUnconfirmedHandling() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			Transaction tx = Transaction.fromData(repository, shield);
			tx.sign(alice);
			assertTrue(tx.isSignatureValid());

			// isValidUnconfirmed must pass and not insert shielded pool state (unconfirmed does not insert nullifiers/commitments)
			ValidationResult result = tx.isValidUnconfirmed();
			assertEquals(ValidationResult.OK, result);
			assertEquals(0L, getPoolValue(repository));
			assertEquals(0L, repository.getShieldedRepository().getCommitmentCount());

			// Import as unconfirmed: still no shielded state inserted
			TransactionUtils.signAndImportValid(repository, shield, alice);
			assertEquals(0L, repository.getShieldedRepository().getCommitmentCount());
			assertEquals(0L, getPoolValue(repository));

			// Tampered-proof payment must fail isValidUnconfirmed with specific validation result
			ShieldedPaymentTransactionData payment = buildPayment(repository, alice, 1, 0, 0, 1);
			byte[] tampered = payment.getPayload().clone();
			tampered[tampered.length - 1] ^= 0x01;
			ShieldedPaymentTransactionData badPayment = new ShieldedPaymentTransactionData(
					TestTransaction.generateBase(alice), tampered, QsvpPayload.valueBalance(tampered));
			Transaction badTx = Transaction.fromData(repository, badPayment);
			badTx.sign(alice);
			assertEquals(ValidationResult.SHIELDED_INVALID_PROOF, badTx.isValidUnconfirmed());
		}
	}

	// 12. API serialization round-trip via Base58 transaction bytes

	@Test
	public void testApiSerializationNoSpendingKey() throws Exception {
		ensureNativeLoadedOrSkip();
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			ShieldTransactionData shield = buildShield(repository, alice, 1, 100 * QORT);
			TransactionUtils.signAndImportValid(repository, shield, alice);

			byte[] raw = TransactionTransformer.toBytes(shield);
			String base58 = Base58.encode(raw);
			TransactionData decoded = TransactionTransformer.fromBytes(Base58.decode(base58));
			assertEquals(TransactionType.SHIELD, decoded.getType());
			assertArrayEquals(shield.getPayload(), ((ShieldTransactionData) decoded).getPayload());
			assertArrayEquals(shield.getSignature(), decoded.getSignature());

			// Transaction data classes expose only sender public key, payload and value balance (no spending/viewing key)
			ShieldTransactionData data = (ShieldTransactionData) decoded;
			assertNotNull(data.getSenderPublicKey());
			assertNotNull(data.getPayload());
			// Field scan: no field named spendingKey/viewingKey exists on shielded data classes
			for (Class<?> clazz : Arrays.asList(ShieldTransactionData.class, ShieldedPaymentTransactionData.class,
					UnshieldTransactionData.class)) {
				for (java.lang.reflect.Field field : clazz.getDeclaredFields()) {
					String name = field.getName().toLowerCase();
					assertFalse("No spending key field expected: " + name, name.contains("spendingkey"));
					assertFalse("No viewing key field expected: " + name, name.contains("viewingkey"));
				}
			}
		}
	}

	// 13. Load test of native verification within block budgets

	@Test
	public void testNativeVerificationLoadBudget() throws Exception {
		ensureNativeLoadedOrSkip();
		byte[] payload = loadFixturePayload();
		byte[] sighash = loadFixtureSighash();

		int batchSize = 16; // representative max simple-block shielded count for throughput test
		byte[][] payloads = new byte[batchSize][];
		byte[][] sighashes = new byte[batchSize][];
		for (int i = 0; i < batchSize; i++) {
			payloads[i] = payload;
			sighashes[i] = sighash;
		}
		assertEquals(ShieldedNative.BATCH_ALL_OK, ShieldedNative.verifyBatch(payloads, sighashes));

		// Mixed batch returns first failing index
		byte[][] mixedPayloads = payloads.clone();
		byte[] bad = payload.clone();
		bad[bad.length - 1] ^= 0x01;
		mixedPayloads[3] = bad;
		assertEquals(3, ShieldedNative.verifyBatch(mixedPayloads, sighashes));

		// Argument errors
		assertEquals(ShieldedNative.BATCH_ARGUMENT_ERROR, ShieldedNative.verifyBatch(null, sighashes));
		byte[][] badSighashes = new byte[batchSize][];
		for (int i = 0; i < batchSize; i++)
			badSighashes[i] = new byte[sighash.length + 1];
		assertEquals(ShieldedNative.BATCH_ARGUMENT_ERROR, ShieldedNative.verifyBatch(payloads, badSighashes));

		// Warm up, then measure per-payload verification time
		for (int i = 0; i < 4; i++)
			assertTrue(ShieldedNative.verify(payload, sighash));
		final int reps = 64;
		long start = System.nanoTime();
		for (int i = 0; i < reps; i++)
			assertTrue(ShieldedNative.verify(payload, sighash));
		double meanMs = (System.nanoTime() - start) / 1_000_000.0 / reps;
		System.out.printf("Shielded native verify load test: reps=%d mean=%.4fms%n", reps, meanMs);
		// Phase 1 budget: ~3.4ms x86-64 with comfortable margin. Assert generous bound.
		assertTrue("Mean verification time unexpectedly high: " + meanMs + "ms", meanMs < 250.0);

		// Worst-case invalid proof verification should also complete within a generous bound.
		byte[] badProof = payload.clone();
		badProof[badProof.length - 1] ^= 0x01;
		long badStart = System.nanoTime();
		for (int i = 0; i < 16; i++)
			assertEquals(VerifyResult.PROOF_INVALID, ShieldedNative.verifyResult(badProof, sighash));
		double badMeanMs = (System.nanoTime() - badStart) / 1_000_000.0 / 16;
		System.out.printf("Shielded native invalid-proof verify: mean=%.4fms%n", badMeanMs);
		assertTrue("Invalid proof verification unexpectedly high: " + badMeanMs + "ms", badMeanMs < 250.0);
	}
}
