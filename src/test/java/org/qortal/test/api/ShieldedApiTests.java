package org.qortal.test.api;

import com.google.common.primitives.Bytes;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.api.ApiError;
import org.qortal.api.ApiException;
import org.qortal.api.ApiRequest;
import org.qortal.api.model.ShieldedCommitmentInfo;
import org.qortal.api.model.ShieldedPoolInfo;
import org.qortal.api.resource.PaymentsResource;
import org.qortal.api.resource.ShieldedResource;
import org.qortal.api.resource.TransactionsResource;
import org.qortal.block.BlockChain;
import org.qortal.controller.BlockMinter;
import org.qortal.controller.Controller;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.ShieldedPaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UnshieldTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.shielded.QsvpPayload;
import org.qortal.shielded.QsvpSighash;
import org.qortal.shielded.ShieldedNative;
import org.qortal.test.common.ApiCommon;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transform.Transformer;
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.Amounts;
import org.qortal.utils.Base58;

import javax.ws.rs.Path;
import java.io.IOException;
import java.io.StringWriter;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import static org.junit.Assert.*;

/**
 * API tests for the Qortal Shielded Value Pool (QSVP) resource.
 *
 * <p>Covers plan §6 item 12 / design §10:
 * <ul>
 *   <li>build → convert/sign → process round trip through {@link ShieldedResource} and
 *       {@link TransactionsResource};</li>
 *   <li>public pool/commitment read endpoints and their JSON marshalling;</li>
 *   <li>no spending-key / viewing-key path anywhere in the shielded API or data classes;</li>
 *   <li>build endpoints inaccessible when the API is restricted, matching
 *       {@link PaymentsResource#makePayment(PaymentTransactionData)}.</li>
 * </ul>
 *
 * <p>Build endpoints require the native shielded library; tests skip cleanly when it has not been
 * built. The native test wallet is reset before each test.
 */
public class ShieldedApiTests extends ApiCommon {

	private static final long QORT = Amounts.MULTIPLIER;
	private static final int TWO_ACTION_PAYLOAD_SIZE = QsvpPayload.expectedPayloadSize(2);

	private static class SilentRequest extends ApiCommon.FakeRequest {
		@Override
		public String getHeader(String name) {
			return null;
		}

		@Override
		public String getParameter(String name) {
			return null;
		}

		@Override
		public Locale getLocale() {
			return Locale.ENGLISH;
		}
	}

	private static final SilentRequest SILENT_REQUEST = new SilentRequest();

	private ShieldedResource shieldedResource;
	private TransactionsResource transactionsResource;
	private PaymentsResource paymentsResource;

	private static <T> T buildResourceWithSilentRequest(Class<T> resourceClass) {
		T resource = resourceClass.cast(ApiCommon.buildResource(resourceClass));
		try {
			Field requestField = resourceClass.getDeclaredField("request");
			requestField.setAccessible(true);
			requestField.set(resource, SILENT_REQUEST);
		} catch (Exception e) {
			throw new RuntimeException("Failed to install silent request on " + resourceClass.getName(), e);
		}
		return resource;
	}

	private static java.nio.file.Path findNativeLibrary() {
		String libraryName = System.mapLibraryName("qortal_shielded_jni");
		java.nio.file.Path[] candidates = new java.nio.file.Path[] {
				Paths.get("tools", "shielded-bench", "orchard-jni", "target", "release", libraryName),
				Paths.get("tools", "shielded-bench", "orchard-jni", "target", "release", "libqortal_shielded_jni.so")
		};
		for (java.nio.file.Path candidate : candidates) {
			if (Files.isRegularFile(candidate)) {
				return candidate;
			}
		}
		return null;
	}

	private static void ensureNativeLoadedOrSkip() {
		java.nio.file.Path lib = findNativeLibrary();
		Assume.assumeNotNull("Shielded native library not built", lib);
		boolean loaded = ShieldedNative.loadLibraryFrom(lib);
		if (!loaded) {
			System.err.println("Shielded native library failed to load: " + ShieldedNative.getFailureReason());
		}
		Assume.assumeTrue(loaded);
	}

	@Before
	public void before() throws DataException {
		ensureNativeLoadedOrSkip();
		ShieldedNative.testReset();
		Controller.getInstance().refillLatestBlocksCache();

		this.shieldedResource = buildResourceWithSilentRequest(ShieldedResource.class);
		this.transactionsResource = buildResourceWithSilentRequest(TransactionsResource.class);
		this.paymentsResource = buildResourceWithSilentRequest(PaymentsResource.class);
	}

	// Helpers

	private static void assertStrictApiError(ApiError expected, Runnable call) {
		try {
			call.run();
		} catch (ApiException e) {
			assertEquals("Unexpected API error code", expected, ApiError.fromCode(e.error));
			return;
		}
		fail("Expected ApiException " + expected + " but none was thrown");
	}

	private static byte[] dummyPayload(int actionCount) {
		return new byte[QsvpPayload.expectedPayloadSize(actionCount)];
	}

	private static BaseTransactionData currentBase(PrivateKeyAccount account) throws DataException {
		return TestTransaction.generateBase(account);
	}

	private static ShieldTransactionData shieldData(Repository repository, PrivateKeyAccount creator, int walletId, long value)
			throws DataException, Exception {
		BaseTransactionData base = currentBase(creator);
		ShieldTransactionData placeholder = new ShieldTransactionData(base, dummyPayload(2), 0);
		byte[] prefix = QsvpSighash.outerSigningBytes(placeholder, TWO_ACTION_PAYLOAD_SIZE);
		byte[] payload = ShieldedNative.testShield(walletId, value, prefix);
		assertNotNull("testShield returned null", payload);
		assertEquals(TWO_ACTION_PAYLOAD_SIZE, payload.length);
		assertTrue(QsvpPayload.isWellFormedShape(payload));
		return new ShieldTransactionData(base, payload, QsvpPayload.valueBalance(payload));
	}

	private static ShieldedPaymentTransactionData paymentData(Repository repository, PrivateKeyAccount creator,
			int walletId, int noteIndex, long outputValue, int recipientWalletId) throws DataException, Exception {
		BaseTransactionData base = currentBase(creator);
		ShieldedPaymentTransactionData placeholder = new ShieldedPaymentTransactionData(base, dummyPayload(2), 0);
		byte[] prefix = QsvpSighash.outerSigningBytes(placeholder, TWO_ACTION_PAYLOAD_SIZE);
		byte[] payload = ShieldedNative.testSpend(walletId, noteIndex, outputValue, recipientWalletId, 0L, prefix);
		assertNotNull("testSpend returned null", payload);
		assertEquals(TWO_ACTION_PAYLOAD_SIZE, payload.length);
		assertTrue(QsvpPayload.isWellFormedShape(payload));
		return new ShieldedPaymentTransactionData(base, payload, QsvpPayload.valueBalance(payload));
	}

	private static UnshieldTransactionData unshieldData(Repository repository, PrivateKeyAccount creator, String recipient,
			int walletId, int noteIndex, long outputValue, int recipientWalletId, long unshieldValue)
			throws DataException, Exception {
		BaseTransactionData base = currentBase(creator);
		UnshieldTransactionData placeholder = new UnshieldTransactionData(base, recipient, dummyPayload(2), 0);
		byte[] prefix = QsvpSighash.outerSigningBytes(placeholder, TWO_ACTION_PAYLOAD_SIZE);
		byte[] payload = ShieldedNative.testSpend(walletId, noteIndex, outputValue, recipientWalletId, unshieldValue, prefix);
		assertNotNull("testSpend returned null", payload);
		assertEquals(TWO_ACTION_PAYLOAD_SIZE, payload.length);
		assertTrue(QsvpPayload.isWellFormedShape(payload));
		return new UnshieldTransactionData(base, recipient, payload, QsvpPayload.valueBalance(payload));
	}

	/**
	 * Signs and processes an unsigned transaction built by {@link ShieldedResource}, then mints a
	 * block containing it. Returns the outer Ed25519 signature.
	 */
	private byte[] signProcessAndMint(String builtUnsigned58, PrivateKeyAccount signer) throws Exception {
		byte[] unsignedBytes = Base58.decode(builtUnsigned58);

		// The API's convert-for-signing round trip must return the same signing bytes
		String converted58 = this.transactionsResource.convertTransactionForSigning(builtUnsigned58);
		byte[] signingBytes = Base58.decode(converted58);
		assertArrayEquals("convertTransactionForSigning must preserve the unsigned bytes",
				unsignedBytes, signingBytes);

		// Parsing unsigned bytes with an appended zero signature must match getDataLength
		byte[] placeholderBytes = Bytes.concat(signingBytes, new byte[Transformer.SIGNATURE_LENGTH]);
		TransactionData parsed = TransactionTransformer.fromBytes(placeholderBytes);
		assertNotNull("Unsigned bytes should parse after appending a placeholder signature", parsed);
		assertArrayEquals(new byte[Transformer.SIGNATURE_LENGTH], parsed.getSignature());
		assertEquals(placeholderBytes.length, TransactionTransformer.getDataLength(parsed));

		byte[] signature = signer.sign(signingBytes);
		assertEquals(Transformer.SIGNATURE_LENGTH, signature.length);

		String signed58 = Base58.encode(Bytes.concat(signingBytes, signature));

		Settings settings = Settings.getInstance();
		boolean previousSingleNodeTestnet = settings.isSingleNodeTestnet();
		FieldUtils.writeField(settings, "singleNodeTestnet", true, true);
		try {
			Controller.getInstance().refillLatestBlocksCache();
			String result = this.transactionsResource.processTransaction(signed58, null);
			assertEquals("true", result);
		} finally {
			FieldUtils.writeField(settings, "singleNodeTestnet", previousSingleNodeTestnet, true);
		}

		try (Repository repository = RepositoryManager.getRepository()) {
			BlockUtils.mintBlock(repository);
		}

		return signature;
	}

	// 1. Initial public pool state and empty commitments

	@Test
	public void testPoolInfoAndCommitmentsInitial() throws Exception {
		ShieldedPoolInfo info = this.shieldedResource.getPoolInfo();
		assertNotNull(info);
		assertEquals(ShieldedNative.PROTOCOL_VERSION, info.protocolVersion);
		assertEquals(0L, info.poolValue);
		assertEquals(0L, info.treeSize);
		assertEquals(0L, info.commitmentCount);
		assertArrayEquals(ShieldedNative.treeDefaultRoot(), info.currentRoot);
		assertEquals(BlockChain.getInstance().getShieldedValuePoolHeight(), info.activationHeight);
		assertTrue("QSVP should be active on the test chain", info.active);
		try (Repository repository = RepositoryManager.getRepository()) {
			assertEquals(repository.getBlockRepository().getBlockchainHeight(), info.blockchainHeight);
		}

		List<ShieldedCommitmentInfo> commitments = this.shieldedResource.getCommitments(null, null);
		assertNotNull(commitments);
		assertTrue("Expected no commitments before any shielded transaction", commitments.isEmpty());

		// Strict validation of pagination criteria
		assertStrictApiError(ApiError.INVALID_CRITERIA, () -> this.shieldedResource.getCommitments(-1L, 10));
		assertStrictApiError(ApiError.INVALID_CRITERIA, () -> this.shieldedResource.getCommitments(0L, 0));
		assertStrictApiError(ApiError.INVALID_CRITERIA, () -> this.shieldedResource.getCommitments(0L, 1001));

		// JSON marshalling of the public DTOs
		String infoJson = marshal(info);
		assertTrue("protocolVersion missing from JSON: " + infoJson, infoJson.contains("\"protocolVersion\""));
		assertTrue("poolValue missing from JSON: " + infoJson, infoJson.contains("\"poolValue\""));
		assertTrue("currentRoot missing from JSON: " + infoJson, infoJson.contains("\"currentRoot\""));
		assertTrue("active missing from JSON: " + infoJson, infoJson.contains("\"active\""));

		byte[] cmx = new byte[32];
		cmx[0] = 1;
		byte[] sig = new byte[64];
		sig[0] = 2;
		ShieldedCommitmentInfo commitmentInfo = new ShieldedCommitmentInfo(0L, cmx, sig, 2);
		String commitmentJson = marshal(commitmentInfo);
		assertTrue("position missing from JSON: " + commitmentJson, commitmentJson.contains("\"position\""));
		assertTrue("cmx missing from JSON: " + commitmentJson, commitmentJson.contains("\"cmx\""));
		assertTrue("transactionSignature missing from JSON: " + commitmentJson, commitmentJson.contains("\"transactionSignature\""));
		assertTrue("blockHeight missing from JSON: " + commitmentJson, commitmentJson.contains("\"blockHeight\""));
		assertTrue("byte arrays must be Base58 encoded in JSON", commitmentJson.contains(Base58.encode(cmx)));
	}

	private static String marshal(Object object) throws IOException {
		StringWriter writer = new StringWriter();
		ApiRequest.marshall(writer, object);
		return writer.toString();
	}

	// 2. Build → convert/sign → process round trip through the API

	@Test
	public void testBuildSignProcessRoundTrip() throws Exception {
		byte[] shieldSignature;
		byte[] paymentSignature;
		byte[] unshieldSignature;

		// SHIELD 100 QORT into test wallet 1
		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			ShieldTransactionData shield = shieldData(repository, alice, 1, 100 * QORT);
			shield.setSignature(new byte[Transformer.SIGNATURE_LENGTH]);
			String unsigned58 = this.shieldedResource.buildShield(shield);
			assertNotNull(unsigned58);
			assertNull("Build endpoint must strip the signature", shield.getSignature());

			shieldSignature = signProcessAndMint(unsigned58, alice);

			// Commitment leaves must match the payload commitments, signature, and block height
			byte[][] expectedCommitments = QsvpPayload.commitments(shield.getPayload());
			assertNotNull(expectedCommitments);
			List<ShieldedCommitmentInfo> commitments = this.shieldedResource.getCommitments(0L, 10);
			assertEquals(2, commitments.size());
			for (int i = 0; i < 2; i++) {
				ShieldedCommitmentInfo commitment = commitments.get(i);
				assertEquals((long) i, commitment.position);
				assertArrayEquals(expectedCommitments[i], commitment.cmx);
				assertArrayEquals(shieldSignature, commitment.transactionSignature);
				assertNotNull(commitment.blockHeight);
				assertEquals(2, commitment.blockHeight.intValue());
			}
		}

		ShieldedPoolInfo poolAfterShield = this.shieldedResource.getPoolInfo();
		assertEquals(100 * QORT, poolAfterShield.poolValue);
		assertEquals(2L, poolAfterShield.treeSize);
		assertEquals(2L, poolAfterShield.commitmentCount);

		// SHIELDED_PAYMENT: spend wallet 1 note 0 → 40 QORT to wallet 2
		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			ShieldedPaymentTransactionData payment = paymentData(repository, alice, 1, 0, 40 * QORT, 2);
			String unsigned58 = this.shieldedResource.buildShieldedPayment(payment);
			assertNotNull(unsigned58);

			paymentSignature = signProcessAndMint(unsigned58, alice);

			byte[][] expectedCommitments = QsvpPayload.commitments(payment.getPayload());
			List<ShieldedCommitmentInfo> commitments = this.shieldedResource.getCommitments(2L, 10);
			assertEquals(2, commitments.size());
			for (int i = 0; i < 2; i++) {
				ShieldedCommitmentInfo commitment = commitments.get(i);
				assertEquals((long) (2 + i), commitment.position);
				assertArrayEquals(expectedCommitments[i], commitment.cmx);
				assertArrayEquals(paymentSignature, commitment.transactionSignature);
				assertEquals(3, commitment.blockHeight.intValue());
			}
		}

		ShieldedPoolInfo poolAfterPayment = this.shieldedResource.getPoolInfo();
		assertEquals(100 * QORT, poolAfterPayment.poolValue);
		assertEquals(4L, poolAfterPayment.treeSize);

		// UNSHIELD 40 QORT from wallet 2 note 0 to bob
		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			UnshieldTransactionData unshield = unshieldData(repository, alice, bob.getAddress(), 2, 0, 0, 2, 40 * QORT);
			String unsigned58 = this.shieldedResource.buildUnshield(unshield);
			assertNotNull(unsigned58);

			unshieldSignature = signProcessAndMint(unsigned58, alice);

			byte[][] expectedCommitments = QsvpPayload.commitments(unshield.getPayload());
			List<ShieldedCommitmentInfo> commitments = this.shieldedResource.getCommitments(4L, 10);
			assertEquals(2, commitments.size());
			for (int i = 0; i < 2; i++) {
				ShieldedCommitmentInfo commitment = commitments.get(i);
				assertEquals((long) (4 + i), commitment.position);
				assertArrayEquals(expectedCommitments[i], commitment.cmx);
				assertArrayEquals(unshieldSignature, commitment.transactionSignature);
				assertEquals(4, commitment.blockHeight.intValue());
			}
		}

		// Final pool state
		ShieldedPoolInfo finalInfo = this.shieldedResource.getPoolInfo();
		assertEquals(ShieldedNative.PROTOCOL_VERSION, finalInfo.protocolVersion);
		assertEquals(60 * QORT, finalInfo.poolValue);
		assertEquals(6L, finalInfo.treeSize);
		assertEquals(6L, finalInfo.commitmentCount);
		assertEquals(BlockChain.getInstance().getShieldedValuePoolHeight(), finalInfo.activationHeight);
		assertTrue(finalInfo.active);
		try (Repository repository = RepositoryManager.getRepository()) {
			int height = repository.getBlockRepository().getBlockchainHeight();
			assertEquals(height, finalInfo.blockchainHeight);
			assertArrayEquals(repository.getShieldedRepository().getCurrentRoot(), finalInfo.currentRoot);
		}

		// Commitment pagination
		List<ShieldedCommitmentInfo> all = this.shieldedResource.getCommitments(0L, 10);
		assertEquals(6, all.size());
		for (int i = 0; i < all.size(); i++) {
			assertEquals((long) i, all.get(i).position);
			assertNotNull(all.get(i).cmx);
			assertNotNull(all.get(i).transactionSignature);
			assertNotNull(all.get(i).blockHeight);
		}
		assertArrayEquals(shieldSignature, all.get(0).transactionSignature);
		assertArrayEquals(paymentSignature, all.get(2).transactionSignature);
		assertArrayEquals(unshieldSignature, all.get(4).transactionSignature);

		List<ShieldedCommitmentInfo> single = this.shieldedResource.getCommitments(1L, 1);
		assertEquals(1, single.size());
		assertEquals(1L, single.get(0).position);

		List<ShieldedCommitmentInfo> tail = this.shieldedResource.getCommitments(5L, 10);
		assertEquals(1, tail.size());
		assertEquals(5L, tail.get(0).position);

		assertTrue(this.shieldedResource.getCommitments(6L, 10).isEmpty());
		assertEquals(6, this.shieldedResource.getCommitments(null, null).size());

		// Strict criteria validation still applies
		assertStrictApiError(ApiError.INVALID_CRITERIA, () -> this.shieldedResource.getCommitments(-1L, 10));
		assertStrictApiError(ApiError.INVALID_CRITERIA, () -> this.shieldedResource.getCommitments(0L, 0));
		assertStrictApiError(ApiError.INVALID_CRITERIA, () -> this.shieldedResource.getCommitments(0L, 1001));

		// Populated DTO marshalling
		String infoJson = marshal(finalInfo);
		assertTrue("60 QORT pool value should be formatted by AmountTypeAdapter", infoJson.contains("60.00000000"));
		assertTrue(infoJson.contains(Base58.encode(finalInfo.currentRoot)));
	}

	// 3. No spending key / viewing key path in shielded API or data classes

	@Test
	public void testNoSpendingKeyPath() {
		Class<?>[] classes = new Class<?>[] {
				ShieldedResource.class,
				ShieldedPoolInfo.class,
				ShieldedCommitmentInfo.class,
				ShieldTransactionData.class,
				ShieldedPaymentTransactionData.class,
				UnshieldTransactionData.class
		};

		String[] bannedTokens = new String[] {
				"spendingkey", "spendkey", "viewingkey", "viewkey",
				"privatekey", "privkey", "secretkey", "seed"
		};

		for (Class<?> clazz : classes) {
			for (Field field : clazz.getDeclaredFields()) {
				String lowerName = field.getName().toLowerCase(Locale.ROOT);
				for (String banned : bannedTokens) {
					assertFalse(String.format("%s has forbidden field '%s'", clazz.getName(), field.getName()),
							lowerName.contains(banned));
				}
			}

			for (Method method : clazz.getDeclaredMethods()) {
				String lowerName = method.getName().toLowerCase(Locale.ROOT);
				for (String banned : bannedTokens) {
					assertFalse(String.format("%s has forbidden method '%s'", clazz.getName(), method.getName()),
							lowerName.contains(banned));
				}
				for (Class<?> parameterType : method.getParameterTypes()) {
					assertFalse(String.format("%s#%s accepts a PrivateKeyAccount", clazz.getName(), method.getName()),
							PrivateKeyAccount.class.equals(parameterType));
				}
			}
		}

		// The resource exposes exactly the five expected endpoints and none mention notes/keys/nullifiers
		Path classPath = ShieldedResource.class.getAnnotation(Path.class);
		assertNotNull(classPath);
		assertEquals("/shielded", classPath.value());

		Set<String> expectedPaths = new HashSet<>(Arrays.asList(
				"/build/shield", "/build/shielded-payment", "/build/unshield", "/pool", "/commitments"));
		Set<String> actualPaths = new HashSet<>();
		for (Method method : ShieldedResource.class.getDeclaredMethods()) {
			Path path = method.getAnnotation(Path.class);
			if (path != null) {
				actualPaths.add(path.value());
				String lowerPath = path.value().toLowerCase(Locale.ROOT);
				assertFalse("Unexpected sensitive shielded endpoint: " + path.value(),
						lowerPath.contains("nullifier") || lowerPath.contains("note")
								|| lowerPath.contains("key") || lowerPath.contains("view"));
			}
		}
		assertEquals("ShieldedResource must expose only the documented endpoints", expectedPaths, actualPaths);
	}

	// 4. Build endpoints are inaccessible when the API is restricted (parity with PaymentsResource)

	@Test
	public void testBuildEndpointsInaccessibleWhenApiRestricted() throws Exception {
		Settings settings = Settings.getInstance();
		Object previousApiRestricted = FieldUtils.readField(settings, "apiRestricted", true);

		FieldUtils.writeField(settings, "apiRestricted", Boolean.TRUE, true);
		try {
			assertTrue("Settings.isApiRestricted() should honour explicit true", settings.isApiRestricted());

			assertStrictApiError(ApiError.NON_PRODUCTION, () -> this.shieldedResource.buildShield(null));
			assertStrictApiError(ApiError.NON_PRODUCTION, () -> this.shieldedResource.buildShieldedPayment(null));
			assertStrictApiError(ApiError.NON_PRODUCTION, () -> this.shieldedResource.buildUnshield(null));

			// Parity with PaymentsResource
			assertStrictApiError(ApiError.NON_PRODUCTION, () -> this.paymentsResource.makePayment(null));

			// Public read endpoints stay available in restricted mode
			ShieldedPoolInfo info = this.shieldedResource.getPoolInfo();
			assertNotNull(info);
			assertNotNull(this.shieldedResource.getCommitments(null, 10));
		} finally {
			FieldUtils.writeField(settings, "apiRestricted", previousApiRestricted, true);
		}
	}

	// 5. Build endpoint validation errors

	@Test
	public void testBuildEndpointRejectsInvalidInput() throws Exception {
		// Null request bodies
		assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildShield(null));
		assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildShieldedPayment(null));
		assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildUnshield(null));

		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Empty / malformed payload
			ShieldTransactionData emptyPayload = new ShieldTransactionData(
					currentBase(alice), new byte[0], 0);
			assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildShield(emptyPayload));

			ShieldTransactionData nullPayload = new ShieldTransactionData(
					currentBase(alice), null, 0);
			assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildShield(nullPayload));

			// Negative fee
			ShieldTransactionData negativeFee = new ShieldTransactionData(
					currentBase(alice), dummyPayload(2), 0);
			negativeFee.setFee(-1L);
			assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildShield(negativeFee));

			// Missing sender public key
			BaseTransactionData noSender = new BaseTransactionData(
					System.currentTimeMillis(), 0, alice.getLastReference(), null,
					BlockChain.getInstance().getUnitFeeAtTimestamp(System.currentTimeMillis()), null);
			ShieldTransactionData missingSender = new ShieldTransactionData(noSender, dummyPayload(2), 0);
			assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildShield(missingSender));

			// Invalid UNSHIELD recipient (null and malformed)
			UnshieldTransactionData nullRecipient = new UnshieldTransactionData(
					currentBase(alice), null, dummyPayload(2), 0);
			assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildUnshield(nullRecipient));

			UnshieldTransactionData badRecipient = new UnshieldTransactionData(
					currentBase(alice), "not-an-address", dummyPayload(2), 0);
			assertStrictApiError(ApiError.INVALID_DATA, () -> this.shieldedResource.buildUnshield(badRecipient));

			// Well-shaped placeholder payload fails transaction validation, not structural validation
			ShieldTransactionData malformed = new ShieldTransactionData(
					currentBase(alice), dummyPayload(2), 0);
			assertStrictApiError(ApiError.TRANSACTION_INVALID, () -> this.shieldedResource.buildShield(malformed));

			// Sanity: a real payload still builds when unrestricted
			ShieldTransactionData realShield = shieldData(repository, alice, 1, 100 * QORT);
			String unsigned58 = this.shieldedResource.buildShield(realShield);
			assertNotNull(unsigned58);
			assertTrue(unsigned58.length() > 0);
		}
	}

}
