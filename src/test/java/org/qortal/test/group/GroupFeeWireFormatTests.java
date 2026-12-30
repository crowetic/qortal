package org.qortal.test.group;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.data.transaction.CreateGroupTransactionData;
import org.qortal.data.transaction.JoinGroupTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UpdateGroupTransactionData;
import org.qortal.group.Group.ApprovalThreshold;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.transform.TransformationException;
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.Base58;
import org.qortal.utils.NTP;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * Verifies the group join fee wire format around {@code groupFeeTimestamp}.
 *
 * Uses a test chain whose wire-format trigger is in the future (1807833600000, matching
 * mainnet) so historical mainnet transactions remain in their original layout and new
 * transactions at/after the trigger gain the eight-byte join fee field.
 */
public class GroupFeeWireFormatTests extends Common {

	private static final long GROUP_FEE_TIMESTAMP = 1807833600000L;

	// Real signed mainnet transactions captured from the network in the old layout:
	// CREATE_GROUP (228 bytes), UPDATE_GROUP (350 bytes), JOIN_GROUP (188 bytes).
	private static final String MAINNET_CREATE_GROUP =
			"111G7GY2ywsHzhLjbhJzAjAPhYn8cvTfDmyWMGd4q1NCKoYa8ZjHtavpUrou7CBTzWyQEHXQkJrG6itw6QPbN6BykGZriSV67wwBttodmqNotz3twNJm7fjcbcePQzhdc4EjAuEtTYPKoS4MqhRKWRjnd1C612SemgCaNfgJZAopwutKDXMeb91xuUY7xGrvLigU1u46e3nF2b2QpidhkTfbH8f66VsWAh4dn5FvYDQFvVPVMPjVDve3TMSqYHVrYg93XuwuhQNAWRPQPnputC9xHoevQTcJcm8soDD3qwn2spwKcLxhrb";
	private static final String MAINNET_UPDATE_GROUP =
			"1114FFhWDs6TkqTBJxo2P7TjmgjupYhWk1XLAyKG6Vz1nHGWpYDAsEVnpGkTkXgMHGDEcHSgWsfEEXXToZKTLrYLDZ9amLnmggkhYE96hG9K148p6ZLeDhXCHrQ8FEnLbxWXNNQeM8d1uVgq2KbACF4p1aUpCvFQMzXZDbFqRaMcP5GbqXjNYcBPBtAeot9yTruqWGQ3ojLUMzwyYFT8D8JjTvNpVZevQ23SmzwvQgVSpBZzP4npSiv8yH1CJmm3yftxnaCvaqpNmVvup2dwRTgFQSMpUzbJas6qxpgbHhg3CCkVtEmhUwtEtce8bqZZYYtbhniBYBckGPj7NZMiuDW35eSuNEM4Mnhf4cGCpZnbP6KMVxUkMYGjpNdP8rKLF9uLq2eBc7ManKZ46sKzMShEXvrCmhcQSQ4YiT8oXD9TyirfSgkfoTnW47P4V8Zmrz22FYscxcBH27XgzPMYRp3SboKes";
	private static final String MAINNET_JOIN_GROUP =
			"1112g57QrvYFV6QNwyWDAWsecDNkNUbrTrN5C7Fse4A8WpPxpDZwjBCNVPu8Ei6ogZv5jhHTbtVjQQfykYMGCq3dTu3rSz2uqidq5TEfJgERTfUbr3ZNcRDeVZCtXSTsXL2XvaRGgvvgeQbcMv63dDpBgzznoEf3JN4RM9A42Cfdn85Nkiw5CW85Xi7a3g4e9ne4pwQJc3aymzG9ip85BN4nDLSuCvk8YJa4oJjghq9jKS8zSEWRe1md82xcvayS";

	@Before
	public void beforeTest() throws DataException {
		Common.useSettings("test-settings-v2-group-fee-wire.json");
		NTP.setFixedOffset(Settings.getInstance().getTestNtpOffset());
	}

	@After
	public void afterTest() throws DataException {
		Common.orphanCheck();
	}

	@Test
	public void testMainnetHistoricalTransactionsKeepOldLayout() throws TransformationException {
		assertEquals("Test chain must keep the wire-format trigger in the future", GROUP_FEE_TIMESTAMP, BlockChain.getInstance().getGroupFeeTimestamp());

		assertHistoricalRoundTrip(MAINNET_CREATE_GROUP, TransactionType.CREATE_GROUP, 228);
		assertHistoricalRoundTrip(MAINNET_UPDATE_GROUP, TransactionType.UPDATE_GROUP, 350);
		assertHistoricalRoundTrip(MAINNET_JOIN_GROUP, TransactionType.JOIN_GROUP, 188);
	}

	private static void assertHistoricalRoundTrip(String base58Raw, TransactionType expectedType, int expectedBytes) throws TransformationException {
		byte[] raw = Base58.decode(base58Raw);
		assertEquals(expectedType + " mainnet byte length", expectedBytes, raw.length);

		TransactionData transactionData = TransactionTransformer.fromBytes(raw);
		assertNotNull("Historical " + expectedType + " should parse", transactionData);
		assertEquals(expectedType, transactionData.getType());
		assertEquals("BYTE data too short should not occur", expectedBytes, TransactionTransformer.getDataLength(transactionData));

		switch (expectedType) {
			case CREATE_GROUP:
				assertEquals(0L, ((CreateGroupTransactionData) transactionData).getJoinFee());
				break;
			case UPDATE_GROUP:
				assertEquals(Long.valueOf(0L), ((UpdateGroupTransactionData) transactionData).getNewJoinFee());
				break;
			case JOIN_GROUP:
				assertEquals(0L, ((JoinGroupTransactionData) transactionData).getJoinFee());
				break;
			default:
				throw new AssertionError("Unexpected type " + expectedType);
		}

		byte[] reserialized = TransactionTransformer.toBytes(transactionData);
		assertArrayEquals(expectedType + " historical bytes must round-trip unchanged", raw, reserialized);
	}

	@Test
	public void testNewWireFormatAtTriggerSerializesJoinFee() throws DataException, TransformationException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			long trigger = BlockChain.getInstance().getGroupFeeTimestamp();

			long createFee = 500L;
			CreateGroupTransactionData create = new CreateGroupTransactionData(TestTransaction.generateBase(alice),
					"wire-create", "wire format create", true, ApprovalThreshold.ONE, 0, 1440, createFee);
			create.setTimestamp(trigger);
			Transaction.fromData(repository, create).sign(alice);
			int createOldLength = sizeWithoutJoinFee(create);
			byte[] createBytes = TransactionTransformer.toBytes(create);
			assertEquals("CREATE_GROUP at trigger gains eight-byte join fee", createOldLength + Long.BYTES, createBytes.length);
			assertEquals(createBytes.length, TransactionTransformer.getDataLength(create));
			CreateGroupTransactionData createParsed = (CreateGroupTransactionData) TransactionTransformer.fromBytes(createBytes);
			assertEquals(createFee, createParsed.getJoinFee());
			assertArrayEquals(createBytes, TransactionTransformer.toBytes(createParsed));

			long updateFee = 700L;
			UpdateGroupTransactionData update = new UpdateGroupTransactionData(TestTransaction.generateBase(alice),
					1, alice.getAddress(), "wire update", true, ApprovalThreshold.ONE, 0, 1440, updateFee);
			update.setTimestamp(trigger);
			Transaction.fromData(repository, update).sign(alice);
			int updateOldLength = sizeWithoutJoinFee(update);
			byte[] updateBytes = TransactionTransformer.toBytes(update);
			assertEquals("UPDATE_GROUP at trigger gains eight-byte newJoinFee", updateOldLength + Long.BYTES, updateBytes.length);
			assertEquals(updateBytes.length, TransactionTransformer.getDataLength(update));
			UpdateGroupTransactionData updateParsed = (UpdateGroupTransactionData) TransactionTransformer.fromBytes(updateBytes);
			assertEquals(Long.valueOf(updateFee), updateParsed.getNewJoinFee());
			assertArrayEquals(updateBytes, TransactionTransformer.toBytes(updateParsed));

			long joinFee = 900L;
			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), 1, joinFee);
			join.setTimestamp(trigger);
			Transaction.fromData(repository, join).sign(bob);
			int joinOldLength = sizeWithoutJoinFee(join);
			byte[] joinBytes = TransactionTransformer.toBytes(join);
			assertEquals("JOIN_GROUP at trigger gains eight-byte join fee", joinOldLength + Long.BYTES, joinBytes.length);
			assertEquals(joinBytes.length, TransactionTransformer.getDataLength(join));
			JoinGroupTransactionData joinParsed = (JoinGroupTransactionData) TransactionTransformer.fromBytes(joinBytes);
			assertEquals(joinFee, joinParsed.getJoinFee());
			assertArrayEquals(joinBytes, TransactionTransformer.toBytes(joinParsed));
		}
	}

	/** Compute the pre-trigger length by temporarily moving the timestamp one millisecond earlier. */
	private static int sizeWithoutJoinFee(TransactionData transactionData) throws TransformationException {
		long originalTimestamp = transactionData.getTimestamp();
		transactionData.setTimestamp(originalTimestamp - 1);
		try {
			return TransactionTransformer.getDataLength(transactionData);
		} finally {
			transactionData.setTimestamp(originalTimestamp);
		}
	}

	@Test
	public void testNonZeroJoinFeeRejectedBeforeWireTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			CreateGroupTransactionData create = new CreateGroupTransactionData(TestTransaction.generateBase(alice),
					"wire-early-create", "wire format early create", true, ApprovalThreshold.ONE, 0, 1440, 100L);
			create.setTimestamp(GROUP_FEE_TIMESTAMP - 1);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, create).isValid());

			// Create a group with zero fee so the UPDATE_GROUP reaches join fee validation.
			CreateGroupTransactionData zeroCreate = new CreateGroupTransactionData(TestTransaction.generateBase(alice),
					"wire-early-group", "wire format early group", true, ApprovalThreshold.ONE, 0, 1440, 0L);
			TransactionUtils.signAndMint(repository, zeroCreate, alice);
			int groupId = repository.getGroupRepository().fromGroupName("wire-early-group").getGroupId();

			UpdateGroupTransactionData update = new UpdateGroupTransactionData(TestTransaction.generateBase(alice),
					groupId, alice.getAddress(), "wire early update", true, ApprovalThreshold.ONE, 0, 1440, 100L);
			update.setTimestamp(GROUP_FEE_TIMESTAMP - 1);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, update).isValid());

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 100L);
			join.setTimestamp(GROUP_FEE_TIMESTAMP - 1);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, join).isValid());
		}
	}

	@Test
	public void testNullNewJoinFeeGatedByWireTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			CreateGroupTransactionData zeroCreate = new CreateGroupTransactionData(TestTransaction.generateBase(alice),
					"wire-null-fee", "wire null fee group", true, ApprovalThreshold.ONE, 0, 1440, 0L);
			TransactionUtils.signAndMint(repository, zeroCreate, alice);
			int groupId = repository.getGroupRepository().fromGroupName("wire-null-fee").getGroupId();

			// Historical JSON omission before the wire trigger is accepted and normalizes to zero.
			UpdateGroupTransactionData preTrigger = new UpdateGroupTransactionData(TestTransaction.generateBase(alice),
					groupId, alice.getAddress(), "null fee before", true, ApprovalThreshold.ONE, 0, 1440, 0L);
			preTrigger.setNewJoinFee(null);
			preTrigger.setTimestamp(GROUP_FEE_TIMESTAMP - 1);
			assertEquals(ValidationResult.OK, Transaction.fromData(repository, preTrigger).isValid());

			// At/after the wire trigger an omitted newJoinFee is rejected instead of clearing a fee.
			UpdateGroupTransactionData atTrigger = new UpdateGroupTransactionData(TestTransaction.generateBase(alice),
					groupId, alice.getAddress(), "null fee after", true, ApprovalThreshold.ONE, 0, 1440, 0L);
			atTrigger.setNewJoinFee(null);
			atTrigger.setTimestamp(GROUP_FEE_TIMESTAMP);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, atTrigger).isValid());
		}
	}

	@Test
	public void testJoinFeeBoundsRejected() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			long aboveMax = Asset.MAX_QUANTITY + 1;

			CreateGroupTransactionData create = new CreateGroupTransactionData(TestTransaction.generateBase(alice),
					"wire-too-large", "wire too large", true, ApprovalThreshold.ONE, 0, 1440, aboveMax);
			create.setTimestamp(GROUP_FEE_TIMESTAMP);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, create).isValid());

			CreateGroupTransactionData zeroCreate = new CreateGroupTransactionData(TestTransaction.generateBase(alice),
					"wire-bounds-group", "wire bounds group", true, ApprovalThreshold.ONE, 0, 1440, 0L);
			TransactionUtils.signAndMint(repository, zeroCreate, alice);
			int groupId = repository.getGroupRepository().fromGroupName("wire-bounds-group").getGroupId();

			UpdateGroupTransactionData update = new UpdateGroupTransactionData(TestTransaction.generateBase(alice),
					groupId, alice.getAddress(), "wire too large update", true, ApprovalThreshold.ONE, 0, 1440, aboveMax);
			update.setTimestamp(GROUP_FEE_TIMESTAMP);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, update).isValid());

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, aboveMax);
			join.setTimestamp(GROUP_FEE_TIMESTAMP);
			assertEquals(ValidationResult.INVALID_GROUP_JOIN_FEE, Transaction.fromData(repository, join).isValid());
		}
	}
}
