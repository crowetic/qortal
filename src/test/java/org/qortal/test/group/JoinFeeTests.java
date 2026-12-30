package org.qortal.test.group;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.Account;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.block.Block;
import org.qortal.block.BlockChain;
import org.qortal.data.group.GroupData;
import org.qortal.data.transaction.CreateGroupTransactionData;
import org.qortal.data.transaction.GroupInviteTransactionData;
import org.qortal.data.transaction.GroupKickTransactionData;
import org.qortal.data.transaction.JoinGroupTransactionData;
import org.qortal.data.transaction.LeaveGroupTransactionData;
import org.qortal.data.transaction.UpdateGroupTransactionData;
import org.qortal.group.Group;
import org.qortal.group.Group.ApprovalThreshold;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.ValidationResult;

import static org.junit.Assert.*;

/**
 * Tests for the group join fee feature (groupFeeHeight trigger).
 *
 * The test chain activates the trigger at height 10. Mints use the "alice-reward-share"
 * minter, whose rewards go to alice, so an owner or joiner chosen as bob/chloe has a
 * clean balance untouched by block rewards.
 */
public class JoinFeeTests extends Common {

	private int GROUP_FEE_HEIGHT;

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
		// Read after settings are loaded: test classes that use a different blockchain
		// config (such as the wire-format tests) can otherwise leave stale static values.
		GROUP_FEE_HEIGHT = BlockChain.getInstance().getGroupFeeHeight();
	}

	@After
	public void afterTest() throws DataException {
		Common.orphanCheck();
	}

	/** Mint one block with the dedicated reward-share minter. */
	private static Block mintBlock(Repository repository) throws DataException {
		return BlockUtils.mintBlock(repository);
	}

	/** Advance to at/after the join fee trigger height. */
	private void reachGroupFeeHeight(Repository repository) throws DataException {
		while (repository.getBlockRepository().getBlockchainHeight() < GROUP_FEE_HEIGHT)
			mintBlock(repository);
	}

	/** Advance until the chain is at the requested height. */
	private static void reachHeight(Repository repository, int targetHeight) throws DataException {
		while (repository.getBlockRepository().getBlockchainHeight() < targetHeight)
			mintBlock(repository);
	}

	private static CreateGroupTransactionData buildCreateGroup(PrivateKeyAccount owner, String groupName, boolean isOpen,
			long joinFee) throws DataException {
		return new CreateGroupTransactionData(TestTransaction.generateBase(owner), groupName,
				groupName + " (description)", isOpen, ApprovalThreshold.ONE, 10, 1440, joinFee);
	}

	private static UpdateGroupTransactionData buildUpdateGroup(PrivateKeyAccount owner, int groupId, String description,
			long newJoinFee) throws DataException {
		return new UpdateGroupTransactionData(TestTransaction.generateBase(owner), groupId, owner.getAddress(),
				description, true, ApprovalThreshold.ONE, 10, 1440, newJoinFee);
	}

	/** Creates a group owned by `owner` and returns its groupId. */
	private static int createGroup(Repository repository, PrivateKeyAccount owner, String groupName, long joinFee) throws DataException {
		CreateGroupTransactionData transactionData = buildCreateGroup(owner, groupName, true, joinFee);
		TransactionUtils.signAndMint(repository, transactionData, owner);
		GroupData groupData = repository.getGroupRepository().fromGroupName(groupName);
		assertNotNull("Group should exist", groupData);
		return groupData.getGroupId();
	}

	// 1
	@Test
	public void testCreateGroupWithJoinFeeBeforeFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			assertTrue("Chain should start below the trigger", repository.getBlockRepository().getBlockchainHeight() < GROUP_FEE_HEIGHT);

			CreateGroupTransactionData transactionData = buildCreateGroup(alice, "test-group-fee-before", true, 100L);
			ValidationResult result = TransactionUtils.signAndImport(repository, transactionData, alice);

			assertEquals("Creation with join fee should be valid before the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			GroupData groupData = repository.getGroupRepository().fromGroupName("test-group-fee-before");
			assertNotNull("Group should exist", groupData);
			assertEquals("Join fee should be recorded", 100L, groupData.getJoinFee());
		}
	}

	// 2
	@Test
	public void testCreateGroupWithJoinFeeAfterFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			reachGroupFeeHeight(repository);

			CreateGroupTransactionData transactionData = buildCreateGroup(alice, "test-group-fee-after", true, 200L);
			ValidationResult result = TransactionUtils.signAndImport(repository, transactionData, alice);

			assertEquals("Creation with join fee should be valid after the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			GroupData groupData = repository.getGroupRepository().fromGroupName("test-group-fee-after");
			assertNotNull("Group should exist", groupData);
			assertEquals("Join fee should be recorded", 200L, groupData.getJoinFee());
		}
	}

	// 3
	@Test
	public void testUpdateGroupJoinFeeBeforeFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			int groupId = createGroup(repository, alice, "test-group-update-before", 0L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "updated", 300L);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);
			assertEquals("Update should be valid before the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			assertEquals("Join fee should be updated", 300L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());
		}
	}

	// 4
	@Test
	public void testUpdateGroupJoinFeeAfterFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			reachGroupFeeHeight(repository);
			int groupId = createGroup(repository, alice, "test-group-update-after", 0L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "updated", 400L);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);
			assertEquals("Update should be valid after the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			assertEquals("Join fee should be updated", 400L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());
		}
	}

	// 5
	@Test
	public void testJoinGroupWithJoinFeeBeforeFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Owner is chloe (not a reward-share beneficiary), joiner is bob.
			int groupId = createGroup(repository, chloe, "test-group-join-before", 500L);

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join should be valid before the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Joiner should only pay the transaction fee", joinerBefore - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner should not receive a join fee before the trigger", ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	// 6
	@Test
	public void testJoinGroupWithJoinFeeAfterFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			int groupId = createGroup(repository, chloe, "test-group-join-after", 500L);

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join should be valid after the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Joiner should pay the join fee plus the transaction fee",
					joinerBefore - 500L - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner should receive the join fee", ownerBefore + 500L, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	// 7
	@Test
	public void testJoinGroupWithInsufficientBalanceAfterFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			long hugeFee = 1_000_000_000_000_000L;
			int groupId = createGroup(repository, chloe, "test-group-high-fee", hugeFee);

			assertTrue("Joiner should have insufficient balance", bob.getConfirmedBalance(Asset.QORT) < hugeFee);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, hugeFee);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join should fail on insufficient balance", ValidationResult.NO_BALANCE, result);
			assertFalse("Joiner should not be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
		}
	}

	// 8
	@Test
	public void testGroupInviteWithJoinFeeBeforeFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Closed group with a join fee, owned by chloe.
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-invite-before", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-invite-before").getGroupId();

			GroupInviteTransactionData invite = new GroupInviteTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), 1440);
			ValidationResult result = TransactionUtils.signAndImport(repository, invite, chloe);
			assertEquals("Invite should be valid before the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId);
			result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Accepting an invite should be valid before the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Joiner should only pay the transaction fee", joinerBefore - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner should not receive a join fee before the trigger", ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	// 9
	@Test
	public void testGroupInviteWithJoinFeeAfterFeatureTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-invite-after", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-invite-after").getGroupId();

			GroupInviteTransactionData invite = new GroupInviteTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), 1440);
			ValidationResult result = TransactionUtils.signAndImport(repository, invite, chloe);
			assertEquals("Invite should be valid after the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Accepting an invite should be valid after the trigger", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Joiner should pay the join fee plus the transaction fee",
					joinerBefore - 500L - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner should receive the join fee", ownerBefore + 500L, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	// 10
	@Test
	public void testUpdateJoinFeeFromNonZeroToZero() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			int groupId = createGroup(repository, alice, "test-group-fee-to-zero", 100L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "now free", 0L);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);
			assertEquals("Update should be valid", ValidationResult.OK, result);
			mintBlock(repository);

			assertEquals("Join fee should be zero", 0L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());
		}
	}

	// 11
	@Test
	public void testUpdateJoinFeeFromZeroToNonZero() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			int groupId = createGroup(repository, alice, "test-group-zero-to-fee", 0L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "now costs", 250L);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);
			assertEquals("Update should be valid", ValidationResult.OK, result);
			mintBlock(repository);

			assertEquals("Join fee should be set", 250L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());
		}
	}

	// 12
	@Test
	public void testCreateGroupWithNegativeJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

			CreateGroupTransactionData transactionData = buildCreateGroup(alice, "test-group-negative-fee", true, -10L);
			ValidationResult result = TransactionUtils.signAndImport(repository, transactionData, alice);

			assertEquals("Negative join fee should be rejected", ValidationResult.INVALID_GROUP_JOIN_FEE, result);
		}
	}

	// 13
	@Test
	public void testUpdateGroupWithNegativeJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			int groupId = createGroup(repository, alice, "test-group-update-negative-fee", 0L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "negative", -10L);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);

			assertEquals("Negative join fee update should be rejected", ValidationResult.INVALID_GROUP_JOIN_FEE, result);
			assertEquals("Join fee should be unchanged", 0L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());
		}
	}

	// 14
	@Test
	public void testBackwardCompatibilityWithExistingGroups() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// Existing group created with the default fee (0).
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-backward-compat", true, 0L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-backward-compat").getGroupId();
			assertEquals("Join fee should default to zero", 0L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());

			reachGroupFeeHeight(repository);

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join should be valid", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Joiner should only pay the transaction fee", joinerBefore - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner should receive no fee for a zero-fee group", ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
	 * Closed group: a join request is only a pending request, so no join fee is charged until
	 * membership is actually granted.
	 */
	// 16
	@Test
	public void testClosedGroupJoinRequestDoesNotPayJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-fee", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-fee").getGroupId();

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);

			assertFalse("Pending join request must not be a member yet", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Pending join request must only pay the transaction fee",
					joinerBefore - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner must not receive the join fee for a pending request",
					ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
	 * An admin invite that converts a pending join request into membership charges the signed
	 * join fee once, at the moment membership is granted.
	 */
	// 17
	@Test
	public void testInviteConvertingJoinRequestChargesJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-invite-fee", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-invite-fee").getGroupId();

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			long ownerAfterJoin = chloe.getConfirmedBalance(Asset.QORT);
			long joinerAfterJoin = bob.getConfirmedBalance(Asset.QORT);

			GroupInviteTransactionData invite = new GroupInviteTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), 1440);
			result = TransactionUtils.signAndImport(repository, invite, chloe);
			assertEquals("Invite should be valid", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Invitee should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertFalse("Join request should be consumed", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Invite must charge the joiner the signed join fee on joining",
					joinerAfterJoin - 500L, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Invite must pay the owner the signed join fee on joining",
					ownerAfterJoin - invite.getFee() + 500L, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
	 * Orphaning a join request block must not reverse a fee that was never charged: only the
	 * transaction fee is returned.
	 */
	// 18
	@Test
	public void testOrphaningJoinRequestReversesOnlyTransactionFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-orphan", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-orphan").getGroupId();

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			BlockUtils.orphanLastBlock(repository);

			assertFalse("Orphaning should remove the join request", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Orphaning a join request must restore the joiner's transaction fee",
					joinerBefore, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Orphaning a join request must not take an uncharged join fee from the owner",
					ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
	 * Leaving a paid group must not return the join fee.
	 * <p>
	 * The fee exists to make repeated joins costly, so a refund on leave would defeat it. The
	 * reversal of the fee happens only in Group.unjoin(), which is the orphaning counterpart of
	 * Group.join() and is reachable only from JoinGroupTransaction.orphan() during a chain
	 * reorganisation - never from the user-facing LEAVE_GROUP path.
	 */
	// 15
	@Test
	public void testLeaveGroupDoesNotRefundJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			int groupId = createGroup(repository, chloe, "test-group-leave-no-refund", 500L);

			// Bob joins and pays the join fee.
			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join should be valid after the trigger", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));

			// Snapshot balances immediately before leaving.
			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long leaverBefore = bob.getConfirmedBalance(Asset.QORT);

			// Bob leaves the group.
			LeaveGroupTransactionData leave = new LeaveGroupTransactionData(TestTransaction.generateBase(bob), groupId);
			result = TransactionUtils.signAndImport(repository, leave, bob);
			assertEquals("Leave should be valid", ValidationResult.OK, result);
			mintBlock(repository);

			assertFalse("Leaver should no longer be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Leaving must not refund the join fee",
					leaverBefore - leave.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner must keep the join fee",
					ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
		* A join transaction signed before the owner raises the fee must not be processable
		* afterwards: the signed fee is what the joiner agreed to, and it no longer matches.
		*/
	// 19
	@Test
	public void testStaleSignedJoinFeeRejectedAfterOwnerRaisesFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			int groupId = createGroup(repository, chloe, "test-group-stale-fee", 500L);

			// Bob signs a join for 500 before the owner changes the fee, but does not submit it yet.
			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			Transaction.fromData(repository, join).sign(bob);

			UpdateGroupTransactionData update = buildUpdateGroup(chloe, groupId, "raised fee", 700L);
			ValidationResult updateResult = TransactionUtils.signAndImport(repository, update, chloe);
			assertEquals("Owner update should be valid", ValidationResult.OK, updateResult);
			mintBlock(repository);
			assertEquals("Group fee should be raised", 700L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());

			ValidationResult joinResult = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Stale signed join fee must be rejected", ValidationResult.INVALID_GROUP_JOIN_FEE, joinResult);
			assertFalse("Joiner must not be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
		}
	}

	/**
		* An API request that omits newJoinFee must not silently clear an existing fee once the
		* field is part of the signed transaction wire format.
		*/
	// 20
	@Test
	public void testUpdateWithMissingNewJoinFeeRejected() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			int groupId = createGroup(repository, alice, "test-group-missing-fee", 100L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "missing fee", 0L);
			update.setNewJoinFee(null);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);

			assertEquals("Missing newJoinFee must be rejected", ValidationResult.INVALID_GROUP_JOIN_FEE, result);
			assertEquals("Existing join fee must be preserved", 100L, repository.getGroupRepository().fromGroupId(groupId).getJoinFee());
		}
	}

	/**
		* Join fees above Asset.MAX_QUANTITY must be rejected on create, update and join.
		*/
	// 21
	@Test
	public void testJoinFeeAboveMaximumRejected() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			long aboveMax = Asset.MAX_QUANTITY + 1;

			CreateGroupTransactionData create = buildCreateGroup(alice, "test-group-over-max-create", true, aboveMax);
			assertEquals("Over-max create join fee must be rejected",
					ValidationResult.INVALID_GROUP_JOIN_FEE, TransactionUtils.signAndImport(repository, create, alice));

			int groupId = createGroup(repository, alice, "test-group-over-max", 0L);

			UpdateGroupTransactionData update = buildUpdateGroup(alice, groupId, "over max", aboveMax);
			assertEquals("Over-max update join fee must be rejected",
					ValidationResult.INVALID_GROUP_JOIN_FEE, TransactionUtils.signAndImport(repository, update, alice));

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, aboveMax);
			assertEquals("Over-max signed join fee must be rejected",
					ValidationResult.INVALID_GROUP_JOIN_FEE, TransactionUtils.signAndImport(repository, join, bob));
		}
	}

	/**
		* A non-zero signed join fee must be rejected before the feature height trigger.
		*/
	// 22
	@Test
	public void testNonZeroJoinFeeRejectedBeforeHeightTrigger() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			assertTrue("Chain should start below the height trigger", repository.getBlockRepository().getBlockchainHeight() < GROUP_FEE_HEIGHT);
			int groupId = createGroup(repository, chloe, "test-group-join-early-fee", 500L);
			assertTrue("Group creation must still be below the height trigger",
					repository.getBlockRepository().getBlockchainHeight() + 1 < GROUP_FEE_HEIGHT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Non-zero join fee must be rejected before the height trigger",
					ValidationResult.INVALID_GROUP_JOIN_FEE, result);
			assertFalse("Joiner must not be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
		}
	}

	/**
		* Orphaning a block that confirmed an open-group paid membership must return the exact
		* signed join fee to the joiner and take it back from the owner.
		*/
	// 23
	@Test
	public void testOrphaningPaidMembershipReversesJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			int groupId = createGroup(repository, chloe, "test-group-open-orphan", 500L);

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Joiner should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Owner should receive the join fee", ownerBefore + 500L, chloe.getConfirmedBalance(Asset.QORT));

			BlockUtils.orphanLastBlock(repository);

			assertFalse("Orphaning should remove membership", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Orphaning must return the join fee to the joiner", joinerBefore, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Orphaning must take the join fee back from the owner", ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
		* Denying a pending join request on a closed group (via kick) never charges the join fee,
		* because membership was never granted.
		*/
	// 24
	@Test
	public void testDeniedClosedGroupJoinRequestChargesNoJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-deny-fee", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-deny-fee").getGroupId();

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			GroupKickTransactionData kick = new GroupKickTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), "denied");
			result = TransactionUtils.signAndImport(repository, kick, chloe);
			assertEquals("Owner should be able to deny the join request", ValidationResult.OK, result);
			mintBlock(repository);

			assertFalse("Join request should be removed", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertFalse("Joiner must not be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Denied join request must charge no join fee, only transaction fees",
					joinerBefore - join.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner must receive no join fee, only pay the kick transaction fee",
					ownerBefore - kick.getFee(), chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
	 * Orphaning an invite that converted a pending join request must reverse the join fee that
	 * the invite charged when it granted membership.
	 */
	// 25
	@Test
	public void testOrphaningInviteConversionReversesJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-invite-orphan", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-invite-orphan").getGroupId();

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			long ownerBeforeInvite = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBeforeInvite = bob.getConfirmedBalance(Asset.QORT);

			GroupInviteTransactionData invite = new GroupInviteTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), 1440);
			result = TransactionUtils.signAndImport(repository, invite, chloe);
			assertEquals("Invite should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Invitee should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Invite should charge the joiner", joinerBeforeInvite - 500L, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Invite should pay the owner", ownerBeforeInvite - invite.getFee() + 500L, chloe.getConfirmedBalance(Asset.QORT));

			BlockUtils.orphanLastBlock(repository);

			assertFalse("Orphaning invite should remove membership", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertTrue("Orphaning invite should restore the join request", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Orphaning invite must return the join fee to the joiner", joinerBeforeInvite, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Orphaning invite must take the join fee back from the owner", ownerBeforeInvite, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
	 * A closed-group pending join request does not need the join fee balance when submitted;
	 * the fee is checked when an admin invite grants membership.
	 */
	// 26
	@Test
	public void testPendingJoinRequestAllowedWithoutJoinFeeBalance() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			long hugeFee = 1_000_000_000_000_000L;
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-pending-poor", false, hugeFee);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-pending-poor").getGroupId();

			assertTrue("Joiner should not be able to pay the join fee", bob.getConfirmedBalance(Asset.QORT) < hugeFee);

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, hugeFee);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Pending join request should not require the join fee balance", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertFalse("Joiner should still not be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
		}
	}

	/**
	 * An admin invite that converts a pending join request must fail if the invitee cannot pay
	 * the signed join fee at that time.
	 */
	// 27
	@Test
	public void testInviteConversionRejectedWhenInviteeCannotPayJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			long hugeFee = 1_000_000_000_000_000L;
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-closed-invite-poor", false, hugeFee);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-closed-invite-poor").getGroupId();

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, hugeFee);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Pending join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			GroupInviteTransactionData invite = new GroupInviteTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), 1440);
			result = TransactionUtils.signAndImport(repository, invite, chloe);
			assertEquals("Invite conversion should fail without join fee balance", ValidationResult.NO_BALANCE, result);
			assertFalse("Invitee must not become a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertTrue("Pending join request should remain", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
		}
	}

	/**
	 * A group cannot be handed to the null owner with a non-zero join fee, because the fee would
	 * be sent to an account that can never spend it.
	 */
	// 28
	@Test
	public void testNullOwnerUpdateWithJoinFeeRejected() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
			int groupId = createGroup(repository, alice, "test-group-null-owner-fee", 0L);

			UpdateGroupTransactionData update = new UpdateGroupTransactionData(TestTransaction.generateBase(alice),
					groupId, Group.NULL_OWNER_ADDRESS, "handover with fee", true,
					ApprovalThreshold.ONE, 10, 1440, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, update, alice);
			assertEquals("Null-owner update with a join fee must be rejected",
					ValidationResult.INVALID_GROUP_JOIN_FEE, result);
			assertEquals("Group owner must remain unchanged", alice.getAddress(),
					repository.getGroupRepository().fromGroupId(groupId).getOwner());
		}
	}

	/**
		* An admin invite that converts a pending join request must not charge the signed join fee to
		* the null account when the group was handed over after the request was signed.
		* <p>
		* Rarer than the rejected update path: the owner clears the fee and transfers ownership to the
		* null account, which is valid, while a request signed at the old fee is still waiting.
		*/
	// 29
	@Test
	public void testInviteConversionToNullOwnerSkipsJoinFee() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");
			Account nullAccount = new Account(repository, Group.NULL_OWNER_ADDRESS);

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-null-conversion", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-null-conversion").getGroupId();

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Pending join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			// Owner clears the fee and hands the group to the null account. Valid because the fee is 0.
			UpdateGroupTransactionData update = new UpdateGroupTransactionData(TestTransaction.generateBase(chloe),
					groupId, Group.NULL_OWNER_ADDRESS, "handover to null", false,
					ApprovalThreshold.ONE, 10, 1440, 0L);
			result = TransactionUtils.signAndImport(repository, update, chloe);
			assertEquals("Null-owner update with zero fee should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertEquals("Group owner should be the null account", Group.NULL_OWNER_ADDRESS,
					repository.getGroupRepository().fromGroupId(groupId).getOwner());

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);
			long nullBefore = nullAccount.getConfirmedBalance(Asset.QORT);

			GroupInviteTransactionData invite = new GroupInviteTransactionData(
					TestTransaction.generateBase(chloe), groupId, bob.getAddress(), 1440);
			result = TransactionUtils.signAndImport(repository, invite, chloe);
			assertEquals("Invite should not demand a fee that will not be charged", ValidationResult.OK, result);
			mintBlock(repository);

			assertTrue("Invitee should be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertFalse("Join request should be consumed", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Joiner must not pay the signed join fee to the null account",
					joinerBefore, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Null account must not receive a join fee", nullBefore, nullAccount.getConfirmedBalance(Asset.QORT));
			assertEquals("Previous owner must not receive a join fee",
					ownerBefore - invite.getFee(), chloe.getConfirmedBalance(Asset.QORT));

			BlockUtils.orphanLastBlock(repository);
			assertFalse("Orphaning invite should remove membership", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertTrue("Orphaning invite should restore the join request", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Orphaning invite must restore the joiner's transaction fee",
					joinerBefore, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Orphaning invite must not take a fee from the null account",
					nullBefore, nullAccount.getConfirmedBalance(Asset.QORT));
			assertEquals("Orphaning invite must restore the previous owner's transaction fee",
					ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
		* After the join fee trigger, LEAVE_GROUP withdraws a pending join request instead of failing,
		* and orphaning restores it.
		*/
	// 30
	@Test
	public void testLeaveGroupWithdrawsPendingJoinRequest() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			reachGroupFeeHeight(repository);
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-group-withdraw-request", false, 500L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int groupId = repository.getGroupRepository().fromGroupName("test-group-withdraw-request").getGroupId();

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), groupId, 500L);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Pending join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));

			long ownerBefore = chloe.getConfirmedBalance(Asset.QORT);
			long joinerBefore = bob.getConfirmedBalance(Asset.QORT);

			LeaveGroupTransactionData leave = new LeaveGroupTransactionData(TestTransaction.generateBase(bob), groupId);
			result = TransactionUtils.signAndImport(repository, leave, bob);
			assertEquals("Leave should withdraw a pending join request", ValidationResult.OK, result);
			mintBlock(repository);

			assertFalse("Join request should be withdrawn", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertFalse("Leaver should not be a member", repository.getGroupRepository().memberExists(groupId, bob.getAddress()));
			assertEquals("Withdrawing must only cost the transaction fee",
					joinerBefore - leave.getFee(), bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Owner must not receive anything for a withdrawn request",
					ownerBefore, chloe.getConfirmedBalance(Asset.QORT));

			BlockUtils.orphanLastBlock(repository);

			assertTrue("Orphaning leave should restore the join request", repository.getGroupRepository().joinRequestExists(groupId, bob.getAddress()));
			assertEquals("Orphaning leave must restore the withdrawer's transaction fee",
					joinerBefore, bob.getConfirmedBalance(Asset.QORT));
			assertEquals("Orphaning leave must not change the owner balance",
					ownerBefore, chloe.getConfirmedBalance(Asset.QORT));
		}
	}

	/**
		* Before the join fee trigger, LEAVE_GROUP still requires membership, preserving historical
		* behavior.
		*/
	// 31
	@Test
	public void testLeaveGroupWithdrawBeforeFeatureTriggerRejected() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			// A closed group accepts a pending request without charge even before the trigger.
			CreateGroupTransactionData create = buildCreateGroup(chloe, "test-withdraw-before", false, 0L);
			TransactionUtils.signAndMint(repository, create, chloe);
			int closedGroupId = repository.getGroupRepository().fromGroupName("test-withdraw-before").getGroupId();

			JoinGroupTransactionData join = new JoinGroupTransactionData(TestTransaction.generateBase(bob), closedGroupId);
			ValidationResult result = TransactionUtils.signAndImport(repository, join, bob);
			assertEquals("Pending join request should be valid", ValidationResult.OK, result);
			mintBlock(repository);
			assertTrue("Join request should exist", repository.getGroupRepository().joinRequestExists(closedGroupId, bob.getAddress()));

			LeaveGroupTransactionData leave = new LeaveGroupTransactionData(TestTransaction.generateBase(bob), closedGroupId);
			result = TransactionUtils.signAndImport(repository, leave, bob);
			assertEquals("Before the trigger, leaving without membership must be rejected",
					ValidationResult.NOT_GROUP_MEMBER, result);
			assertTrue("Join request should remain", repository.getGroupRepository().joinRequestExists(closedGroupId, bob.getAddress()));

			// Sanity: the trigger is not reached by this test.
			assertTrue("Chain should still be below the trigger",
					repository.getBlockRepository().getBlockchainHeight() < GROUP_FEE_HEIGHT);
		}
	}
}
