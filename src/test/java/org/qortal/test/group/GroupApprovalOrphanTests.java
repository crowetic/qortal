package org.qortal.test.group;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.BlockChain;
import org.qortal.data.asset.AssetData;
import org.qortal.data.transaction.AddGroupAdminTransactionData;
import org.qortal.data.transaction.GroupApprovalTransactionData;
import org.qortal.data.transaction.GroupInviteTransactionData;
import org.qortal.data.transaction.IssueAssetTransactionData;
import org.qortal.data.transaction.JoinGroupTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UpdateAssetTransactionData;
import org.qortal.group.Group;
import org.qortal.group.Group.ApprovalThreshold;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.GroupUtils;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction.ApprovalStatus;
import org.qortal.utils.Amounts;

import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Orphaning of blocks with group-approval decisions, together with other things that happen in the same block. */
public class GroupApprovalOrphanTests extends Common {

	@Before
	public void beforeTest() throws Exception {
		useSettings();
	}

	@After
	public void afterTest() throws DataException {
		Common.orphanCheck();
	}

	@Test
	public void testOwnUpdateInDecidingBlock() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			int groupId = createBobsGroup(repository);
			long assetId = issueAsset(repository, groupId);
			byte[] reference = getAsset(repository, assetId).getReference();

			byte[] proposal = importUpdate(repository, assetId, groupId, "proposal");
			BlockUtils.mintBlock(repository);
			addAdmin(repository, "bob", groupId, "alice");
			importApproval(repository, "bob", proposal, true);
			BlockUtils.mintBlock(repository);

			// As an admin, alice doesn't need approval for this one. It's in the block that decides about the proposal.
			byte[] update = importUpdate(repository, assetId, groupId, "own update");

			// Twice, as undoing also has to leave everything ready for doing it again
			for (int i = 0; i < 2; ++i) {
				BlockUtils.mintBlock(repository);
				assertEquals(ApprovalStatus.NOT_REQUIRED, GroupUtils.getApprovalStatus(repository, update));
				assertTrue(repository.getTransactionRepository().isConfirmed(update));
				assertEquals(repository.getBlockRepository().getBlockchainHeight(), (int) GroupUtils.getApprovalHeight(repository, proposal));
				assertEquals("proposal", getAsset(repository, assetId).getData());

				BlockUtils.orphanLastBlock(repository);
				assertEquals(ApprovalStatus.PENDING, GroupUtils.getApprovalStatus(repository, proposal));
				assertEquals("issued", getAsset(repository, assetId).getData());
				assertArrayEquals(reference, getAsset(repository, assetId).getReference());
			}
		}
	}

	@Test
	public void testJoinRequestInDecidingBlock() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			int bobsGroupId = createBobsGroup(repository);
			int groupId = GroupUtils.createGroup(repository, "alice", "closed group", false, ApprovalThreshold.ONE, 0, 100);
			String dilbert = address(repository, "dilbert");

			byte[] invite = importTransaction(repository, "alice",
					new GroupInviteTransactionData(TestTransaction.generateBase(account(repository, "alice"), bobsGroupId), groupId, dilbert, 0));
			BlockUtils.mintBlock(repository);
			importApproval(repository, "bob", invite, true);
			BlockUtils.mintBlock(repository);

			// Dilbert asks to join in the same block that approves the invite
			importTransaction(repository, "dilbert", new JoinGroupTransactionData(TestTransaction.generateBase(account(repository, "dilbert")), groupId));
			BlockUtils.mintBlock(repository);
			assertEquals(ApprovalStatus.APPROVED, GroupUtils.getApprovalStatus(repository, invite));
			assertTrue(repository.getGroupRepository().memberExists(groupId, dilbert));

			BlockUtils.orphanLastBlock(repository);
			assertFalse(repository.getGroupRepository().memberExists(groupId, dilbert));
			assertFalse(repository.getGroupRepository().inviteExists(groupId, dilbert));
			assertFalse(repository.getGroupRepository().joinRequestExists(groupId, dilbert));
		}
	}

	@Test
	public void testTwoDecisionsInOneBlock() throws Exception {
		int checkedCount = 0;

		for (boolean isFirstStoredLast : new boolean[] { true, false }) {
			useSettings();

			try (final Repository repository = RepositoryManager.getRepository()) {
				int groupId = createBobsGroup(repository);
				long assetId = issueAsset(repository, groupId);
				byte[] reference = getAsset(repository, assetId).getReference();

				byte[] first = importUpdate(repository, assetId, groupId, "first");
				Thread.sleep(2);
				byte[] second = importUpdate(repository, assetId, groupId, "second");
				BlockUtils.mintBlock(repository);
				importApproval(repository, "bob", first, true);
				Thread.sleep(2);
				importApproval(repository, "bob", second, true);
				BlockUtils.mintBlock(repository);

				storeAgain(repository, isFirstStoredLast ? second : first);
				storeAgain(repository, isFirstStoredLast ? first : second);
				BlockUtils.mintBlock(repository);
				assertEquals(ApprovalStatus.APPROVED, GroupUtils.getApprovalStatus(repository, first));
				assertEquals(ApprovalStatus.APPROVED, GroupUtils.getApprovalStatus(repository, second));

				// Both processing orders must be reversible, including after rows are re-saved.
				storeAgain(repository, first);
				storeAgain(repository, second);
				BlockUtils.orphanLastBlock(repository);
				assertEquals("issued", getAsset(repository, assetId).getData());
				assertArrayEquals(reference, getAsset(repository, assetId).getReference());
				++checkedCount;
			}
		}

		assertEquals(2, checkedCount);
	}

	/** Several transactions of one account in one block are only possible without checking references, as on mainnet. */
	@SuppressWarnings("unchecked")
	private static void useSettings() throws Exception {
		Common.useDefaultSettings();
		((Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true)).put("disableReferenceTimestamp", 0L);
	}

	private static PrivateKeyAccount account(Repository repository, String name) {
		return Common.getTestAccount(repository, name);
	}

	private static String address(Repository repository, String name) {
		return account(repository, name).getAddress();
	}

	private static AssetData getAsset(Repository repository, long assetId) throws DataException {
		return repository.getAssetRepository().fromAssetId(assetId);
	}

	/** Creates bob's group with alice as a member, so that bob decides about what alice sends for it. */
	private static int createBobsGroup(Repository repository) throws DataException {
		int groupId = GroupUtils.createGroup(repository, "bob", "bob group", true, ApprovalThreshold.ONE, 0, 100);
		GroupUtils.joinGroup(repository, "alice", groupId);
		return groupId;
	}

	/** Issues alice's asset, approved by this group, as will be needed for updating it. */
	private static long issueAsset(Repository repository, int groupId) throws DataException {
		byte[] signature = importTransaction(repository, "alice", new IssueAssetTransactionData(TestTransaction.generateBase(account(repository, "alice"), groupId),
				"approved asset", "description", 1000L * Amounts.MULTIPLIER, false, "issued", false));
		BlockUtils.mintBlock(repository);
		importApproval(repository, "bob", signature, true);
		BlockUtils.mintBlocks(repository, 2);
		return repository.getAssetRepository().fromAssetName("approved asset").getAssetId();
	}

	private static void addAdmin(Repository repository, String owner, int groupId, String member) throws DataException {
		TransactionUtils.signAndMint(repository,
				new AddGroupAdminTransactionData(TestTransaction.generateBase(account(repository, owner)), groupId, address(repository, member)), account(repository, owner));
	}

	private static TransactionData update(Repository repository, long assetId, int groupId, String newData) throws DataException {
		return new UpdateAssetTransactionData(TestTransaction.generateBase(account(repository, "alice"), groupId), assetId, address(repository, "alice"), "", newData);
	}

	private static byte[] importUpdate(Repository repository, long assetId, int groupId, String newData) throws DataException {
		return importTransaction(repository, "alice", update(repository, assetId, groupId, newData));
	}

	private static void importApproval(Repository repository, String admin, byte[] pendingSignature, boolean decision) throws DataException {
		importTransaction(repository, admin, new GroupApprovalTransactionData(TestTransaction.generateBase(account(repository, admin)), pendingSignature, decision));
	}

	private static byte[] importTransaction(Repository repository, String signer, TransactionData transactionData) throws DataException {
		TransactionUtils.signAndImportValid(repository, transactionData, account(repository, signer));
		return transactionData.getSignature();
	}

	/** Writes the same row again, as this can change the order in which rows are found. */
	private static void storeAgain(Repository repository, byte[] signature) throws DataException {
		repository.getTransactionRepository().save(repository.getTransactionRepository().fromSignature(signature));
		repository.saveChanges();
	}

}
