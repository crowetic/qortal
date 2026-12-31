package org.qortal.test.naming;

import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.BlockChain;
import org.qortal.controller.repository.NamesDatabaseIntegrityCheck;
import org.qortal.data.naming.NameData;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UpdateNameTransactionData;
import org.qortal.group.Group;
import org.qortal.group.Group.ApprovalThreshold;
import org.qortal.naming.Name;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.GroupUtils;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.ApprovalStatus;

import java.util.Optional;

import static org.junit.Assert.*;

/** Rebuilding names whose transactions needed the approval of a group. */
public class NameApprovalRebuildTests extends Common {

	private static final int MINIMUM_DELAY = 5;

	private Repository repository;
	private PrivateKeyAccount bob;
	private int groupId;

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	private void setUp(Repository repository) throws DataException {
		this.repository = repository;
		this.bob = Common.getTestAccount(repository, "bob");
		BlockUtils.mintBlocks(repository, BlockChain.getInstance().getMultipleNamesPerAccountHeight());

		this.groupId = GroupUtils.createGroup(repository, "alice", "test-group", true, ApprovalThreshold.ONE, MINIMUM_DELAY, 1440);
		GroupUtils.joinGroup(repository, "bob", this.groupId);
	}

	@Test
	public void testPendingAndRejectedRegistration() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			this.setUp(repository);
			byte[] signature = register("test-name", this.groupId);

			new NamesDatabaseIntegrityCheck().rebuildAllNames();
			assertFalse(repository.getNameRepository().nameExists("test-name"));

			GroupUtils.approveTransaction(repository, "alice", signature, false);
			BlockUtils.mintBlocks(repository, MINIMUM_DELAY);
			assertEquals(ApprovalStatus.REJECTED, GroupUtils.getApprovalStatus(repository, signature));

			new NamesDatabaseIntegrityCheck().rebuildAllNames();
			assertFalse(repository.getNameRepository().nameExists("test-name"));
		}
	}

	@Test
	public void testNameFromEarlierRebuildIsRemoved() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			this.setUp(repository);
			byte[] signature = register("test-name", this.groupId);
			new Name(repository, (RegisterNameTransactionData) repository.getTransactionRepository().fromSignature(signature)).register();
			repository.saveChanges();
			assertEquals(Optional.of("test-name"), this.bob.getPrimaryName());

			new NamesDatabaseIntegrityCheck().rebuildAllNames();
			assertFalse(repository.getNameRepository().nameExists("test-name"));
			assertEquals(Optional.empty(), this.bob.getPrimaryName());
		}
	}

	/** The account keeps its other names and the first of them as primary name, in whatever order names are rebuilt. */
	@Test
	public void testRenameFromEarlierRebuildIsRemoved() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			this.setUp(repository);
			byte[] registration = register("test-name", this.groupId);
			GroupUtils.approveTransaction(repository, "alice", registration, true);
			BlockUtils.mintBlocks(repository, MINIMUM_DELAY);

			UpdateNameTransactionData transactionData = new UpdateNameTransactionData(TestTransaction.generateBase(this.bob, this.groupId), "test-name", "Test-Name", "");
			signAndMint(transactionData);
			for (int i = 0; i < 5; ++i)
				register("other-name-" + i, Group.NO_GROUP);

			new Name(repository, "test-name").update(transactionData);
			repository.saveChanges();
			assertEquals(Optional.of("Test-Name"), this.bob.getPrimaryName());

			new NamesDatabaseIntegrityCheck().rebuildAllNames();
			assertFalse(repository.getNameRepository().nameExists("Test-Name"));
			assertTrue(repository.getNameRepository().nameExists("test-name"));
			assertEquals(Optional.of("test-name"), this.bob.getPrimaryName());
			assertEquals(6, repository.getNameRepository().getNamesByOwner(this.bob.getAddress()).size());
		}
	}

	/** Somebody else registered the name in the meantime. */
	@Test
	public void testPrimaryNameOfOtherAccount() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			this.setUp(repository);
			byte[] signature = register("test-name", this.groupId);
			PrivateKeyAccount chloe = Common.getTestAccount(repository, "chloe");
			TransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(chloe), "test-name", "initial data");
			transactionData.setFee(Transaction.fromData(repository, transactionData).calcRecommendedFee());
			TransactionUtils.signAndMint(repository, transactionData, chloe);

			new Name(repository, (RegisterNameTransactionData) repository.getTransactionRepository().fromSignature(signature)).register();
			repository.saveChanges();
			assertEquals(Optional.of("test-name"), this.bob.getPrimaryName());

			new NamesDatabaseIntegrityCheck().rebuildAllNames();
			assertEquals(chloe.getAddress(), repository.getNameRepository().fromName("test-name").getOwner());
			assertEquals(Optional.of("test-name"), chloe.getPrimaryName());
			assertEquals(Optional.empty(), this.bob.getPrimaryName());
		}
	}

	@Test
	public void testApprovedRegistration() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			this.setUp(repository);
			byte[] signature = register("test-name", this.groupId);
			GroupUtils.approveTransaction(repository, "alice", signature, true);
			BlockUtils.mintBlocks(repository, MINIMUM_DELAY);
			assertEquals(ApprovalStatus.APPROVED, GroupUtils.getApprovalStatus(repository, signature));

			assertUnchangedByRebuild("test-name");
		}
	}

	/** Update that is approved after a newer one has been applied, so it's the last one. */
	@Test
	public void testUpdateApprovedLater() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			this.setUp(repository);
			byte[] registration = register("test-name", this.groupId);
			GroupUtils.approveTransaction(repository, "alice", registration, true);
			BlockUtils.mintBlocks(repository, MINIMUM_DELAY);

			byte[] firstUpdate = update("test-name", "first data");
			byte[] secondUpdate = update("test-name", "second data");
			GroupUtils.approveTransaction(repository, "alice", secondUpdate, true);
			BlockUtils.mintBlocks(repository, MINIMUM_DELAY);
			assertEquals("second data", repository.getNameRepository().fromName("test-name").getData());

			GroupUtils.approveTransaction(repository, "alice", firstUpdate, true);
			BlockUtils.mintBlock(repository);
			assertEquals("first data", repository.getNameRepository().fromName("test-name").getData());

			assertUnchangedByRebuild("test-name");
		}
	}

	private void assertUnchangedByRebuild(String name) throws DataException {
		NameData expected = this.repository.getNameRepository().fromName(name);
		new NamesDatabaseIntegrityCheck().rebuildAllNames();

		NameData actual = this.repository.getNameRepository().fromName(name);
		assertNotNull(actual);
		assertEquals(expected.getOwner(), actual.getOwner());
		assertEquals(expected.getData(), actual.getData());
		assertArrayEquals(expected.getReference(), actual.getReference());
	}

	private byte[] register(String name, int txGroupId) throws DataException {
		return signAndMint(new RegisterNameTransactionData(TestTransaction.generateBase(this.bob, txGroupId), name, "initial data"));
	}

	private byte[] update(String name, String newData) throws DataException {
		return signAndMint(new UpdateNameTransactionData(TestTransaction.generateBase(this.bob, this.groupId), name, "", newData));
	}

	private byte[] signAndMint(TransactionData transactionData) throws DataException {
		transactionData.setFee(Transaction.fromData(this.repository, transactionData).calcRecommendedFee());
		TransactionUtils.signAndMint(this.repository, transactionData, this.bob);
		return transactionData.getSignature();
	}

}
