package org.qortal.transaction;

import org.qortal.account.Account;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.group.GroupJoinRequestData;
import org.qortal.data.transaction.GroupInviteTransactionData;
import org.qortal.data.transaction.JoinGroupTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.group.Group;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class GroupInviteTransaction extends Transaction {

	// Properties

	private GroupInviteTransactionData groupInviteTransactionData;
	private Account inviteeAccount = null;

	// Constructors

	public GroupInviteTransaction(Repository repository, TransactionData transactionData) {
		super(repository, transactionData);

		this.groupInviteTransactionData = (GroupInviteTransactionData) this.transactionData;
	}

	// More information

	@Override
	public List<String> getRecipientAddresses() throws DataException {
		return Collections.singletonList(this.groupInviteTransactionData.getInvitee());
	}

	// Navigation

	public Account getAdmin() {
		return this.getCreator();
	}

	public Account getInvitee() {
		if (this.inviteeAccount == null)
			this.inviteeAccount = new Account(this.repository, this.groupInviteTransactionData.getInvitee());

		return this.inviteeAccount;
	}

	// Processing

	@Override
	public ValidationResult isValid() throws DataException {
		int groupId = this.groupInviteTransactionData.getGroupId();

		// Check time to live zero (infinite) or positive
		if (this.groupInviteTransactionData.getTimeToLive() < 0)
			return ValidationResult.INVALID_LIFETIME;

		// Check member address is valid
		if (!Crypto.isValidAddress(this.groupInviteTransactionData.getInvitee()))
			return ValidationResult.INVALID_ADDRESS;

		// Check group exists
		if (!this.repository.getGroupRepository().groupExists(groupId))
			return ValidationResult.GROUP_DOES_NOT_EXIST;

		Account admin = getAdmin();

		// Can't invite if not an admin
		if (!this.repository.getGroupRepository().adminExists(groupId, admin.getAddress()))
			return ValidationResult.NOT_GROUP_ADMIN;

		Account invitee = getInvitee();

		// Check invitee not already in group
		if (this.repository.getGroupRepository().memberExists(groupId, invitee.getAddress()))
			return ValidationResult.ALREADY_GROUP_MEMBER;

		// Check invitee is not banned
		if (this.repository.getGroupRepository().banExists(groupId, invitee.getAddress(), this.groupInviteTransactionData.getTimestamp()))
			return ValidationResult.BANNED_FROM_GROUP;

		// Check creator has enough funds
		if (admin.getConfirmedBalance(Asset.QORT) < this.groupInviteTransactionData.getFee())
			return ValidationResult.NO_BALANCE;

		// If this invite will convert a pending join request into membership, the signed join
		// fee is charged from the invitee now. Validate the invitee can pay it.
		ValidationResult joinFeeValidationResult = validatePendingJoinFee();
		if (joinFeeValidationResult != ValidationResult.OK)
			return joinFeeValidationResult;

		// if null ownership group, then check for admin approval
		if( this.repository.getBlockRepository().getBlockchainHeight() >= BlockChain.getInstance().getNullGroupMembershipHeight() ) {
			String groupOwner = this.repository.getGroupRepository().getOwner(groupId);
			boolean groupOwnedByNullAccount = Objects.equals(groupOwner, Group.NULL_OWNER_ADDRESS);

			// Require approval if transaction relates to a group owned by the null account
			if (groupOwnedByNullAccount && !this.needsGroupApproval())
				return ValidationResult.GROUP_APPROVAL_REQUIRED;
		}

		return ValidationResult.OK;
	}

	/**
	 * Reported before every normal validation, so a bad balance is also refused to the sender.
	 */
	@Override
	public ValidationResult isProcessable() throws DataException {
		return validatePendingJoinFee();
	}

	/**
	 * If there is a pending join request for the invitee and join fees are active, an admin
	 * invite converts that request into membership and charges the signed join fee from the
	 * invitee. Return NO_BALANCE if the invitee cannot pay it.
	 */
	private ValidationResult validatePendingJoinFee() throws DataException {
		int groupId = this.groupInviteTransactionData.getGroupId();
		int nextHeight = this.repository.getBlockRepository().getBlockchainHeight() + 1;
		if (nextHeight < BlockChain.getInstance().getGroupFeeHeight())
			return ValidationResult.OK;

		GroupJoinRequestData joinRequestData = this.repository.getGroupRepository()
				.getJoinRequest(groupId, this.groupInviteTransactionData.getInvitee());
		if (joinRequestData == null || joinRequestData.getReference() == null)
			return ValidationResult.OK;

		TransactionData joinTransactionData = this.repository.getTransactionRepository()
				.fromSignature(joinRequestData.getReference());
		if (!(joinTransactionData instanceof JoinGroupTransactionData))
			return ValidationResult.OK;

		long joinFee = ((JoinGroupTransactionData) joinTransactionData).getJoinFee();
		if (joinFee <= 0)
			return ValidationResult.OK;

		// Group.join skips the transfer when the group is owned by the null account,
		// so do not demand a balance for a fee that will not be charged.
		if (Group.NULL_OWNER_ADDRESS.equals(this.repository.getGroupRepository().getOwner(groupId)))
			return ValidationResult.OK;

		if (getInvitee().getConfirmedBalance(Asset.QORT) < joinFee)
			return ValidationResult.NO_BALANCE;

		return ValidationResult.OK;
	}

	@Override
	public void preProcess() throws DataException {
		// Nothing to do
	}

	@Override
	public void process() throws DataException {
		// Update Group Membership
		Group group = new Group(this.repository, this.groupInviteTransactionData.getGroupId());
		group.invite(this.groupInviteTransactionData);

		// Save this transaction with updated member/admin references to transactions that can help restore state
		this.repository.getTransactionRepository().save(this.groupInviteTransactionData);
	}

	@Override
	public void orphan() throws DataException {
		// Revert group membership
		Group group = new Group(this.repository, this.groupInviteTransactionData.getGroupId());
		group.uninvite(this.groupInviteTransactionData);

		// Save this transaction with removed member/admin references
		this.repository.getTransactionRepository().save(this.groupInviteTransactionData);
	}

}
