package org.qortal.transaction;

import org.qortal.account.Account;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.data.group.GroupData;
import org.qortal.data.transaction.JoinGroupTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.group.Group;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.util.Collections;
import java.util.List;

public class JoinGroupTransaction extends Transaction {

	// Properties
	private JoinGroupTransactionData joinGroupTransactionData;

	// Constructors

	public JoinGroupTransaction(Repository repository, TransactionData transactionData) {
		super(repository, transactionData);

		this.joinGroupTransactionData = (JoinGroupTransactionData) this.transactionData;
	}

	// More information

	@Override
	public List<String> getRecipientAddresses() throws DataException {
		return Collections.emptyList();
	}

	// Navigation

	public Account getJoiner() {
		return this.getCreator();
	}

	// Processing

	@Override
	public ValidationResult isValid() throws DataException {
		int groupId = this.joinGroupTransactionData.getGroupId();

		// Check group exists
		if (!this.repository.getGroupRepository().groupExists(groupId))
			return ValidationResult.GROUP_DOES_NOT_EXIST;

		Account joiner = getJoiner();

		if (this.repository.getGroupRepository().memberExists(groupId, joiner.getAddress()))
			return ValidationResult.ALREADY_GROUP_MEMBER;

		// Check member is not banned
		if (this.repository.getGroupRepository().banExists(groupId, joiner.getAddress(), this.joinGroupTransactionData.getTimestamp()))
			return ValidationResult.BANNED_FROM_GROUP;

		// Check join request doesn't already exist
		if (this.repository.getGroupRepository().joinRequestExists(groupId, joiner.getAddress()))
			return ValidationResult.JOIN_REQUEST_EXISTS;

		// The join fee is part of the signed transaction, so the joiner's accepted fee
		// can never be increased by a concurrent UPDATE_GROUP.
		long joinFee = this.joinGroupTransactionData.getJoinFee();
		if (joinFee < 0 || joinFee > Asset.MAX_QUANTITY)
			return ValidationResult.INVALID_GROUP_JOIN_FEE;

		// Before the wire-format trigger the fee is not serialized, so only zero is valid.
		if (joinFee != 0 && this.joinGroupTransactionData.getTimestamp() < BlockChain.getInstance().getGroupFeeTimestamp())
			return ValidationResult.INVALID_GROUP_JOIN_FEE;

		long fee = this.joinGroupTransactionData.getFee();
		long joinerBalance = joiner.getConfirmedBalance(Asset.QORT);

		// Check joiner has enough funds for the transaction fee
		if (joinerBalance < fee)
			return ValidationResult.NO_BALANCE;

		// Use current height + 1 since this transaction will be in the next block
		int currentHeight = this.repository.getBlockRepository().getBlockchainHeight();
		int nextHeight = currentHeight + 1;
		if (nextHeight >= BlockChain.getInstance().getGroupFeeHeight()) {
			GroupData groupData = this.repository.getGroupRepository().fromGroupId(groupId);

			// The signed join fee must exactly match the group's current join fee
			if (joinFee != groupData.getJoinFee())
				return ValidationResult.INVALID_GROUP_JOIN_FEE;

			// The join fee is only charged when this transaction grants membership now:
			// open groups, or closed groups where an invite already exists. A closed-group
			// join request without an invite is pending and pays nothing until an invite
			// accepts it, so do not require the join fee balance here.
			boolean grantsMembershipImmediately = groupData.isOpen()
					|| this.repository.getGroupRepository().getInvite(groupId, joiner.getAddress()) != null;

			// No fee is charged when the group is owned by the null account.
			if (Group.NULL_OWNER_ADDRESS.equals(groupData.getOwner()))
				grantsMembershipImmediately = false;

			// Balance already covers the transaction fee, so check the join fee separately
			// to avoid overflowing when summing both amounts.
			if (grantsMembershipImmediately && joinFee > 0 && joinerBalance - fee < joinFee)
				return ValidationResult.NO_BALANCE;
		} else if (joinFee != 0) {
			// Before the feature trigger, join fees must not be charged or accepted
			return ValidationResult.INVALID_GROUP_JOIN_FEE;
		}

		return ValidationResult.OK;
	}

	@Override
	public void preProcess() throws DataException {
		// Nothing to do
	}

	@Override
	public void process() throws DataException {
		// Update Group Membership
		Group group = new Group(this.repository, this.joinGroupTransactionData.getGroupId());
		group.join(this.joinGroupTransactionData);

		// Save this transaction with cached references to transactions that can help restore state
		this.repository.getTransactionRepository().save(this.joinGroupTransactionData);
	}

	@Override
	public void orphan() throws DataException {
		// Revert group membership
		Group group = new Group(this.repository, this.joinGroupTransactionData.getGroupId());
		group.unjoin(this.joinGroupTransactionData);

		// Save this transaction with removed references
		this.repository.getTransactionRepository().save(this.joinGroupTransactionData);
	}

}
