package org.qortal.transaction;

import org.qortal.account.Account;
import org.qortal.account.PublicKeyAccount;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.shielded.ShieldedAnchorData;
import org.qortal.data.shielded.ShieldedCommitmentData;
import org.qortal.data.shielded.ShieldedJournalData;
import org.qortal.data.shielded.ShieldedNullifierData;
import org.qortal.data.shielded.ShieldedPoolStateData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.ShieldedRepository;
import org.qortal.shielded.QsvpPayload;
import org.qortal.shielded.QsvpSighash;
import org.qortal.shielded.ShieldedNative;
import org.qortal.shielded.ShieldedNative.VerifyResult;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.transform.TransformationException;

import java.util.Arrays;
import java.util.List;

/**
 * Shared validation and state-transition logic for the Qortal Shielded Value Pool (QSVP)
 * transaction types ({@code SHIELD}, {@code SHIELDED_PAYMENT}, {@code UNSHIELD}).
 *
 * <p>All shielded state is written through the repository connection (no static/instance caches)
 * so block-validation savepoints roll back cleanly. See
 * {@code docs/Anon QORT/phase2-shielded-pool-design.md} §7.
 */
public final class ShieldedTransactionSupport {

	/**
	 * Shielded transaction category, carrying the required envelope flags and value-balance sign.
	 */
	public enum Category {
		/** Transparent to shielded: spends disabled, negative value balance. */
		SHIELD(false, -1),
		/** Shielded to shielded: spends enabled, zero value balance. */
		SHIELDED_PAYMENT(true, 0),
		/** Shielded to transparent: spends enabled, positive value balance. */
		UNSHIELD(true, 1);

		private final boolean spendsEnabled;
		private final int valueBalanceSign;

		Category(boolean spendsEnabled, int valueBalanceSign) {
			this.spendsEnabled = spendsEnabled;
			this.valueBalanceSign = valueBalanceSign;
		}

		public boolean isSpendsEnabled() {
			return this.spendsEnabled;
		}

		public int getValueBalanceSign() {
			return this.valueBalanceSign;
		}
	}

	private ShieldedTransactionSupport() {
	}

	// Validation

	/**
	 * Validates a shielded transaction against the current repository state and the native Orchard
	 * verifier. Never throws for malformed payloads; returns the specific validation result.
	 */
	public static ValidationResult validate(Repository repository, TransactionData transactionData,
			Category category, byte[] senderPublicKey, byte[] payload, String recipient, long fee) throws DataException {
		// 1. Feature gate
		int blockchainHeight = repository.getBlockRepository().getBlockchainHeight();
		if ((long) blockchainHeight + 1L < BlockChain.getInstance().getShieldedValuePoolHeight())
			return ValidationResult.NOT_YET_RELEASED;

		// 2. Native availability: never accept an unverified payload
		if (!ShieldedNative.isAvailable() && !ShieldedNative.load())
			return ValidationResult.SHIELDED_UNAVAILABLE;

		// Defensive fee check (Transaction.isFeeValid covers minimum fees)
		if (fee < 0)
			return ValidationResult.NEGATIVE_FEE;

		if (senderPublicKey == null)
			return ValidationResult.MISSING_CREATOR;

		// 3. Envelope shape, flags and value-balance sign
		if (!QsvpPayload.isWellFormedShape(payload))
			return ValidationResult.SHIELDED_INVALID_PAYLOAD;

		if (QsvpPayload.spendsEnabled(payload) != category.isSpendsEnabled())
			return ValidationResult.SHIELDED_INVALID_PAYLOAD;

		if (!QsvpPayload.outputsEnabled(payload))
			return ValidationResult.SHIELDED_INVALID_PAYLOAD;

		long valueBalance = QsvpPayload.valueBalance(payload);
		switch (category.getValueBalanceSign()) {
			case -1:
				if (valueBalance >= 0)
					return ValidationResult.SHIELDED_INVALID_VALUE_BALANCE;
				break;
			case 0:
				if (valueBalance != 0)
					return ValidationResult.SHIELDED_INVALID_VALUE_BALANCE;
				break;
			default:
				if (valueBalance <= 0)
					return ValidationResult.SHIELDED_INVALID_VALUE_BALANCE;
				break;
		}

		long shieldedValue;
		if (category == Category.SHIELD) {
			if (valueBalance == Long.MIN_VALUE)
				return ValidationResult.SHIELDED_INVALID_VALUE_BALANCE;
			shieldedValue = -valueBalance;
		} else if (category == Category.UNSHIELD) {
			shieldedValue = valueBalance;
		} else {
			shieldedValue = 0L;
		}

		// 4. Qortal sighash verification through the native Orchard verifier
		byte[] sighash;
		try {
			sighash = QsvpSighash.compute(transactionData, payload);
		} catch (TransformationException e) {
			return ValidationResult.SHIELDED_INVALID_PAYLOAD;
		}
		if (sighash == null)
			return ValidationResult.SHIELDED_INVALID_PAYLOAD;

		VerifyResult verifyResult = ShieldedNative.verifyResult(payload, sighash);
		ValidationResult nativeFailure = mapVerifyResult(verifyResult);
		if (nativeFailure != null)
			return nativeFailure;

		ShieldedRepository shieldedRepository = repository.getShieldedRepository();

		// 5. Nullifiers (only for spends-enabled bundles)
		if (category.isSpendsEnabled()) {
			byte[][] nullifiers = QsvpPayload.nullifiers(payload);
			if (nullifiers == null)
				return ValidationResult.SHIELDED_INVALID_PAYLOAD;

			for (int i = 0; i < nullifiers.length; i++) {
				for (int j = 0; j < i; j++) {
					if (Arrays.equals(nullifiers[i], nullifiers[j]))
						return ValidationResult.SHIELDED_DUPLICATE_NULLIFIER;
				}
				if (shieldedRepository.nullifierExists(nullifiers[i]))
					return ValidationResult.SHIELDED_NULLIFIER_SPENT;
			}
		}

		// 6. Anchor (only for spends-enabled bundles)
		if (category.isSpendsEnabled()) {
			byte[] anchor = QsvpPayload.anchor(payload);
			if (anchor == null || !shieldedRepository.isKnownAnchor(anchor))
				return ValidationResult.SHIELDED_INVALID_ANCHOR;
		}

		// 7. Value bounds
		if (category == Category.SHIELD) {
			if (shieldedValue > Long.MAX_VALUE - fee)
				return ValidationResult.SHIELDED_INVALID_VALUE_BALANCE;
		} else if (category == Category.UNSHIELD) {
			if (shieldedValue > shieldedRepository.getPoolValue())
				return ValidationResult.SHIELDED_INSUFFICIENT_POOL;
		}

		// 8. Transparent balance check on the creator's confirmed balance
		Account sender = new PublicKeyAccount(repository, senderPublicKey);
		long requiredBalance = category == Category.SHIELD ? shieldedValue + fee : fee;
		if (sender.getConfirmedBalance(Asset.QORT) < requiredBalance)
			return ValidationResult.NO_BALANCE;

		// 9. UNSHIELD transparent recipient
		if (category == Category.UNSHIELD) {
			if (recipient == null || !Crypto.isValidAddress(recipient))
				return ValidationResult.SHIELDED_INVALID_RECIPIENT;
		}

		return ValidationResult.OK;
	}

	/** Maps a native verification result to a validation failure, or {@code null} when OK. */
	private static ValidationResult mapVerifyResult(VerifyResult verifyResult) {
		switch (verifyResult) {
			case OK:
				return null;
			case UNAVAILABLE:
				return ValidationResult.SHIELDED_UNAVAILABLE;
			case INVALID_VERSION:
			case INVALID_ACTION_COUNT:
			case INVALID_FLAGS:
			case MALFORMED:
				return ValidationResult.SHIELDED_INVALID_PAYLOAD;
			case INVALID_ANCHOR:
				return ValidationResult.SHIELDED_INVALID_ANCHOR;
			case PROOF_INVALID:
				return ValidationResult.SHIELDED_INVALID_PROOF;
			case SPEND_AUTH_INVALID:
				return ValidationResult.SHIELDED_INVALID_SPEND_AUTH;
			case BINDING_INVALID:
				return ValidationResult.SHIELDED_INVALID_BINDING;
			default:
				return ValidationResult.SHIELDED_INVALID_PAYLOAD;
		}
	}

	// Processing

	/**
	 * Applies a shielded transaction to the pool state and transparent balances. Any invariant
	 * failure throws {@link DataException}, which aborts block processing (and rolls back).
	 */
	public static void process(Repository repository, TransactionData transactionData, Category category,
			byte[] senderPublicKey, byte[] payload, String recipient) throws DataException {
		byte[] signature = requireSignature(transactionData);

		if (!QsvpPayload.isWellFormedShape(payload))
			throw new DataException("Shielded transaction payload malformed");

		if (!ShieldedNative.isAvailable())
			throw new DataException("Shielded native library unavailable during transaction processing");

		ShieldedRepository shieldedRepository = repository.getShieldedRepository();

		// Seed the pool state row at activation if it does not exist yet
		byte[] defaultRoot = ShieldedNative.treeDefaultRoot();
		if (defaultRoot == null || defaultRoot.length != 32)
			throw new DataException("Unable to compute shielded default root");
		shieldedRepository.ensurePoolState(defaultRoot);

		ShieldedPoolStateData prevState = shieldedRepository.getPoolState();
		if (prevState == null)
			throw new DataException("Shielded pool state missing");

		// Normalise legacy zero-length empty frontier to the canonical native serialization
		byte[] prevFrontier = prevState.getTreeFrontier();
		if (prevFrontier == null || prevFrontier.length == 0) {
			prevFrontier = ShieldedNative.treeEmptyFrontier();
			if (prevFrontier == null)
				throw new DataException("Unable to compute shielded empty frontier");
		}

		long prevTreeSize = prevState.getTreeSize();
		long commitmentCount = shieldedRepository.getCommitmentCount();
		if (prevTreeSize != commitmentCount)
			throw new DataException(String.format("Shielded tree size %d does not match commitment count %d",
					prevTreeSize, commitmentCount));

		long valueBalance = QsvpPayload.valueBalance(payload);
		long shieldedValue;
		long poolDelta;
		switch (category) {
			case SHIELD:
				if (valueBalance == Long.MIN_VALUE || valueBalance >= 0)
					throw new DataException("SHIELD transaction must have a negative value balance");
				shieldedValue = -valueBalance;
				poolDelta = shieldedValue;
				break;
			case UNSHIELD:
				if (valueBalance <= 0)
					throw new DataException("UNSHIELD transaction must have a positive value balance");
				shieldedValue = valueBalance;
				poolDelta = -shieldedValue;
				break;
			default:
				if (valueBalance != 0)
					throw new DataException("SHIELDED_PAYMENT transaction must have a zero value balance");
				shieldedValue = 0L;
				poolDelta = 0L;
				break;
		}

		long prevPoolValue = prevState.getPoolValue();
		long newPoolValue;
		if (poolDelta > 0) {
			if (poolDelta > Long.MAX_VALUE - prevPoolValue)
				throw new DataException("Shielded pool value overflow");
			newPoolValue = prevPoolValue + poolDelta;
		} else {
			if (-poolDelta > prevPoolValue)
				throw new DataException("Shielded pool value would become negative");
			newPoolValue = prevPoolValue + poolDelta;
		}
		if (newPoolValue < 0)
			throw new DataException("Shielded pool value would become negative");

		byte[][] commitments = QsvpPayload.commitments(payload);
		if (commitments == null || commitments.length == 0)
			throw new DataException("Shielded payload commitments missing");

		byte[][] nullifiers = null;
		if (category.isSpendsEnabled()) {
			nullifiers = QsvpPayload.nullifiers(payload);
			if (nullifiers == null || nullifiers.length != commitments.length)
				throw new DataException("Shielded payload nullifiers missing");
		}

		byte[] newFrontier = ShieldedNative.treeAppend(prevFrontier, commitments);
		if (newFrontier == null)
			throw new DataException("Unable to append shielded commitments to tree");
		byte[] newRoot = ShieldedNative.treeRoot(newFrontier);
		if (newRoot == null || newRoot.length != 32)
			throw new DataException("Unable to compute shielded tree root");
		long newTreeSize = ShieldedNative.treeSize(newFrontier);
		if (newTreeSize != prevTreeSize + commitments.length)
			throw new DataException("Shielded tree size mismatch after append");

		int blockHeight = repository.getBlockRepository().getBlockchainHeight() + 1;

		// Journal the exact before-image first so orphan() can restore it
		shieldedRepository.saveJournal(new ShieldedJournalData(signature, prevPoolValue, prevTreeSize,
				prevState.getTreeFrontier(), prevState.getCurrentRoot(), poolDelta, commitments.length,
				nullifiers == null ? 0 : nullifiers.length, blockHeight));

		// Nullifiers
		if (nullifiers != null) {
			for (byte[] nullifier : nullifiers) {
				if (shieldedRepository.nullifierExists(nullifier))
					throw new DataException("Shielded nullifier already spent");
				shieldedRepository.saveNullifier(new ShieldedNullifierData(nullifier, signature, blockHeight));
			}
		}

		// Commitments at contiguous leaf positions
		for (int i = 0; i < commitments.length; i++) {
			shieldedRepository.saveCommitment(new ShieldedCommitmentData(prevTreeSize + i, commitments[i],
					signature, blockHeight));
		}

		// Pool state
		shieldedRepository.savePoolState(new ShieldedPoolStateData(prevState.getProtocolVersion(),
				newPoolValue, newTreeSize, newFrontier, newRoot));

		// Retained anchor (the new current root)
		shieldedRepository.saveAnchor(new ShieldedAnchorData(newRoot, newTreeSize, signature,
				transactionData.getTimestamp()));

		// Transparent value movement
		if (category == Category.SHIELD) {
			Account sender = new PublicKeyAccount(repository, senderPublicKey);
			sender.modifyAssetBalance(Asset.QORT, -shieldedValue);
		} else if (category == Category.UNSHIELD) {
			if (recipient == null)
				throw new DataException("UNSHIELD transaction has no recipient");
			Account recipientAccount = new Account(repository, recipient);
			recipientAccount.modifyAssetBalance(Asset.QORT, shieldedValue);
		}
	}

	// Orphaning

	/**
	 * Reverses a previously processed shielded transaction using its journal row, restoring the
	 * exact prior pool state and reversing transparent value movement.
	 */
	public static void orphan(Repository repository, TransactionData transactionData, Category category,
			byte[] senderPublicKey, byte[] payload, String recipient) throws DataException {
		byte[] signature = requireSignature(transactionData);

		ShieldedRepository shieldedRepository = repository.getShieldedRepository();

		ShieldedJournalData journal = shieldedRepository.getJournal(signature);
		if (journal == null)
			throw new DataException("Missing shielded journal for transaction orphan");

		// Remove commitments added by this transaction
		List<ShieldedCommitmentData> commitments = shieldedRepository.getCommitmentsForTransaction(signature);
		for (ShieldedCommitmentData commitment : commitments)
			shieldedRepository.deleteCommitment(commitment.getPosition());

		// Remove nullifiers spent by this transaction
		List<byte[]> nullifiers = shieldedRepository.getNullifiersForTransaction(signature);
		for (byte[] nullifier : nullifiers)
			shieldedRepository.deleteNullifier(nullifier);

		// Remove anchors created by this transaction
		shieldedRepository.deleteAnchorsForTransaction(signature);

		// Restore the exact before-image pool state
		ShieldedPoolStateData currentState = shieldedRepository.getPoolState();
		int protocolVersion = currentState != null ? currentState.getProtocolVersion() : ShieldedNative.PROTOCOL_VERSION;
		shieldedRepository.savePoolState(new ShieldedPoolStateData(protocolVersion,
				journal.getPrevPoolValue(), journal.getPrevTreeSize(), journal.getPrevTreeFrontier(),
				journal.getPrevCurrentRoot()));

		shieldedRepository.deleteJournal(signature);

		// Reverse transparent value movement
		long valueBalance = QsvpPayload.valueBalance(payload);
		if (category == Category.SHIELD) {
			if (valueBalance == Long.MIN_VALUE || valueBalance >= 0)
				throw new DataException("SHIELD transaction must have a negative value balance");
			Account sender = new PublicKeyAccount(repository, senderPublicKey);
			sender.modifyAssetBalance(Asset.QORT, -valueBalance);
		} else if (category == Category.UNSHIELD) {
			if (valueBalance <= 0)
				throw new DataException("UNSHIELD transaction must have a positive value balance");
			if (recipient == null)
				throw new DataException("UNSHIELD transaction has no recipient");
			Account recipientAccount = new Account(repository, recipient);
			recipientAccount.modifyAssetBalance(Asset.QORT, -valueBalance);
		}
	}

	private static byte[] requireSignature(TransactionData transactionData) throws DataException {
		byte[] signature = transactionData.getSignature();
		if (signature == null)
			throw new DataException("Shielded transaction has no signature");
		return signature;
	}
}
