package org.qortal.repository;

import org.qortal.data.shielded.ShieldedAnchorData;
import org.qortal.data.shielded.ShieldedCommitmentData;
import org.qortal.data.shielded.ShieldedJournalData;
import org.qortal.data.shielded.ShieldedNullifierData;
import org.qortal.data.shielded.ShieldedPoolStateData;

import java.util.List;

/**
 * Repository interface for Qortal Shielded Value Pool (QSVP) state.
 */
public interface ShieldedRepository {

	// Pool state (read)

	/** Returns the single pool state row, or null if it has not been initialised yet. */
	public ShieldedPoolStateData getPoolState() throws DataException;

	/** Returns the running shielded pool value (S_shielded), or 0 if uninitialised. */
	public long getPoolValue() throws DataException;

	/** Returns the current commitment tree root, or null if uninitialised. */
	public byte[] getCurrentRoot() throws DataException;

	// Pool state (write)

	/** Creates the pool state row if absent, using the given empty-tree root. */
	public void ensurePoolState(byte[] emptyRoot) throws DataException;

	/** Saves the pool state row. */
	public void savePoolState(ShieldedPoolStateData poolStateData) throws DataException;

	// Commitments

	/** Returns the number of commitment leaves in the tree. */
	public long getCommitmentCount() throws DataException;

	/** Returns commitments starting at the given position (inclusive). */
	public List<ShieldedCommitmentData> getCommitments(long fromPosition, int limit) throws DataException;

	/** Returns the commitments added by the given transaction. */
	public List<ShieldedCommitmentData> getCommitmentsForTransaction(byte[] transactionSignature) throws DataException;

	/** Returns whether a commitment with the given cmx exists. */
	public boolean commitmentExists(byte[] cmx) throws DataException;

	public void saveCommitment(ShieldedCommitmentData commitmentData) throws DataException;

	public void deleteCommitment(long position) throws DataException;

	// Nullifiers

	public boolean nullifierExists(byte[] nullifier) throws DataException;

	public List<byte[]> getNullifiersForTransaction(byte[] transactionSignature) throws DataException;

	public void saveNullifier(ShieldedNullifierData nullifierData) throws DataException;

	public void deleteNullifier(byte[] nullifier) throws DataException;

	// Anchors

	public boolean anchorExists(byte[] anchor) throws DataException;

	/** Returns the current root or a retained anchor. */
	public boolean isKnownAnchor(byte[] anchor) throws DataException;

	public void saveAnchor(ShieldedAnchorData anchorData) throws DataException;

	public void deleteAnchorsForTransaction(byte[] transactionSignature) throws DataException;

	// Journal

	public ShieldedJournalData getJournal(byte[] signature) throws DataException;

	public void saveJournal(ShieldedJournalData journalData) throws DataException;

	public void deleteJournal(byte[] signature) throws DataException;
}
