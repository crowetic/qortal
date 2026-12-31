package org.qortal.repository.hsqldb;

import org.qortal.data.shielded.ShieldedAnchorData;
import org.qortal.data.shielded.ShieldedCommitmentData;
import org.qortal.data.shielded.ShieldedJournalData;
import org.qortal.data.shielded.ShieldedNullifierData;
import org.qortal.data.shielded.ShieldedPoolStateData;
import org.qortal.repository.DataException;
import org.qortal.repository.ShieldedRepository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class HSQLDBShieldedRepository implements ShieldedRepository {

	/** Pool-state protocol version stored in ShieldedPoolState. */
	public static final int PROTOCOL_VERSION = 1;

	protected HSQLDBRepository repository;

	public HSQLDBShieldedRepository(HSQLDBRepository repository) {
		this.repository = repository;
	}

	// Pool state

	@Override
	public ShieldedPoolStateData getPoolState() throws DataException {
		String sql = "SELECT protocol_version, pool_value, tree_size, tree_frontier, current_root FROM ShieldedPoolState WHERE id = 1";

		try (ResultSet resultSet = this.repository.checkedExecute(sql)) {
			if (resultSet == null)
				return null;

			int protocolVersion = resultSet.getInt(1);
			long poolValue = resultSet.getLong(2);
			long treeSize = resultSet.getLong(3);
			byte[] treeFrontier = resultSet.getBytes(4);
			byte[] currentRoot = resultSet.getBytes(5);

			return new ShieldedPoolStateData(protocolVersion, poolValue, treeSize, treeFrontier, currentRoot);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded pool state from repository", e);
		}
	}

	@Override
	public long getPoolValue() throws DataException {
		String sql = "SELECT pool_value FROM ShieldedPoolState WHERE id = 1";

		try (ResultSet resultSet = this.repository.checkedExecute(sql)) {
			if (resultSet == null)
				return 0L;

			return resultSet.getLong(1);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded pool value from repository", e);
		}
	}

	@Override
	public byte[] getCurrentRoot() throws DataException {
		String sql = "SELECT current_root FROM ShieldedPoolState WHERE id = 1";

		try (ResultSet resultSet = this.repository.checkedExecute(sql)) {
			if (resultSet == null)
				return null;

			return resultSet.getBytes(1);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded current root from repository", e);
		}
	}

	@Override
	public void ensurePoolState(byte[] emptyRoot) throws DataException {
		ShieldedPoolStateData existing = getPoolState();
		if (existing != null)
			return;

		// Empty frontier is represented by a zero-length byte array; tree size 0, root = empty root.
		ShieldedPoolStateData poolStateData = new ShieldedPoolStateData(PROTOCOL_VERSION, 0L, 0L, new byte[0], emptyRoot);
		savePoolState(poolStateData);
	}

	@Override
	public void savePoolState(ShieldedPoolStateData poolStateData) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldedPoolState");

		saveHelper.bind("id", 1)
				.bind("protocol_version", poolStateData.getProtocolVersion())
				.bind("pool_value", poolStateData.getPoolValue())
				.bind("tree_size", poolStateData.getTreeSize())
				.bind("tree_frontier", poolStateData.getTreeFrontier() == null ? new byte[0] : poolStateData.getTreeFrontier())
				.bind("current_root", poolStateData.getCurrentRoot());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shielded pool state into repository", e);
		}
	}

	// Commitments

	@Override
	public long getCommitmentCount() throws DataException {
		String sql = "SELECT COALESCE(MAX(commitment_position) + 1, 0) FROM ShieldedCommitments";

		try (ResultSet resultSet = this.repository.checkedExecute(sql)) {
			if (resultSet == null)
				return 0L;

			return resultSet.getLong(1);
		} catch (SQLException e) {
			throw new DataException("Unable to count shielded commitments in repository", e);
		}
	}

	@Override
	public List<ShieldedCommitmentData> getCommitments(long fromPosition, int limit) throws DataException {
		String sql = "SELECT commitment_position, cmx, transaction_signature, block_height FROM ShieldedCommitments "
				+ "WHERE commitment_position >= ? ORDER BY commitment_position ASC LIMIT ?";

		List<ShieldedCommitmentData> commitments = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql, fromPosition, limit)) {
			if (resultSet == null)
				return commitments;

			do {
				long position = resultSet.getLong(1);
				byte[] cmx = resultSet.getBytes(2);
				byte[] transactionSignature = resultSet.getBytes(3);
				Integer blockHeight = resultSet.getInt(4);
				if (blockHeight == 0 && resultSet.wasNull())
					blockHeight = null;

				commitments.add(new ShieldedCommitmentData(position, cmx, transactionSignature, blockHeight));
			} while (resultSet.next());

			return commitments;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded commitments from repository", e);
		}
	}

	@Override
	public List<ShieldedCommitmentData> getCommitmentsForTransaction(byte[] transactionSignature) throws DataException {
		String sql = "SELECT commitment_position, cmx, transaction_signature, block_height FROM ShieldedCommitments "
				+ "WHERE transaction_signature = ? ORDER BY commitment_position ASC";

		List<ShieldedCommitmentData> commitments = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql, transactionSignature)) {
			if (resultSet == null)
				return commitments;

			do {
				long position = resultSet.getLong(1);
				byte[] cmx = resultSet.getBytes(2);
				byte[] txSignature = resultSet.getBytes(3);
				Integer blockHeight = resultSet.getInt(4);
				if (blockHeight == 0 && resultSet.wasNull())
					blockHeight = null;

				commitments.add(new ShieldedCommitmentData(position, cmx, txSignature, blockHeight));
			} while (resultSet.next());

			return commitments;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded commitments for transaction from repository", e);
		}
	}

	@Override
	public boolean commitmentExists(byte[] cmx) throws DataException {
		try {
			return this.repository.exists("ShieldedCommitments", "cmx = ?", cmx);
		} catch (SQLException e) {
			throw new DataException("Unable to check shielded commitment in repository", e);
		}
	}

	@Override
	public void saveCommitment(ShieldedCommitmentData commitmentData) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldedCommitments");

		saveHelper.bind("commitment_position", commitmentData.getPosition())
				.bind("cmx", commitmentData.getCmx())
				.bind("transaction_signature", commitmentData.getTransactionSignature())
				.bind("block_height", commitmentData.getBlockHeight());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shielded commitment into repository", e);
		}
	}

	@Override
	public void deleteCommitment(long position) throws DataException {
		try {
			this.repository.delete("ShieldedCommitments", "commitment_position = ?", position);
		} catch (SQLException e) {
			throw new DataException("Unable to delete shielded commitment from repository", e);
		}
	}

	// Nullifiers

	@Override
	public boolean nullifierExists(byte[] nullifier) throws DataException {
		try {
			return this.repository.exists("ShieldedNullifiers", "nullifier = ?", nullifier);
		} catch (SQLException e) {
			throw new DataException("Unable to check shielded nullifier in repository", e);
		}
	}

	@Override
	public List<byte[]> getNullifiersForTransaction(byte[] transactionSignature) throws DataException {
		String sql = "SELECT nullifier FROM ShieldedNullifiers WHERE transaction_signature = ?";

		List<byte[]> nullifiers = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql, transactionSignature)) {
			if (resultSet == null)
				return nullifiers;

			do {
				nullifiers.add(resultSet.getBytes(1));
			} while (resultSet.next());

			return nullifiers;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded nullifiers for transaction from repository", e);
		}
	}

	@Override
	public void saveNullifier(ShieldedNullifierData nullifierData) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldedNullifiers");

		saveHelper.bind("nullifier", nullifierData.getNullifier())
				.bind("transaction_signature", nullifierData.getTransactionSignature())
				.bind("block_height", nullifierData.getBlockHeight());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shielded nullifier into repository", e);
		}
	}

	@Override
	public void deleteNullifier(byte[] nullifier) throws DataException {
		try {
			this.repository.delete("ShieldedNullifiers", "nullifier = ?", nullifier);
		} catch (SQLException e) {
			throw new DataException("Unable to delete shielded nullifier from repository", e);
		}
	}

	// Anchors

	@Override
	public boolean anchorExists(byte[] anchor) throws DataException {
		try {
			return this.repository.exists("ShieldedAnchors", "anchor = ?", anchor);
		} catch (SQLException e) {
			throw new DataException("Unable to check shielded anchor in repository", e);
		}
	}

	@Override
	public boolean isKnownAnchor(byte[] anchor) throws DataException {
		if (anchor == null || anchor.length != 32)
			return false;

		byte[] currentRoot = getCurrentRoot();
		if (currentRoot != null && Arrays.equals(currentRoot, anchor))
			return true;

		return anchorExists(anchor);
	}

	@Override
	public void saveAnchor(ShieldedAnchorData anchorData) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldedAnchors");

		saveHelper.bind("anchor", anchorData.getAnchor())
				.bind("tree_size", anchorData.getTreeSize())
				.bind("transaction_signature", anchorData.getTransactionSignature())
				.bind("created_when", anchorData.getCreatedWhen());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shielded anchor into repository", e);
		}
	}

	@Override
	public void deleteAnchorsForTransaction(byte[] transactionSignature) throws DataException {
		try {
			this.repository.delete("ShieldedAnchors", "transaction_signature = ?", transactionSignature);
		} catch (SQLException e) {
			throw new DataException("Unable to delete shielded anchors for transaction from repository", e);
		}
	}

	// Journal

	@Override
	public ShieldedJournalData getJournal(byte[] signature) throws DataException {
		String sql = "SELECT prev_pool_value, prev_tree_size, prev_tree_frontier, prev_current_root, "
				+ "pool_delta, commitment_count, nullifier_count, block_height FROM ShieldedJournal WHERE signature = ?";

		try (ResultSet resultSet = this.repository.checkedExecute(sql, signature)) {
			if (resultSet == null)
				return null;

			long prevPoolValue = resultSet.getLong(1);
			long prevTreeSize = resultSet.getLong(2);
			byte[] prevTreeFrontier = resultSet.getBytes(3);
			byte[] prevCurrentRoot = resultSet.getBytes(4);
			long poolDelta = resultSet.getLong(5);
			int commitmentCount = resultSet.getInt(6);
			int nullifierCount = resultSet.getInt(7);
			Integer blockHeight = resultSet.getInt(8);
			if (blockHeight == 0 && resultSet.wasNull())
				blockHeight = null;

			return new ShieldedJournalData(signature, prevPoolValue, prevTreeSize, prevTreeFrontier, prevCurrentRoot,
					poolDelta, commitmentCount, nullifierCount, blockHeight);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch shielded journal from repository", e);
		}
	}

	@Override
	public void saveJournal(ShieldedJournalData journalData) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ShieldedJournal");

		saveHelper.bind("signature", journalData.getSignature())
				.bind("prev_pool_value", journalData.getPrevPoolValue())
				.bind("prev_tree_size", journalData.getPrevTreeSize())
				.bind("prev_tree_frontier", journalData.getPrevTreeFrontier() == null ? new byte[0] : journalData.getPrevTreeFrontier())
				.bind("prev_current_root", journalData.getPrevCurrentRoot())
				.bind("pool_delta", journalData.getPoolDelta())
				.bind("commitment_count", journalData.getCommitmentCount())
				.bind("nullifier_count", journalData.getNullifierCount())
				.bind("block_height", journalData.getBlockHeight());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save shielded journal into repository", e);
		}
	}

	@Override
	public void deleteJournal(byte[] signature) throws DataException {
		try {
			this.repository.delete("ShieldedJournal", "signature = ?", signature);
		} catch (SQLException e) {
			throw new DataException("Unable to delete shielded journal from repository", e);
		}
	}
}
