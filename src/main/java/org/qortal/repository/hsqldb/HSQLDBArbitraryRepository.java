package org.qortal.repository.hsqldb;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.qortal.api.SearchMode;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.metadata.ArbitraryDataTransactionMetadata;
import org.qortal.arbitrary.misc.Category;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.arbitrary.ArbitraryResourceCache;
import org.qortal.data.arbitrary.ArbitraryResourceCursor;
import org.qortal.data.arbitrary.ArbitraryResourceData;
import org.qortal.data.arbitrary.ArbitraryResourceDirtyData;
import org.qortal.data.arbitrary.ArbitraryResourceMetadata;
import org.qortal.data.arbitrary.ArbitraryResourceRepairCandidate;
import org.qortal.data.arbitrary.ArbitraryResourceStatus;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.ArbitraryTransactionData.Compression;
import org.qortal.data.transaction.ArbitraryTransactionData.DataType;
import org.qortal.data.transaction.ArbitraryTransactionData.Method;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.controller.arbitrary.ArbitraryTransactionDataHashWrapper;
import org.qortal.repository.ArbitraryRepository;
import org.qortal.repository.DataException;
import org.qortal.settings.Settings;
import org.qortal.transaction.ArbitraryTransaction;
import org.qortal.transaction.Transaction.ApprovalStatus;
import org.qortal.utils.Base58;
import org.qortal.utils.ByteArray;
import org.qortal.utils.ListUtils;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class HSQLDBArbitraryRepository implements ArbitraryRepository {

	private static final Logger LOGGER = LogManager.getLogger(HSQLDBArbitraryRepository.class);

	private static final int SIGNATURE_BATCH_SIZE = 500;
	private static final String ARBITRARY_TRANSACTION_SELECT = "SELECT type, reference, signature, creator, Transactions.created_when, fee, " +
			"tx_group_id, block_height, approval_status, approval_height, " +
			"version, nonce, service, size, is_data_raw, data, metadata_hash, " +
			"name, identifier, update_method, secret, compression FROM ArbitraryTransactions " +
			"JOIN Transactions USING (signature) ";

	protected HSQLDBRepository repository;
	
	public HSQLDBArbitraryRepository(HSQLDBRepository repository) {
		this.repository = repository;
	}

	private ArbitraryTransactionData getTransactionData(byte[] signature) throws DataException {
		TransactionData transactionData = this.repository.getTransactionRepository().fromSignature(signature);
		if (transactionData == null)
			return null;

		return (ArbitraryTransactionData) transactionData;
	}


	// Utils

	@Override
	public boolean isDataLocal(byte[] signature) throws DataException {
		ArbitraryTransactionData transactionData = getTransactionData(signature);
		if (transactionData == null) {
			return false;
		}

		// Raw data is always available
		if (transactionData.getDataType() == DataType.RAW_DATA) {
			return true;
		}

		// Load data file(s)
		ArbitraryDataFile arbitraryDataFile = ArbitraryDataFile.fromTransactionData(transactionData);

		// Check if we already have the complete data file or all chunks
		if (arbitraryDataFile.allFilesExist()) {
			return true;
		}

		return false;
	}

	@Override
	public byte[] fetchData(byte[] signature) {
		try {
			ArbitraryTransactionData transactionData = getTransactionData(signature);
			if (transactionData == null) {
				return null;
			}

			// Raw data is always available
			if (transactionData.getDataType() == DataType.RAW_DATA) {
				return transactionData.getData();
			}

			// Load data file(s)
			ArbitraryDataFile arbitraryDataFile = ArbitraryDataFile.fromTransactionData(transactionData);

			// If we have the complete data file, return it
			if (arbitraryDataFile.exists()) {
				// Ensure the file's size matches the size reported by the transaction (throws a DataException if not)
				arbitraryDataFile.validateFileSize(transactionData.getSize());

				return arbitraryDataFile.getBytes();
			}

			// Alternatively, if we have all the chunks, combine them into a single file
			if (arbitraryDataFile.allChunksExist()) {
				arbitraryDataFile.join();

				// Verify that the combined hash matches the expected hash
				byte[] digest = transactionData.getData();
				if (!digest.equals(arbitraryDataFile.digest())) {
					LOGGER.info(String.format("Hash mismatch for transaction: %s", Base58.encode(signature)));
					return null;
				}

				// Ensure the file's size matches the size reported by the transaction
				arbitraryDataFile.validateFileSize(transactionData.getSize());

				return arbitraryDataFile.getBytes();
			}

		} catch (DataException e) {
			LOGGER.info("Unable to fetch data for transaction {}: {}", Base58.encode(signature), e.getMessage());
			return null;
		}

		return null;
	}


	// Transaction related

	@Override
	public void save(ArbitraryTransactionData arbitraryTransactionData) throws DataException {
		// Already hashed? Nothing to do
		if (arbitraryTransactionData.getDataType() == DataType.DATA_HASH) {
			return;
		}

		// Trivial-sized payloads can remain in raw form
		if (arbitraryTransactionData.getDataType() == DataType.RAW_DATA && arbitraryTransactionData.getData().length <= ArbitraryTransaction.MAX_DATA_SIZE) {
			return;
		}

		throw new IllegalStateException(String.format("Supplied data is larger than maximum size (%d bytes). Please use ArbitraryDataWriter.", ArbitraryTransaction.MAX_DATA_SIZE));
	}

	@Override
	public void delete(ArbitraryTransactionData arbitraryTransactionData) throws DataException {
		// No need to do anything if we still only have raw data, and hence nothing saved in filesystem
		if (arbitraryTransactionData.getDataType() == DataType.RAW_DATA) {
			return;
		}

		// Load data file(s)
		ArbitraryDataFile arbitraryDataFile = ArbitraryDataFile.fromTransactionData(arbitraryTransactionData);

		// Delete file, chunks, and metadata
		arbitraryDataFile.deleteAll(true);
	}

	@Override
	public List<ArbitraryTransactionData> getArbitraryTransactions(String name, Service service, String identifier, long since) throws DataException {
		StringBuilder sql = new StringBuilder("SELECT type, reference, signature, creator, Transactions.created_when, fee, " +
				"tx_group_id, block_height, approval_status, approval_height, " +
				"version, nonce, service, size, is_data_raw, data, metadata_hash, " +
				"name, identifier, update_method, secret, compression FROM ArbitraryTransactions " +
				"JOIN Transactions USING (signature) " +
				"WHERE lower_case_name = ? AND service = ? ");
		List<Object> bindParams = new ArrayList<>();
		bindParams.add(name.toLowerCase(Locale.ROOT));
		bindParams.add(service.value);
		if (identifier == null) {
			sql.append("AND identifier IS NULL ");
		} else {
			sql.append("AND identifier = ? ");
			bindParams.add(identifier);
		}
		sql.append("AND ArbitraryTransactions.created_when >= ? ORDER BY ArbitraryTransactions.created_when ASC");
		bindParams.add(since);
		List<ArbitraryTransactionData> arbitraryTransactionData = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return null;

			do {
				//TransactionType type = TransactionType.valueOf(resultSet.getInt(1));

				byte[] reference = resultSet.getBytes(2);
				byte[] signature = resultSet.getBytes(3);
				byte[] creatorPublicKey = resultSet.getBytes(4);
				long timestamp = resultSet.getLong(5);

				Long fee = resultSet.getLong(6);
				if (fee == 0 && resultSet.wasNull())
					fee = null;

				int txGroupId = resultSet.getInt(7);

				Integer blockHeight = resultSet.getInt(8);
				if (blockHeight == 0 && resultSet.wasNull())
					blockHeight = null;

				ApprovalStatus approvalStatus = ApprovalStatus.valueOf(resultSet.getInt(9));
				Integer approvalHeight = resultSet.getInt(10);
				if (approvalHeight == 0 && resultSet.wasNull())
					approvalHeight = null;

				BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, creatorPublicKey, fee, approvalStatus, blockHeight, approvalHeight, signature);

				int version = resultSet.getInt(11);
				int nonce = resultSet.getInt(12);
				int serviceInt = resultSet.getInt(13);
				int size = resultSet.getInt(14);
				boolean isDataRaw = resultSet.getBoolean(15); // NOT NULL, so no null to false
				DataType dataType = isDataRaw ? DataType.RAW_DATA : DataType.DATA_HASH;
				byte[] data = resultSet.getBytes(16);
				byte[] metadataHash = resultSet.getBytes(17);
				String nameResult = resultSet.getString(18);
				String identifierResult = resultSet.getString(19);
				Method method = Method.valueOf(resultSet.getInt(20));
				byte[] secret = resultSet.getBytes(21);
				Compression compression = Compression.valueOf(resultSet.getInt(22));
				// FUTURE: get payments from signature if needed. Avoiding for now to reduce database calls.

				ArbitraryTransactionData transactionData = new ArbitraryTransactionData(baseTransactionData,
						version, serviceInt, nonce, size, nameResult, identifierResult, method, secret,
						compression, data, dataType, metadataHash, null);

				arbitraryTransactionData.add(transactionData);
			} while (resultSet.next());

			return arbitraryTransactionData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transactions from repository", e);
		}
	}

	@Override
	public List<ArbitraryTransactionData> getLatestArbitraryTransactions() throws DataException {
		return getLatestArbitraryTransactions(null);
	}

	static String latestTransactionSignaturesSql(int limit) {
		return "SELECT signature FROM ArbitraryTransactions " +
				"WHERE name IS NOT NULL ORDER BY created_when DESC LIMIT " + limit + " USING INDEX";
	}

	@Override
	public List<ArbitraryTransactionData> getLatestArbitraryTransactions(Integer limit) throws DataException {
		// First select only the newest N signatures, then hydrate those transactions.
		// USING INDEX is HSQLDB's slicing hint: prefer the timestamp ordering index
		// over the name index, which otherwise scans/sorts all named transactions.
		// Full-history callers should prefer a signature snapshot and bounded hydration.
		Object[] bindParams = new Object[0];
		String latestFilter = "name IS NOT NULL";
		if (limit != null) {
			List<byte[]> signatures = new ArrayList<>(limit);
			String idSql = latestTransactionSignaturesSql(limit);
			try (ResultSet idResultSet = this.repository.checkedExecute(idSql)) {
				if (idResultSet == null)
					return new ArrayList<>(0);
				do {
					signatures.add(idResultSet.getBytes(1));
				} while (idResultSet.next());
			} catch (SQLException e) {
				throw new DataException("Unable to fetch latest arbitrary transaction signatures", e);
			}

			// Hydrate exactly those signatures. Order is re-applied by the ORDER BY below.
			// Qualify the column: bare "signature" makes the planner full-scan ArbitraryTransactions;
			// "ArbitraryTransactions.signature" lets it PK-seek both tables.
			latestFilter = "ArbitraryTransactions.signature IN (" + String.join(", ", Collections.nCopies(signatures.size(), "?")) + ")";
			bindParams = signatures.toArray();
		}

		String sql = ARBITRARY_TRANSACTION_SELECT + "WHERE " + latestFilter + " " +
				"ORDER BY ArbitraryTransactions.created_when DESC";
		List<ArbitraryTransactionData> arbitraryTransactionData = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql, bindParams)) {
			if (resultSet == null)
				return new ArrayList<>(0);

			do {
				arbitraryTransactionData.add(readArbitraryTransaction(resultSet));
			} while (resultSet.next());

			return arbitraryTransactionData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transactions from repository", e);
		} catch (Exception e) {
			LOGGER.error(e.getMessage(), e);
			return new ArrayList<>(0);
		}
	}

	@Override
	public List<byte[]> getArbitraryTransactionSignatures() throws DataException {
		String sql = "SELECT signature FROM ArbitraryTransactions " +
				"WHERE name IS NOT NULL ORDER BY created_when DESC";
		List<byte[]> signatures = new ArrayList<>();
		try (ResultSet resultSet = this.repository.checkedExecute(sql)) {
			if (resultSet != null) {
				do {
					signatures.add(resultSet.getBytes(1));
				} while (resultSet.next());
			}
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transaction signatures", e);
		}
		return signatures;
	}

	@Override
	public List<ArbitraryTransactionData> getArbitraryTransactionsBySignatures(List<byte[]> signatures) throws DataException {
		List<ArbitraryTransactionData> results = new ArrayList<>();
		if (signatures == null || signatures.isEmpty())
			return results;

		Map<ByteArray, ArbitraryTransactionData> bySignature = new LinkedHashMap<>();
		for (byte[] signature : signatures) {
			if (signature != null && signature.length > 0)
				bySignature.put(ByteArray.wrap(signature), null);
		}

		List<ByteArray> uniqueSignatures = new ArrayList<>(bySignature.keySet());
		for (int offset = 0; offset < uniqueSignatures.size(); offset += SIGNATURE_BATCH_SIZE) {
			List<ByteArray> batch = uniqueSignatures.subList(offset, Math.min(offset + SIGNATURE_BATCH_SIZE, uniqueSignatures.size()));
			Object[] bindParams = batch.stream().map(signature -> signature.value).toArray();
			// Qualifying signature lets HSQLDB seek both primary keys instead of scanning ArbitraryTransactions.
			String sql = ARBITRARY_TRANSACTION_SELECT + "WHERE ArbitraryTransactions.signature IN (" +
					String.join(", ", Collections.nCopies(batch.size(), "?")) + ")";
			try (ResultSet resultSet = this.repository.checkedExecute(sql, bindParams)) {
				if (resultSet != null) {
					do {
						ArbitraryTransactionData transaction = readArbitraryTransaction(resultSet);
						bySignature.put(ByteArray.wrap(transaction.getSignature()), transaction);
					} while (resultSet.next());
				}
			} catch (SQLException e) {
				throw new DataException("Unable to fetch arbitrary transactions by signature", e);
			}
		}

		// SQL IN does not preserve order. Restore the snapshot order, including equal-timestamp rows.
		for (byte[] signature : signatures) {
			if (signature == null || signature.length == 0)
				continue;
			ArbitraryTransactionData transaction = bySignature.get(ByteArray.wrap(signature));
			if (transaction != null)
				results.add(transaction);
		}
		return results;
	}

	private static ArbitraryTransactionData readArbitraryTransaction(ResultSet resultSet) throws SQLException {
		byte[] reference = resultSet.getBytes(2);
		byte[] signature = resultSet.getBytes(3);
		byte[] creatorPublicKey = resultSet.getBytes(4);
		long timestamp = resultSet.getLong(5);

		Long fee = resultSet.getLong(6);
		if (fee == 0 && resultSet.wasNull())
			fee = null;

		int txGroupId = resultSet.getInt(7);

		Integer blockHeight = resultSet.getInt(8);
		if (blockHeight == 0 && resultSet.wasNull())
			blockHeight = null;

		ApprovalStatus approvalStatus = ApprovalStatus.valueOf(resultSet.getInt(9));
		Integer approvalHeight = resultSet.getInt(10);
		if (approvalHeight == 0 && resultSet.wasNull())
			approvalHeight = null;

		BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, creatorPublicKey, fee, approvalStatus, blockHeight, approvalHeight, signature);

		int version = resultSet.getInt(11);
		int nonce = resultSet.getInt(12);
		int serviceInt = resultSet.getInt(13);
		int size = resultSet.getInt(14);
		boolean isDataRaw = resultSet.getBoolean(15); // NOT NULL, so no null to false
		DataType dataType = isDataRaw ? DataType.RAW_DATA : DataType.DATA_HASH;
		byte[] data = resultSet.getBytes(16);
		byte[] metadataHash = resultSet.getBytes(17);
		String nameResult = resultSet.getString(18);
		String identifierResult = resultSet.getString(19);
		Method method = Method.valueOf(resultSet.getInt(20));
		byte[] secret = resultSet.getBytes(21);
		Compression compression = Compression.valueOf(resultSet.getInt(22));
		// FUTURE: get payments from signature if needed. Avoiding for now to reduce database calls.

		return new ArbitraryTransactionData(baseTransactionData,
				version, serviceInt, nonce, size, nameResult, identifierResult, method, secret,
				compression, data, dataType, metadataHash, null);
	}

	@Override
	public List<ArbitraryTransactionDataHashWrapper> getArbitraryTransactionSignaturesLite() throws DataException {
		String sql = "SELECT signature, service, name, identifier, metadata_hash, created_when " +
				"FROM ArbitraryTransactions " +
				"WHERE name IS NOT NULL " +
				"ORDER BY created_when DESC";

		List<ArbitraryTransactionDataHashWrapper> results = new ArrayList<>();
		try (ResultSet resultSet = this.repository.checkedExecute(sql)) {
			if (resultSet == null)
				return results;

			do {
				byte[] signature = resultSet.getBytes(1);
				int service = resultSet.getInt(2);
				String name = resultSet.getString(3);
				String identifier = resultSet.getString(4);
				byte[] metadataHash = resultSet.getBytes(5);
				long timestamp = resultSet.getLong(6);
				results.add(new ArbitraryTransactionDataHashWrapper(signature, service, name, identifier, metadataHash, timestamp));
			} while (resultSet.next());
		} catch (SQLException e) {
			throw new DataException("Unable to fetch lightweight arbitrary transaction signatures", e);
		}
		return results;
	}

	@Override
	public List<ArbitraryTransactionDataHashWrapper> getLatestArbitraryMetadataCandidates(int limit) throws DataException {
		List<ArbitraryTransactionDataHashWrapper> results = new ArrayList<>();
		if (limit <= 0)
			return results;

		StringBuilder sql = new StringBuilder("SELECT signature, service, name, identifier, metadata_hash, created_when " +
				"FROM ArbitraryTransactions WHERE name IS NOT NULL ORDER BY created_when DESC");
		HSQLDBRepository.limitOffsetSql(sql, limit, null);
		// The name predicate otherwise takes precedence and HSQLDB uses ArbitraryNameCreatedIndex,
		// materializing and sorting every named row. This HSQLDB hint makes LIMIT walk the
		// chronological index and stop as soon as it has found the requested named rows.
		sql.append(" USING INDEX");

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString())) {
			if (resultSet == null)
				return results;

			do {
				results.add(new ArbitraryTransactionDataHashWrapper(resultSet.getBytes(1), resultSet.getInt(2),
						resultSet.getString(3), resultSet.getString(4), resultSet.getBytes(5), resultSet.getLong(6)));
			} while (resultSet.next());

			return results;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch latest arbitrary metadata candidates", e);
		}
	}

	@Override
	public List<ArbitraryTransactionData> getLatestArbitraryTransactionsByName( String name ) throws DataException {
		// Mirroring membership is case-insensitive. Resolve the registered spelling
		// before the indexed name query, without merging lookalike names.
		if (name != null) {
			var registered = repository.getNameRepository().fromReducedName(org.qortal.utils.Unicode.sanitize(name));
			if (registered != null && name.equalsIgnoreCase(registered.getName()))
				name = registered.getName();
		}
		String sql = "SELECT type, reference, signature, creator, Transactions.created_when, fee, " +
				"tx_group_id, block_height, approval_status, approval_height, " +
				"version, nonce, service, size, is_data_raw, data, metadata_hash, " +
				"name, identifier, update_method, secret, compression FROM ArbitraryTransactions " +
				"JOIN Transactions USING (signature) " +
				"WHERE name = ? " +
				"ORDER BY ArbitraryTransactions.created_when DESC, signature DESC";
		List<ArbitraryTransactionData> arbitraryTransactionData = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql, name)) {
			if (resultSet == null)
				return new ArrayList<>(0);

			do {
				byte[] reference = resultSet.getBytes(2);
				byte[] signature = resultSet.getBytes(3);
				byte[] creatorPublicKey = resultSet.getBytes(4);
				long timestamp = resultSet.getLong(5);

				Long fee = resultSet.getLong(6);
				if (fee == 0 && resultSet.wasNull())
					fee = null;

				int txGroupId = resultSet.getInt(7);

				Integer blockHeight = resultSet.getInt(8);
				if (blockHeight == 0 && resultSet.wasNull())
					blockHeight = null;

				ApprovalStatus approvalStatus = ApprovalStatus.valueOf(resultSet.getInt(9));
				Integer approvalHeight = resultSet.getInt(10);
				if (approvalHeight == 0 && resultSet.wasNull())
					approvalHeight = null;

				BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, creatorPublicKey, fee, approvalStatus, blockHeight, approvalHeight, signature);

				int version = resultSet.getInt(11);
				int nonce = resultSet.getInt(12);
				int serviceInt = resultSet.getInt(13);
				int size = resultSet.getInt(14);
				boolean isDataRaw = resultSet.getBoolean(15); // NOT NULL, so no null to false
				DataType dataType = isDataRaw ? DataType.RAW_DATA : DataType.DATA_HASH;
				byte[] data = resultSet.getBytes(16);
				byte[] metadataHash = resultSet.getBytes(17);
				String nameResult = resultSet.getString(18);
				String identifierResult = resultSet.getString(19);
				Method method = Method.valueOf(resultSet.getInt(20));
				byte[] secret = resultSet.getBytes(21);
				Compression compression = Compression.valueOf(resultSet.getInt(22));
				// FUTURE: get payments from signature if needed. Avoiding for now to reduce database calls.

				ArbitraryTransactionData transactionData = new ArbitraryTransactionData(baseTransactionData,
						version, serviceInt, nonce, size, nameResult, identifierResult, method, secret,
						compression, data, dataType, metadataHash, null);

				arbitraryTransactionData.add(transactionData);
			} while (resultSet.next());

			return arbitraryTransactionData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transactions from repository", e);
		} catch (Exception e) {
			throw new DataException("Cannot read mirroring history", e);
		}
	}

	private ArbitraryTransactionData getSingleTransaction(String name, Service service, Method method, String identifier, boolean firstNotLast) throws DataException {
		if (name == null || service == null) {
			// Required fields
			return null;
		}

		StringBuilder sql = new StringBuilder(1024);
		List<Object> bindParams = new ArrayList<>();

		sql.append("SELECT type, reference, signature, creator, Transactions.created_when, fee, " +
				"tx_group_id, block_height, approval_status, approval_height, " +
				"version, nonce, service, size, is_data_raw, data, metadata_hash, " +
				"name, identifier, update_method, secret, compression FROM ArbitraryTransactions " +
				"JOIN Transactions USING (signature) " +
				"WHERE lower_case_name = ? AND service = ? ");
		bindParams.add(name.toLowerCase(Locale.ROOT));
		bindParams.add(service.value);
		if (identifier == null) {
			sql.append("AND identifier IS NULL");
		} else {
			sql.append("AND identifier = ?");
			bindParams.add(identifier);
		}

		if (method != null) {
			sql.append(" AND update_method = ");
			sql.append(method.value);
		}

		sql.append(" ORDER BY ArbitraryTransactions.created_when");

		if (firstNotLast) {
			sql.append(" ASC");
		}
		else {
			sql.append(" DESC");
		}

		sql.append(" LIMIT 1");

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return null;

			//TransactionType type = TransactionType.valueOf(resultSet.getInt(1));

			byte[] reference = resultSet.getBytes(2);
			byte[] signature = resultSet.getBytes(3);
			byte[] creatorPublicKey = resultSet.getBytes(4);
			long timestamp = resultSet.getLong(5);

			Long fee = resultSet.getLong(6);
			if (fee == 0 && resultSet.wasNull())
				fee = null;

			int txGroupId = resultSet.getInt(7);

			Integer blockHeight = resultSet.getInt(8);
			if (blockHeight == 0 && resultSet.wasNull())
				blockHeight = null;

			ApprovalStatus approvalStatus = ApprovalStatus.valueOf(resultSet.getInt(9));
			Integer approvalHeight = resultSet.getInt(10);
			if (approvalHeight == 0 && resultSet.wasNull())
				approvalHeight = null;

			BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, creatorPublicKey, fee, approvalStatus, blockHeight, approvalHeight, signature);

			int version = resultSet.getInt(11);
			int nonce = resultSet.getInt(12);
			int serviceInt = resultSet.getInt(13);
			int size = resultSet.getInt(14);
			boolean isDataRaw = resultSet.getBoolean(15); // NOT NULL, so no null to false
			DataType dataType = isDataRaw ? DataType.RAW_DATA : DataType.DATA_HASH;
			byte[] data = resultSet.getBytes(16);
			byte[] metadataHash = resultSet.getBytes(17);
			String nameResult = resultSet.getString(18);
			String identifierResult = resultSet.getString(19);
			Method methodResult = Method.valueOf(resultSet.getInt(20));
			byte[] secret = resultSet.getBytes(21);
			Compression compression = Compression.valueOf(resultSet.getInt(22));
			// FUTURE: get payments from signature if needed. Avoiding for now to reduce database calls.

			ArbitraryTransactionData transactionData = new ArbitraryTransactionData(baseTransactionData,
					version, serviceInt, nonce, size, nameResult, identifierResult, methodResult, secret,
					compression, data, dataType, metadataHash, null);

			return transactionData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transactions from repository", e);
		}
	}

	@Override
	public ArbitraryTransactionData getSingleTransactionBySignature(byte[] signature) throws DataException {
		StringBuilder sql = new StringBuilder(1024);

		sql.append("SELECT type, reference, signature, creator, tx.created_when, fee, " +
				"tx_group_id, block_height, approval_status, approval_height, " +
				"version, nonce, service, size, is_data_raw, data, metadata_hash, " +
				"name, identifier, update_method, secret, compression FROM ArbitraryTransactions atx " +
				"JOIN Transactions tx USING (signature) " +
				"WHERE atx.signature = ? AND tx.signature = ? LIMIT 1");

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), signature, signature)) {
			if (resultSet == null)
				return null;

			byte[] reference = resultSet.getBytes(2);
			byte[] creatorPublicKey = resultSet.getBytes(4);
			long timestamp = resultSet.getLong(5);

			Long fee = resultSet.getLong(6);
			if (fee == 0 && resultSet.wasNull())
				fee = null;

			int txGroupId = resultSet.getInt(7);

			Integer blockHeight = resultSet.getInt(8);
			if (blockHeight == 0 && resultSet.wasNull())
				blockHeight = null;

			ApprovalStatus approvalStatus = ApprovalStatus.valueOf(resultSet.getInt(9));
			Integer approvalHeight = resultSet.getInt(10);
			if (approvalHeight == 0 && resultSet.wasNull())
				approvalHeight = null;

			BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, creatorPublicKey, fee, approvalStatus, blockHeight, approvalHeight, signature);

			int version = resultSet.getInt(11);
			int nonce = resultSet.getInt(12);
			int serviceInt = resultSet.getInt(13);
			int size = resultSet.getInt(14);
			boolean isDataRaw = resultSet.getBoolean(15); // NOT NULL, so no null to false
			DataType dataType = isDataRaw ? DataType.RAW_DATA : DataType.DATA_HASH;
			byte[] data = resultSet.getBytes(16);
			byte[] metadataHash = resultSet.getBytes(17);
			String nameResult = resultSet.getString(18);
			String identifierResult = resultSet.getString(19);
			Method methodResult = Method.valueOf(resultSet.getInt(20));
			byte[] secret = resultSet.getBytes(21);
			Compression compression = Compression.valueOf(resultSet.getInt(22));
			// TODO: get payments from signature if needed. Avoiding for now to reduce database calls.

			ArbitraryTransactionData transactionData = new ArbitraryTransactionData(baseTransactionData,
					version, serviceInt, nonce, size, nameResult, identifierResult, methodResult, secret,
					compression, data, dataType, metadataHash, null);

			return transactionData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transactions from repository", e);
		}
	}

	@Override
	public ArbitraryTransactionData getInitialTransaction(String name, Service service, Method method, String identifier) throws DataException {
		return this.getSingleTransaction(name, service, method, identifier, true);
	}

	@Override
	public ArbitraryTransactionData getLatestTransaction(String name, Service service, Method method, String identifier) throws DataException {
		return this.getSingleTransaction(name, service, method, identifier, false);
	}

	@Override
	public boolean isOldestNamedResourceMissingFromCache() throws DataException {
		// Use the timestamp index to stop at the first named transaction. Only read resource keys at that timestamp.
		String sql = "SELECT DISTINCT service, name, identifier FROM ArbitraryTransactions "
				+ "WHERE name IS NOT NULL AND created_when = (SELECT created_when FROM ArbitraryTransactions "
				+ "WHERE name IS NOT NULL ORDER BY created_when LIMIT 1 USING INDEX)";

		try (ResultSet rows = this.repository.checkedExecute(sql)) {
			if (rows == null)
				return false;

			Boolean firstMissing = null;
			do {
				Service service = Service.valueOf(rows.getInt(1));
				String name = rows.getString(2);
				String identifier = rows.getString(3);
				// Let the transaction decoder handle historical values that need its original interpretation.
				if (service == null || (identifier != null && identifier.isEmpty()))
					return isLegacyOldestNamedResourceMissing();

				boolean missing = getArbitraryResource(service, name, identifier) == null;
				if (firstMissing != null && firstMissing != missing)
					// The original query orders by timestamp alone. Preserve its choice when the tie matters.
					return isLegacyOldestNamedResourceMissing();

				firstMissing = missing;
			} while (rows.next());

			return firstMissing;
		} catch (SQLException e) {
			throw new DataException("Unable to check the oldest named arbitrary resource", e);
		}
	}

	private boolean isLegacyOldestNamedResourceMissing() throws DataException {
		List<ArbitraryTransactionData> transactions = getArbitraryTransactions(true, 1, 0, false);
		if (transactions == null || transactions.isEmpty())
			return false;

		ArbitraryTransactionData oldest = transactions.get(0);
		return getArbitraryResource(oldest.getService(), oldest.getName(), oldest.getIdentifier()) == null;
	}

	public List<ArbitraryTransactionData> getArbitraryTransactions(boolean requireName, Integer limit, Integer offset, Boolean reverse) throws DataException {
		StringBuilder sql = new StringBuilder(512);
		sql.append("SELECT type, reference, signature, creator, Transactions.created_when, fee, " +
			"tx_group_id, block_height, approval_status, approval_height, " +
			"version, nonce, service, size, is_data_raw, data, metadata_hash, " +
			"name, identifier, update_method, secret, compression FROM ArbitraryTransactions " +
			"JOIN Transactions USING (signature)");

		if (requireName) {
			sql.append(" WHERE name IS NOT NULL");
		}

		sql.append(" ORDER BY ArbitraryTransactions.created_when");

		if (reverse != null && reverse) {
			sql.append(" DESC");
		}

		HSQLDBRepository.limitOffsetSql(sql, limit, offset);

		List<ArbitraryTransactionData> arbitraryTransactionData = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString())) {
			if (resultSet == null)
				return null;

			do {
				//TransactionType type = TransactionType.valueOf(resultSet.getInt(1));

				byte[] reference = resultSet.getBytes(2);
				byte[] signature = resultSet.getBytes(3);
				byte[] creatorPublicKey = resultSet.getBytes(4);
				long timestamp = resultSet.getLong(5);

				Long fee = resultSet.getLong(6);
				if (fee == 0 && resultSet.wasNull())
					fee = null;

				int txGroupId = resultSet.getInt(7);

				Integer blockHeight = resultSet.getInt(8);
				if (blockHeight == 0 && resultSet.wasNull())
					blockHeight = null;

				ApprovalStatus approvalStatus = ApprovalStatus.valueOf(resultSet.getInt(9));
				Integer approvalHeight = resultSet.getInt(10);
				if (approvalHeight == 0 && resultSet.wasNull())
					approvalHeight = null;

				BaseTransactionData baseTransactionData = new BaseTransactionData(timestamp, txGroupId, reference, creatorPublicKey, fee, approvalStatus, blockHeight, approvalHeight, signature);

				int version = resultSet.getInt(11);
				int nonce = resultSet.getInt(12);
				int serviceInt = resultSet.getInt(13);
				int size = resultSet.getInt(14);
				boolean isDataRaw = resultSet.getBoolean(15); // NOT NULL, so no null to false
				DataType dataType = isDataRaw ? DataType.RAW_DATA : DataType.DATA_HASH;
				byte[] data = resultSet.getBytes(16);
				byte[] metadataHash = resultSet.getBytes(17);
				String nameResult = resultSet.getString(18);
				String identifierResult = resultSet.getString(19);
				Method method = Method.valueOf(resultSet.getInt(20));
				byte[] secret = resultSet.getBytes(21);
				Compression compression = Compression.valueOf(resultSet.getInt(22));
				// FUTURE: get payments from signature if needed. Avoiding for now to reduce database calls.

				ArbitraryTransactionData transactionData = new ArbitraryTransactionData(baseTransactionData,
						version, serviceInt, nonce, size, nameResult, identifierResult, method, secret,
						compression, data, dataType, metadataHash, null);

				arbitraryTransactionData.add(transactionData);
			} while (resultSet.next());

			return arbitraryTransactionData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary transactions from repository", e);
		}
	}

	@Override
	public void markResourceDirty(ArbitraryTransactionData transactionData, int flags) throws DataException {
		if (transactionData == null || transactionData.getName() == null || transactionData.getService() == null || flags == 0)
			return;

		String identifier = transactionData.getIdentifier() != null ? transactionData.getIdentifier() : "default";
		String lowerCaseName = transactionData.getName().toLowerCase(Locale.ROOT);
		long now = System.currentTimeMillis();
		String sql = "INSERT INTO ArbitraryResourceDirty " +
				"(service, lower_case_name, name, identifier, flags, triggering_signature, revision, retry_count, next_attempt, updated_when) " +
				"VALUES (?, ?, ?, ?, ?, ?, 1, 0, ?, ?) ON DUPLICATE KEY UPDATE " +
				"name = ?, flags = flags + ? - BITAND(flags, ?), triggering_signature = ?, " +
				"revision = revision + 1, retry_count = 0, next_attempt = ?, updated_when = ?";

		try {
			this.repository.executeCheckedUpdate(sql, transactionData.getService().value, lowerCaseName,
					transactionData.getName(), identifier, flags, transactionData.getSignature(), now, now,
					transactionData.getName(), flags, flags, transactionData.getSignature(), now, now);
		} catch (SQLException e) {
			throw new DataException("Unable to mark arbitrary resource cache entry dirty", e);
		}
	}

	@Override
	public List<ArbitraryResourceDirtyData> getDirtyResources(int limit, long now) throws DataException {
		StringBuilder sql = new StringBuilder("SELECT service, name, identifier, flags, triggering_signature, revision, retry_count " +
				"FROM ArbitraryResourceDirty WHERE next_attempt <= ? ORDER BY next_attempt, updated_when");
		HSQLDBRepository.limitOffsetSql(sql, limit, null);
		List<ArbitraryResourceDirtyData> results = new ArrayList<>();
		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), now)) {
			if (resultSet == null)
				return results;
			do {
				results.add(new ArbitraryResourceDirtyData(Service.valueOf(resultSet.getInt(1)),
						resultSet.getString(2), resultSet.getString(3), resultSet.getInt(4),
						resultSet.getBytes(5), resultSet.getLong(6), resultSet.getInt(7)));
			} while (resultSet.next());
			return results;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch dirty arbitrary resources", e);
		}
	}

	@Override
	public void clearDirtyResource(ArbitraryResourceDirtyData dirtyData) throws DataException {
		try {
			this.repository.delete("ArbitraryResourceDirty",
					"service = ? AND lower_case_name = ? AND identifier = ? AND revision = ?",
					dirtyData.getService().value, dirtyData.getName().toLowerCase(Locale.ROOT),
					dirtyData.getIdentifier(), dirtyData.getRevision());
		} catch (SQLException e) {
			throw new DataException("Unable to acknowledge dirty arbitrary resource", e);
		}
	}

	@Override
	public void deferDirtyResource(ArbitraryResourceDirtyData dirtyData, long nextAttempt) throws DataException {
		String sql = "UPDATE ArbitraryResourceDirty SET retry_count = retry_count + 1, next_attempt = ? " +
				"WHERE service = ? AND lower_case_name = ? AND identifier = ? AND revision = ?";
		try {
			this.repository.executeCheckedUpdate(sql, nextAttempt, dirtyData.getService().value,
					dirtyData.getName().toLowerCase(Locale.ROOT), dirtyData.getIdentifier(), dirtyData.getRevision());
		} catch (SQLException e) {
			throw new DataException("Unable to defer dirty arbitrary resource", e);
		}
	}

	@Override
	public void sanitizeDirtyResourcesForBootstrap() throws DataException {
		try {
			// HEAD_DIRTY is generated by chain processing and must survive until the
			// materialized resource cache catches up. Every other flag represents
			// work derived from the originating node's local QDN files.
			this.repository.delete("ArbitraryResourceDirty", "BITAND(flags, ?) = 0",
					ArbitraryResourceDirtyData.HEAD_DIRTY);
			this.repository.executeCheckedUpdate("UPDATE ArbitraryResourceDirty SET " +
					"flags = ?, triggering_signature = NULL, retry_count = 0, next_attempt = 0, updated_when = 0",
					ArbitraryResourceDirtyData.HEAD_DIRTY);
		} catch (SQLException e) {
			throw new DataException("Unable to sanitize dirty arbitrary resources for bootstrap", e);
		}
	}


	// Resource related

	@Override
	public ArbitraryResourceData getArbitraryResource(Service service, String name, String identifier) throws DataException {
		StringBuilder sql = new StringBuilder(512);
		List<Object> bindParams = new ArrayList<>();

		// Name is required
		if (name == null) {
			return null;
		}

		sql.append("SELECT name, service, identifier, size, status, created_when, updated_when, " +
				"title, description, category, tag1, tag2, tag3, tag4, tag5, latest_signature " +
				"FROM ArbitraryResourcesCache " +
				"LEFT JOIN ArbitraryMetadataCache USING (service, name, identifier) " +
				"WHERE ArbitraryResourcesCache.service = ? AND ArbitraryResourcesCache.lower_case_name = ?");

		bindParams.add(service.value);
		bindParams.add(name.toLowerCase(Locale.ROOT));

		if (identifier != null) {
			sql.append(" AND identifier = ?");
			bindParams.add(identifier);
		}
		else {
			sql.append(" AND (identifier IS NULL OR identifier = 'default')");
		}

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return null;

			String nameResult = resultSet.getString(1);
			Service serviceResult = Service.valueOf(resultSet.getInt(2));
			String identifierResult = resultSet.getString(3);
			Integer sizeResult = resultSet.getInt(4);
			Integer status = resultSet.getInt(5);
			Long created = resultSet.getLong(6);
			Long updated = resultSet.getLong(7);

			// Optional metadata fields
			String title = resultSet.getString(8);
			String description = resultSet.getString(9);
			String category = resultSet.getString(10);
			String tag1 = resultSet.getString(11);
			String tag2 = resultSet.getString(12);
			String tag3 = resultSet.getString(13);
			String tag4 = resultSet.getString(14);
			String tag5 = resultSet.getString(15);

			byte[] latestSignature = resultSet.getBytes(16);

			// Map the stored "default" identifier back to null, through the single shared mapping so
			// every read path agrees with every write path about what the default resource is.
			identifierResult = ArbitraryResourceCache.fromStoredIdentifier(identifierResult);

			ArbitraryResourceData arbitraryResourceData = new ArbitraryResourceData();
			arbitraryResourceData.name = nameResult;
			arbitraryResourceData.service = serviceResult;
			arbitraryResourceData.identifier = identifierResult;
			arbitraryResourceData.size = sizeResult;
			arbitraryResourceData.setStatus(ArbitraryResourceStatus.Status.valueOf(status));
			arbitraryResourceData.created = created;
			arbitraryResourceData.updated = (updated == 0) ? null : updated;
			arbitraryResourceData.latestSignature = latestSignature;

			ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
			metadata.setTitle(title);
			metadata.setDescription(description);
			metadata.setCategory(Category.uncategorizedValueOf(category));

			List<String> tags = new ArrayList<>();
			if (tag1 != null) tags.add(tag1);
			if (tag2 != null) tags.add(tag2);
			if (tag3 != null) tags.add(tag3);
			if (tag4 != null) tags.add(tag4);
			if (tag5 != null) tags.add(tag5);
			metadata.setTags(!tags.isEmpty() ? tags : null);

			if (metadata.hasMetadata()) {
				arbitraryResourceData.metadata = metadata;
			}

			return arbitraryResourceData;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary resource from repository", e);
		}
	}

	@Override
	public byte[] getLatestSignature(Service service, String name, String identifier) throws DataException {
		StringBuilder sql = new StringBuilder(512);
		List<Object> bindParams = new ArrayList<>();

		// Name is required
		if (name == null) {
			return null;
		}

		sql.append("SELECT latest_signature " +
				"FROM ArbitraryResourcesCache " +
				"WHERE lower_case_name = ? AND service = ? " +
				"AND identifier = ?");

		bindParams.add(name.toLowerCase());
		bindParams.add(service.value);
		bindParams.add(ArbitraryResourceCache.toStoredIdentifier(identifier));

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet != null) {
				byte[] latestSignature = resultSet.getBytes(1);
				if (latestSignature != null)
					return latestSignature;
			}

		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary resource from repository", e);
		}

		// The materialized cache is intentionally asynchronous. Keep reads correct while a
		// newly committed resource, restart backlog, or retry is waiting for the worker.
		ArbitraryTransactionData latestTransaction = getLatestTransaction(name, service, null, identifier);
		return latestTransaction != null ? latestTransaction.getSignature() : null;
	}

	@Override
	public byte[] getMetadataHashBySignature(byte[] signature) throws DataException {
		String sql = "SELECT metadata_hash FROM ArbitraryTransactions WHERE signature = ?";
		try (ResultSet resultSet = this.repository.checkedExecute(sql, signature)) {
			if (resultSet == null)
				return null;
			return resultSet.getBytes(1);
		} catch (SQLException e) {
			throw new DataException("Unable to fetch metadata hash by signature", e);
		}
	}

	/**
	 * Resolve, in a single indexed anti-join, which cached resources are missing their metadata row.
	 * <p>
	 * The joins are all on primary keys of the cache tables, so this never degrades into the
	 * full-table scan that a per-transaction loop performs.
	 */
	@Override
	public List<ArbitraryResourceRepairCandidate> getResourcesMissingMetadataCacheRow(Integer limit, ArbitraryResourceCursor before) throws DataException {
		StringBuilder sql = new StringBuilder(1024);
		List<Object> bindParams = new ArrayList<>();

		final Long beforeCreated = before == null ? null : before.created;
		final String beforeCursorName = before == null ? null : before.name;
		final String beforeCursorIdentifier = before == null ? null : before.identifier;
		final Integer beforeCursorService = before == null ? null : before.service;

		// The outer relation is bounded to one page *before* the correlated lookup runs. This is the
		// difference between a batch being quick and a batch scanning the entire resource table.
		//
		// HSQLDB materialises a CROSS JOIN LATERAL as a nested loop over its left-hand side, and it
		// does so before applying any outer LIMIT. Written as a flat join, "the newest N resources
		// missing a metadata row" therefore resolves the latest transaction for every row in
		// ArbitraryResourcesCache and only then discards all but N. A thread dump of a live sweep
		// caught it doing exactly that:
		//
		//   IndexAVL$IndexRowIterator.getNextRow
		//   RangeVariable$RangeIteratorMain.findNext
		//   TableDerived.materialiseCorrelated
		//
		// That was tolerable while most rows needed repair, because a batch stopped as soon as it
		// had N hits. Once the backlog is nearly cleared - the normal steady state - almost every
		// page yields no hits at all, so the query degenerates into a full scan per cycle and the
		// sweep stalls near the tail.
		//
		// Paging the resources first inverts that cost. The inner SELECT walks the existing
		// created_when index with keyset pagination and stops after one page, so the correlated
		// lookup only runs for that page.
		//
		// The latest transaction is resolved by (service, lower_case_name, identifier), matching the
		// index added in migration 56. The cache tables store the literal "default" identifier while
		// ArbitraryTransactions stores NULL, so the default lookup is a second lateral subquery on
		// "identifier IS NULL". Using COALESCE on either side would prevent both index probes.
		//
		// Every page row is returned, together with a flag for whether it is repairable, rather than
		// filtering non-repairable rows out. The caller needs an *unfiltered* page to advance its
		// keyset cursor: "no rows returned" must mean "no page left in the table", not "this page
		// happened to contain no repairable rows". With the filter in place, a page of already-clean
		// recent resources looked identical to the end of the backlog and stopped the sweep.
		//
		// a.metadata_hash is selected, not merely filtered on: the caller needs it to locate the
		// metadata file on disk, and returning it here saves one lookup per row in the repair pass.
		//
		// The repairable test is "no row" *or* "a row the read path would discard", not just
		// "no row". HSQLDBCacheUtils.getResources() only attaches metadata when
		// ArbitraryResourceMetadata.hasMetadata() is true, which requires at least one of title,
		// description, tags or category to have content. A row written from a metadata file that
		// parsed but was otherwise empty therefore satisfies "m.service IS NOT NULL" while being
		// invisible in every search. Testing only for a missing row leaves those resources
		// permanently unfixable: they never appear as candidates, so the empty row is never
		// overwritten and the resource never surfaces.
		sql.append("SELECT r.service, r.name, r.identifier, r.created_when, ")
				.append("CASE WHEN r.identifier = 'default' THEN adef.signature ELSE a1.signature END, ")
				.append("CASE WHEN r.identifier = 'default' THEN adef.metadata_hash ELSE a1.metadata_hash END, ")
				.append("CASE WHEN m.service IS NULL THEN 1 ELSE 0 END, ")
				.append("CASE WHEN m.service IS NOT NULL AND (m.title IS NULL AND m.description IS NULL AND m.category IS NULL ")
				.append("AND m.tag1 IS NULL AND m.tag2 IS NULL AND m.tag3 IS NULL ")
				.append("AND m.tag4 IS NULL AND m.tag5 IS NULL) THEN 1 ELSE 0 END, ")
				.append("m.metadata_hash ")
				.append("FROM (SELECT service, name, lower_case_name, identifier, created_when FROM ArbitraryResourcesCache ");

		// Keyset pagination from the composite cursor. Repaired resources drop out of the anti-join
		// by themselves, but a resource whose metadata file is not held locally never becomes
		// repairable - without this bound a caller would keep seeing those rows at the top of every
		// batch and could never reach the rest of the backlog.
		//
		// The comparison is a four-part tuple compare, not just created_when. created_when is the
		// transaction timestamp, so every resource published in one transaction/second shares it,
		// and the same name/identifier can exist under more than one service:
		//
		//   created_when <  ?                             skips every row tied at the page boundary
		//   created_when <= ?                             re-reads a whole tie group forever
		//   (created_when, name, identifier, service)     steps over every row exactly once
		//
		// HSQLDB supports row-value comparison, so the tuple form needs no expansion. The resource
		// table stores "default" for the default identifier, so no COALESCE is needed on its side.
		// The CASTs are not cosmetic. HSQLDB rejects a row-value comparison against untyped
		// parameters outright ("data type cast needed for parameter or null literal"), so without
		// them this query fails to compile at runtime rather than merely running slowly.
		if (beforeCreated != null) {
			int cursorService = beforeCursorService == null ? Short.MAX_VALUE
					: Math.min(beforeCursorService, Short.MAX_VALUE);
			// The leading bound keeps the plan on the (created_when, name, identifier, service)
			// index; the tuple comparison then steps over ties at the page boundary without
			// skipping or repeating rows.
			sql.append("WHERE created_when <= CAST(? AS BIGINT) ")
					.append("AND (created_when, name, identifier, service) ")
					.append("< (CAST(? AS BIGINT), CAST(? AS VARCHAR(64)), CAST(? AS VARCHAR(64)), CAST(? AS SMALLINT)) ");
			bindParams.add(beforeCreated);
			bindParams.add(beforeCreated);
			bindParams.add(beforeCursorName);
			bindParams.add(ArbitraryResourceCache.toStoredIdentifier(beforeCursorIdentifier));
			bindParams.add(cursorService);
		}

		// Descending so HSQLDB can walk the existing created_when index instead of sorting the
		// whole resource table. Ascending would force a full scan-and-sort here.
		sql.append("ORDER BY created_when DESC, name DESC, identifier DESC, service DESC ");

		// No offset: this is a forward-only keyset walk.
		HSQLDBRepository.limitOffsetSql(sql, limit, null);

		// LEFT JOIN, not CROSS JOIN: a page row must survive even when it has no latest transaction
		// (for example an expired resource), because the caller still needs it to advance the cursor.
		sql.append(") r ")
				.append("LEFT JOIN LATERAL (SELECT a.signature, a.metadata_hash FROM ArbitraryTransactions a ")
				.append("WHERE a.service = r.service AND a.lower_case_name = r.lower_case_name ")
				.append("AND a.identifier = r.identifier ")
				.append("ORDER BY a.created_when DESC LIMIT 1) a1 ON 1 = 1 ")
				.append("LEFT JOIN LATERAL (SELECT a.signature, a.metadata_hash FROM ArbitraryTransactions a ")
				.append("WHERE a.service = r.service AND a.lower_case_name = r.lower_case_name ")
				.append("AND a.identifier IS NULL ")
				.append("ORDER BY a.created_when DESC LIMIT 1) adef ON 1 = 1 ")
				.append("LEFT JOIN ArbitraryMetadataCache m ")
				.append("ON m.service = r.service AND m.name = r.name AND m.identifier = r.identifier ");

		// Only resources whose latest transaction advertises a metadata hash can have a metadata row,
		// and only the latest transaction's hash is authoritative for the cache. That is a property
		// of the row, not a reason to drop it, so it is reported rather than filtered here; the
		// caller decides what to repair and always advances past the whole page.
		sql.append("ORDER BY r.created_when DESC, r.name DESC, r.identifier DESC, r.service DESC");

		List<ArbitraryResourceRepairCandidate> results = new ArrayList<>();
		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return results;

			do {
				Service service = Service.valueOf(resultSet.getInt(1));
				if (service == null)
					continue;

				String name = resultSet.getString(2);
				String identifier = resultSet.getString(3);

				ArbitraryResourceData resource = new ArbitraryResourceData(service, name,
						ArbitraryResourceCache.fromStoredIdentifier(identifier));
				resource.created = resultSet.getLong(4);
				resource.latestSignature = resultSet.getBytes(5);

				// The hash and the repairability flag are query bookkeeping, not properties of the
				// resource, so they live on the candidate wrapper rather than on the resource. The
				// resource type is serialised straight to the API; keeping this state beside it
				// instead of on it is what stops internal fields reaching the search response.
				final byte[] latestMetadataHash = resultSet.getBytes(6);
				final boolean missingMetadataRow = resultSet.getInt(7) == 1;
				final boolean emptyMetadataRow = resultSet.getInt(8) == 1;
				final byte[] storedMetadataHash = resultSet.getBytes(9);

				// A row needs repair when there is no row, when the existing row is empty, or when
				// it was built from a different metadata hash than the latest transaction. A row
				// is removable when the latest transaction advertises no metadata hash (metadata
				// was withdrawn) and an old row still exists.
				final boolean needsRepair = latestMetadataHash != null
						&& (missingMetadataRow
								|| emptyMetadataRow
								|| storedMetadataHash == null
								|| !Arrays.equals(storedMetadataHash, latestMetadataHash));
				final boolean needsRemoval = latestMetadataHash == null
						&& resource.latestSignature != null
						&& !missingMetadataRow;

				results.add(new ArbitraryResourceRepairCandidate(resource, latestMetadataHash, needsRepair, needsRemoval));
			} while (resultSet.next());

			return results;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch resources missing metadata cache rows", e);
		}
	}

	@Override
	public boolean hasArbitraryMetadata(Service service, String name, String identifier) throws DataException {
		return this.hasArbitraryMetadata(service, name, identifier, null);
	}

	@Override
	public boolean hasArbitraryMetadata(Service service, String name, String identifier, byte[] metadataHash) throws DataException {
		return this.hasUsableMetadata(service, name, identifier, metadataHash, false);
	}

	@Override
	public boolean hasArbitraryMetadataWithMissingHash(Service service, String name, String identifier) throws DataException {
		return this.hasUsableMetadata(service, name, identifier, null, true);
	}

	private boolean hasUsableMetadata(Service service, String name, String identifier, byte[] metadataHash,
			boolean requireMissingHash) throws DataException {
		if (service == null || name == null) {
			return false;
		}

		// Match through the resource row's lower_case_name so a transaction carrying a differently
		// cased name still finds the metadata row stored under the resource's canonical spelling.
		// Identifiers are stored as "default" when null, matching save(ArbitraryResourceMetadata).
		// A row is only usable when it has at least one field the read path exposes; an empty row
		// must be treated as missing so the fetch/repair paths can rebuild it. When a metadata hash
		// is supplied, the row must also have been built from that exact hash, otherwise an old
		// row would hide a newer metadata file sitting on disk.
		StringBuilder sql = new StringBuilder("SELECT 1 FROM ArbitraryResourcesCache r ")
				.append("JOIN ArbitraryMetadataCache m ON m.service = r.service ")
				.append("AND m.name = r.name AND m.identifier = r.identifier ")
				.append("WHERE r.service = ? AND r.lower_case_name = ? AND m.identifier = ? ")
				.append("AND (m.title IS NOT NULL OR m.description IS NOT NULL OR m.category IS NOT NULL ")
				.append("OR m.tag1 IS NOT NULL OR m.tag2 IS NOT NULL OR m.tag3 IS NOT NULL ")
				.append("OR m.tag4 IS NOT NULL OR m.tag5 IS NOT NULL)");
		List<Object> bindParams = new ArrayList<>();
		bindParams.add(service.value);
		bindParams.add(name.toLowerCase(Locale.ROOT));
		bindParams.add(ArbitraryResourceCache.toStoredIdentifier(identifier));
		if (metadataHash != null) {
			sql.append(" AND m.metadata_hash = ?");
			bindParams.add(metadataHash);
		}
		if (requireMissingHash) {
			sql.append(" AND m.metadata_hash IS NULL");
		}

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			return resultSet != null;
		} catch (SQLException e) {
			throw new DataException("Unable to check for arbitrary metadata in repository", e);
		}
	}

	@Override
	public int saveArbitraryMetadataBatch(List<ArbitraryResourceMetadata> metadataRows) throws DataException {
		if (metadataRows == null || metadataRows.isEmpty()) {
			return 0;
		}

		// Same column list and upsert semantics as save(ArbitraryResourceMetadata), so a batch write
		// is indistinguishable from the normal single-row path - it just commits once per batch
		// instead of twice per resource. The resource row and its status are already correct; only
		// the metadata row is missing, so there is nothing else to update.
		String sql = "INSERT INTO ArbitraryMetadataCache (service, name, identifier, title, description, "
				+ "category, tag1, tag2, tag3, tag4, tag5, metadata_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
				+ "ON DUPLICATE KEY UPDATE title = ?, description = ?, category = ?, tag1 = ?, tag2 = ?, "
				+ "tag3 = ?, tag4 = ?, tag5 = ?, metadata_hash = ?";

		List<Object[]> batchedObjects = new ArrayList<>(metadataRows.size());
		List<ArbitraryResourceMetadata> writtenMetadata = new ArrayList<>(metadataRows.size());

		for (ArbitraryResourceMetadata metadata : metadataRows) {
			if (metadata == null) {
				continue;
			}

			ArbitraryResourceData resource = metadata.getArbitraryResourceData();
			if (resource == null || resource.service == null || resource.name == null) {
				continue;
			}

			// Mirrors the resource search API, which only exposes a metadata object when it has
			// content. Writing a row with no metadata would create an empty entry that the API
			// hides anyway, and would keep the resource out of the repair query for no benefit.
			String title = ArbitraryDataTransactionMetadata.limitTitle(metadata.getTitle());
			String description = ArbitraryDataTransactionMetadata.limitDescription(metadata.getDescription());
			String category = metadata.getCategory() != null ? metadata.getCategory().toString() : null;

			List<String> tags = ArbitraryDataTransactionMetadata.limitTags(metadata.getTags());
			String tag1 = null;
			String tag2 = null;
			String tag3 = null;
			String tag4 = null;
			String tag5 = null;
			if (tags != null) {
				if (!tags.isEmpty()) tag1 = tags.get(0);
				if (tags.size() > 1) tag2 = tags.get(1);
				if (tags.size() > 2) tag3 = tags.get(2);
				if (tags.size() > 3) tag4 = tags.get(3);
				if (tags.size() > 4) tag5 = tags.get(4);
			}

			if (title == null && description == null && category == null && tag1 == null) {
				continue;
			}

			String identifier = ArbitraryResourceCache.toStoredIdentifier(resource.identifier);

			batchedObjects.add(new Object[] {
					resource.service.value, resource.name, identifier, title, description, category,
					tag1, tag2, tag3, tag4, tag5, metadata.getMetadataHash(),
					title, description, category, tag1, tag2, tag3, tag4, tag5, metadata.getMetadataHash()
			});
			writtenMetadata.add(metadata);
		}

		if (batchedObjects.isEmpty()) {
			return 0;
		}

		try {
			int written = this.repository.executeCheckedBatchUpdate(sql, batchedObjects);
			this.repository.saveChanges();

			// The in-memory search cache is what the API reads from between periodic refreshes, so
			// without this the repaired rows would not be visible until the next full cache fill.
			if (Settings.getInstance().isDbCacheEnabled()) {
				ArbitraryResourceCache cache = ArbitraryResourceCache.getInstance();
				synchronized (cache.getDataByService()) {
					for (ArbitraryResourceMetadata metadata : writtenMetadata) {
						ArbitraryResourceData resource = metadata.getArbitraryResourceData();
						if (resource == null || resource.service == null || resource.name == null) continue;

						Map<String, ArbitraryResourceData> byKey = cache.getDataByService()
								.computeIfAbsent(resource.service.value, k -> new HashMap<>());
						ArbitraryResourceData cached = byKey.get(
								ArbitraryResourceCache.resourceKey(resource.name, resource.identifier));
						if (cached != null) {
							// Reuse the cached resource object so the search cache keeps its size,
							// status and creation time; only the metadata is new. Go through put()
							// so the service search index picks up the new title/description too.
							cached.metadata = metadata;
							metadata.setArbitraryResourceData(null);
							cache.put(cached);
						}
					}
				}
			}

			return written;
		} catch (SQLException e) {
			throw new DataException("Unable to save arbitrary metadata batch into repository", e);
		}
	}

	@Override
	public List<ArbitraryResourceData> getArbitraryResources(Integer limit, Integer offset, Boolean reverse) throws DataException {
		StringBuilder sql = new StringBuilder(512);
		List<Object> bindParams = new ArrayList<>();

		sql.append("SELECT name, service, identifier, size, status, created_when, updated_when, " +
				"title, description, category, tag1, tag2, tag3, tag4, tag5,latest_signature " +
				"FROM ArbitraryResourcesCache " +
				"LEFT JOIN ArbitraryMetadataCache USING (service, name, identifier) " +
				"WHERE name IS NOT NULL ORDER BY created_when");

		if (reverse != null && reverse) {
			sql.append(" DESC");
		}

		HSQLDBRepository.limitOffsetSql(sql, limit, offset);

		List<ArbitraryResourceData> arbitraryResources = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return arbitraryResources;

			do {
				String nameResult = resultSet.getString(1);
				Service serviceResult = Service.valueOf(resultSet.getInt(2));
				String identifierResult = resultSet.getString(3);
				Integer sizeResult = resultSet.getInt(4);
				Integer status = resultSet.getInt(5);
				Long created = resultSet.getLong(6);
				Long updated = resultSet.getLong(7);

				// Optional metadata fields
				String title = resultSet.getString(8);
				String description = resultSet.getString(9);
				String category = resultSet.getString(10);
				String tag1 = resultSet.getString(11);
				String tag2 = resultSet.getString(12);
				String tag3 = resultSet.getString(13);
				String tag4 = resultSet.getString(14);
				String tag5 = resultSet.getString(15);

				byte[] latestSignatureResult = resultSet.getBytes(16);

				identifierResult = ArbitraryResourceCache.fromStoredIdentifier(identifierResult);

				ArbitraryResourceData arbitraryResourceData = new ArbitraryResourceData();
				arbitraryResourceData.name = nameResult;
				arbitraryResourceData.service = serviceResult;
				arbitraryResourceData.identifier = identifierResult;
				arbitraryResourceData.size = sizeResult;
				arbitraryResourceData.setStatus(ArbitraryResourceStatus.Status.valueOf(status));
				arbitraryResourceData.created = created;
				arbitraryResourceData.updated = (updated == 0) ? null : updated;
				arbitraryResourceData.latestSignature = latestSignatureResult;

				ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
				metadata.setTitle(title);
				metadata.setDescription(description);
				metadata.setCategory(Category.uncategorizedValueOf(category));

				List<String> tags = new ArrayList<>();
				if (tag1 != null) tags.add(tag1);
				if (tag2 != null) tags.add(tag2);
				if (tag3 != null) tags.add(tag3);
				if (tag4 != null) tags.add(tag4);
				if (tag5 != null) tags.add(tag5);
				metadata.setTags(!tags.isEmpty() ? tags : null);

				if (metadata.hasMetadata()) {
					arbitraryResourceData.metadata = metadata;
				}

				arbitraryResources.add(arbitraryResourceData);
			} while (resultSet.next());

			return arbitraryResources;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary resources from repository", e);
		}
	}

	@Override
	public List<ArbitraryResourceData> getArbitraryResources(Service service, String identifier, List<String> names,
															 boolean defaultResource, Boolean followedOnly, Boolean excludeBlocked,
															 Boolean includeMetadata, Boolean includeStatus,
															 Integer limit, Integer offset, Boolean reverse) throws DataException {
		StringBuilder sql = new StringBuilder(512);
		List<Object> bindParams = new ArrayList<>();

		sql.append("SELECT name, service, identifier, size, status, created_when, updated_when, " +
				"title, description, category, tag1, tag2, tag3, tag4, tag5, latest_signature " +
				"FROM ArbitraryResourcesCache " +
				"LEFT JOIN ArbitraryMetadataCache USING (service, name, identifier) " +
				"WHERE name IS NOT NULL");

		if (service != null) {
			sql.append(" AND service = ?");
			bindParams.add(service.value);
		}

		if (defaultResource) {
			// Default resource requested - use NULL identifier
			sql.append(" AND identifier='default'");
		}
		else {
			// Non-default resource requested
			// Use an exact match identifier, or list all if supplied identifier is null
			sql.append(" AND (identifier = ? OR (? IS NULL))");
			bindParams.add(identifier);
			bindParams.add(identifier);
		}

		if (names != null && !names.isEmpty()) {
			sql.append(" AND name IN (?");
			bindParams.add(names.get(0));

			for (int i = 1; i < names.size(); ++i) {
				sql.append(", ?");
				bindParams.add(names.get(i));
			}

			sql.append(")");
		}

		// Handle "followed only"
		if (followedOnly != null && followedOnly) {
			List<String> followedNames = ListUtils.followedNames();
			if (followedNames != null && !followedNames.isEmpty()) {
				sql.append(" AND name IN (?");
				bindParams.add(followedNames.get(0));

				for (int i = 1; i < followedNames.size(); ++i) {
					sql.append(", ?");
					bindParams.add(followedNames.get(i));
				}
				sql.append(")");
			}
		}

		// Handle "exclude blocked"
		if (excludeBlocked != null && excludeBlocked) {
			List<String> blockedNames = ListUtils.blockedNames();
			if (blockedNames != null && !blockedNames.isEmpty()) {
				sql.append(" AND name NOT IN (?");
				bindParams.add(blockedNames.get(0));

				for (int i = 1; i < blockedNames.size(); ++i) {
					sql.append(", ?");
					bindParams.add(blockedNames.get(i));
				}
				sql.append(")");
			}
		}

		sql.append(" ORDER BY name COLLATE SQL_TEXT_UCC_NO_PAD");

		if (reverse != null && reverse) {
			sql.append(" DESC");
		}

		HSQLDBRepository.limitOffsetSql(sql, limit, offset);

		List<ArbitraryResourceData> arbitraryResources = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return arbitraryResources;

			do {
				String nameResult = resultSet.getString(1);
				Service serviceResult = Service.valueOf(resultSet.getInt(2));
				String identifierResult = resultSet.getString(3);
				Integer sizeResult = resultSet.getInt(4);
				Integer status = resultSet.getInt(5);
				Long created = resultSet.getLong(6);
				Long updated = resultSet.getLong(7);

				// Optional metadata fields
				String title = resultSet.getString(8);
				String description = resultSet.getString(9);
				String category = resultSet.getString(10);
				String tag1 = resultSet.getString(11);
				String tag2 = resultSet.getString(12);
				String tag3 = resultSet.getString(13);
				String tag4 = resultSet.getString(14);
				String tag5 = resultSet.getString(15);

				byte[] latestSignatureResult = resultSet.getBytes(16);

				identifierResult = ArbitraryResourceCache.fromStoredIdentifier(identifierResult);

				ArbitraryResourceData arbitraryResourceData = new ArbitraryResourceData();
				arbitraryResourceData.name = nameResult;
				arbitraryResourceData.service = serviceResult;
				arbitraryResourceData.identifier = identifierResult;
				arbitraryResourceData.size = sizeResult;
				arbitraryResourceData.created = created;
				arbitraryResourceData.updated = (updated == 0) ? null : updated;
				arbitraryResourceData.latestSignature = latestSignatureResult;

				if (includeStatus != null && includeStatus) {
					arbitraryResourceData.setStatus(ArbitraryResourceStatus.Status.valueOf(status));
				}

				if (includeMetadata != null && includeMetadata) {
					// TODO: we could avoid the join altogether
					ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
					metadata.setTitle(title);
					metadata.setDescription(description);
					metadata.setCategory(Category.uncategorizedValueOf(category));

					List<String> tags = new ArrayList<>();
					if (tag1 != null) tags.add(tag1);
					if (tag2 != null) tags.add(tag2);
					if (tag3 != null) tags.add(tag3);
					if (tag4 != null) tags.add(tag4);
					if (tag5 != null) tags.add(tag5);
					metadata.setTags(!tags.isEmpty() ? tags : null);

					if (metadata.hasMetadata()) {
						arbitraryResourceData.metadata = metadata;
					}
				}

				arbitraryResources.add(arbitraryResourceData);
			} while (resultSet.next());

			return arbitraryResources;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary resources from repository", e);
		}
	}

	@Override
	public List<ArbitraryResourceData> searchArbitraryResources(Service service, String query, String identifier, List<String> names, String title, String description, List<String> keywords, boolean prefixOnly,
																List<String> exactMatchNames, boolean defaultResource, SearchMode mode, Integer minLevel, Boolean followedOnly, Boolean excludeBlocked,
																Boolean includeMetadata, Boolean includeStatus, Long before, Long after, Integer limit, Integer offset, Boolean reverse) throws DataException {

		if(Settings.getInstance().isDbCacheEnabled()) {
			List<ArbitraryResourceData> list
				= HSQLDBCacheUtils.callCache(
					ArbitraryResourceCache.getInstance(),
					service, query, identifier, names, title, description, prefixOnly, exactMatchNames,
					keywords,
					defaultResource, mode, minLevel, followedOnly, excludeBlocked, includeMetadata, includeStatus,
					before, after, limit, offset, reverse);

			if (!list.isEmpty() || (service != null && ArbitraryResourceCache.getInstance().isInitialized())) {
				List<ArbitraryResourceData> results
					= HSQLDBCacheUtils.filterList(
						list,
						ArbitraryResourceCache.getInstance().getLevelByName(),
						Optional.ofNullable(mode),
						Optional.ofNullable(service),
						Optional.ofNullable(query),
						Optional.ofNullable(identifier),
						Optional.ofNullable(names),
						Optional.ofNullable(title),
						Optional.ofNullable(description),
						prefixOnly,
						Optional.ofNullable(exactMatchNames),
						Optional.ofNullable(keywords),
						defaultResource,
						Optional.ofNullable(minLevel),
						(followedOnly != null && followedOnly.booleanValue()) ? Optional.ofNullable(() -> ListUtils.followedNames()) : Optional.empty(),
						(excludeBlocked != null && excludeBlocked.booleanValue()) ? Optional.ofNullable(ListUtils::blockedNames) : Optional.empty(),
						Optional.ofNullable(includeMetadata),
						Optional.ofNullable(includeStatus),
						Optional.ofNullable(before),
						Optional.ofNullable(after),
						Optional.ofNullable(limit),
						Optional.ofNullable(offset),
						Optional.ofNullable(reverse)
				);

				return results;
			}
			else {
				LOGGER.info("Db Enabled Cache has zero candidates.");
			}
		}


		StringBuilder sql = new StringBuilder(512);
		List<Object> bindParams = new ArrayList<>();

		boolean returnMetadata = Boolean.TRUE.equals(includeMetadata);
		// Metadata is only needed for output or filters that actually search it. In particular,
		// default-resource queries search names only, so they can avoid a lookup per candidate.
		boolean searchMetadata = (query != null && !defaultResource) || title != null || description != null
				|| (keywords != null && !keywords.isEmpty());

		// Use explicit resource columns, not merged USING columns. HSQLDB otherwise evaluates
		// resource-only predicates after the LEFT JOIN, causing unnecessary metadata reads.
		sql.append("SELECT r.name, r.service, r.identifier, r.size, r.status, r.created_when, r.updated_when, r.latest_signature");
		if (returnMetadata) {
			sql.append(", m.title, m.description, m.category, m.tag1, m.tag2, m.tag3, m.tag4, m.tag5");
		}
		sql.append(" FROM ArbitraryResourcesCache r");

		// Default to "latest" mode
		if (mode == null) {
			mode = SearchMode.LATEST;
		}

		switch (mode) {
			case LATEST:
				// Include latest item only for a name/service combination
				sql.append(" JOIN (SELECT name, service, MAX(created_when) AS latest " +
						"FROM ArbitraryResourcesCache");
				// Service is a grouping key, so restricting it here preserves the latest row
				// for each name while avoiding aggregation of every other service's resources.
				if (service != null) {
					sql.append(" WHERE service = ?");
					bindParams.add(service.value);
				}
				sql.append(" GROUP BY name, service) LatestResources " +
						"ON r.name=LatestResources.name AND r.service=LatestResources.service " +
						"AND r.created_when=LatestResources.latest");
				break;

			case ALL:
				break;
		}

		if (minLevel != null) {
			// Join tables necessary for level filter
			sql.append(" JOIN Names ON Names.name=r.name JOIN Accounts ON Accounts.account=Names.owner");
		}

		if (returnMetadata || searchMetadata) {
			sql.append(" LEFT JOIN ArbitraryMetadataCache m ON m.service=r.service AND m.name=r.name AND m.identifier=r.identifier");
		}
		sql.append(" WHERE r.name IS NOT NULL");

		if (minLevel != null) {
			// Add level filter
			sql.append(" AND Accounts.level >= ?");
			bindParams.add(minLevel);
		}

		if (service != null) {
			sql.append(" AND r.service = ?");
			bindParams.add(service.value);
		}

		if (defaultResource) {
			sql.append(" AND r.identifier='default'");
		}

		// Handle general query matches
		if (query != null) {
			// Search anywhere in the fields, unless "prefixOnly" has been requested
			// Note that without prefixOnly it will bypass any indexes so may not scale well
			// Longer term we probably want to copy resources to their own table anyway
			String queryWildcard = prefixOnly ? String.format("%s%%", query.toLowerCase()) : String.format("%%%s%%", query.toLowerCase());

			if (defaultResource) {
				// Default resource requested - search name only
				sql.append(" AND LCASE(r.name) LIKE ?");
				bindParams.add(queryWildcard);
			} else {
				// Non-default resource requested
				// In this case we search the identifier as well as the name
				sql.append(" AND (LCASE(r.name) LIKE ? OR LCASE(r.identifier) LIKE ? OR LCASE(m.title) LIKE ? OR LCASE(m.description) LIKE ?)");
				bindParams.add(queryWildcard); bindParams.add(queryWildcard); bindParams.add(queryWildcard); bindParams.add(queryWildcard);
			}
		}

		// Handle identifier matches
		if (identifier != null) {
			// Search anywhere in the identifier, unless "prefixOnly" has been requested
			String queryWildcard = prefixOnly ? String.format("%s%%", identifier.toLowerCase()) : String.format("%%%s%%", identifier.toLowerCase());
			sql.append(" AND LCASE(r.identifier) LIKE ?");
			bindParams.add(queryWildcard);
		}

		// Handle title metadata matches
		if (title != null) {
			// Search anywhere in the title, unless "prefixOnly" has been requested
			String queryWildcard = prefixOnly ? String.format("%s%%", title.toLowerCase()) : String.format("%%%s%%", title.toLowerCase());
			sql.append(" AND LCASE(m.title) LIKE ?");
			bindParams.add(queryWildcard);
		}

		// Handle description metadata matches
		if (description != null) {
			// Search anywhere in the description, unless "prefixOnly" has been requested
			String queryWildcard = prefixOnly ? String.format("%s%%", description.toLowerCase()) : String.format("%%%s%%", description.toLowerCase());
			sql.append(" AND LCASE(m.description) LIKE ?");
			bindParams.add(queryWildcard);
		}

		if (keywords != null && !keywords.isEmpty()) {
			List<String> searchKeywords = new ArrayList<>(keywords); 
		
			List<String> conditions = new ArrayList<>();
			List<String> bindValues = new ArrayList<>();
		
			for (int i = 0; i < searchKeywords.size(); i++) {
				conditions.add("LOWER(m.description) LIKE ?");
				bindValues.add("%" + searchKeywords.get(i).trim().toLowerCase() + "%"); 
			}
		
			String finalCondition = String.join(" OR ", conditions);
			sql.append(" AND (").append(finalCondition).append(")");
		
			bindParams.addAll(bindValues); 
		}
		
		
		

		// Handle name searches
		if (names != null && !names.isEmpty()) {
			sql.append(" AND (");

			for (int i = 0; i < names.size(); ++i) {
				// Search anywhere in the name, unless "prefixOnly" has been requested
				String queryWildcard = prefixOnly ? String.format("%s%%", names.get(i).toLowerCase()) : String.format("%%%s%%", names.get(i).toLowerCase());
				if (i > 0) sql.append(" OR ");
				sql.append("LCASE(r.name) LIKE ?");
				bindParams.add(queryWildcard);
			}
			sql.append(")");
		}

		// Handle name exact matches
		if (exactMatchNames != null && !exactMatchNames.isEmpty()) {
			sql.append(" AND LCASE(r.name) IN (?");
			bindParams.add(exactMatchNames.get(0).toLowerCase());

			for (int i = 1; i < exactMatchNames.size(); ++i) {
				sql.append(", ?");
				bindParams.add(exactMatchNames.get(i).toLowerCase());
			}
			sql.append(")");
		}

		// Timestamp range
		if (before != null) {
			sql.append(" AND r.created_when < ?");
			bindParams.add(before);
		}
		if (after != null) {
			sql.append(" AND r.created_when > ?");
			bindParams.add(after);
		}

		// Handle "followed only"
		if (followedOnly != null && followedOnly) {
			List<String> followedNames = ListUtils.followedNames();
			if (followedNames != null && !followedNames.isEmpty()) {
				sql.append(" AND LCASE(r.name) IN (?");
				bindParams.add(followedNames.get(0).toLowerCase());

				for (int i = 1; i < followedNames.size(); ++i) {
					sql.append(", ?");
					bindParams.add(followedNames.get(i).toLowerCase());
				}
				sql.append(")");
			}
		}

		// Handle "exclude blocked"
		if (excludeBlocked != null && excludeBlocked) {
			List<String> blockedNames = ListUtils.blockedNames();
			if (blockedNames != null && !blockedNames.isEmpty()) {
				sql.append(" AND LCASE(r.name) NOT IN (?");
				bindParams.add(blockedNames.get(0).toLowerCase());

				for (int i = 1; i < blockedNames.size(); ++i) {
					sql.append(", ?");
					bindParams.add(blockedNames.get(i).toLowerCase());
				}
				sql.append(")");
			}
		}

		String direction = Boolean.TRUE.equals(reverse) ? " DESC" : "";
		sql.append(" ORDER BY ");
		// service is constant when supplied. Include it in ORDER BY so HSQLDB can use
		// (service, created_when) for both the service range and chronological pagination.
		if (service != null)
			sql.append("r.service").append(direction).append(", ");
		sql.append("r.created_when").append(direction);

		HSQLDBRepository.limitOffsetSql(sql, limit, offset);
		if (limit != null && limit > 0) {
			// Keep the ordered scan after qualifying resource filters. Otherwise HSQLDB can
			// choose a service-only index and sort every match before applying LIMIT.
			sql.append(" USING INDEX");
		}

		List<ArbitraryResourceData> arbitraryResources = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return arbitraryResources;

			do {
				String nameResult = resultSet.getString(1);
				Service serviceResult = Service.valueOf(resultSet.getInt(2));
				String identifierResult = resultSet.getString(3);
				Integer sizeResult = resultSet.getInt(4);
				Integer status = resultSet.getInt(5);
				Long created = resultSet.getLong(6);
				Long updated = resultSet.getLong(7);

				byte[] latestSignatureResult = resultSet.getBytes(8);

				identifierResult = ArbitraryResourceCache.fromStoredIdentifier(identifierResult);

				ArbitraryResourceData arbitraryResourceData = new ArbitraryResourceData();
				arbitraryResourceData.name = nameResult;
				arbitraryResourceData.service = serviceResult;
				arbitraryResourceData.identifier = identifierResult;
				arbitraryResourceData.size = sizeResult;
				arbitraryResourceData.created = created;
				arbitraryResourceData.updated = (updated == 0) ? null : updated;
				arbitraryResourceData.latestSignature = latestSignatureResult;

				if (includeStatus != null && includeStatus) {
					arbitraryResourceData.setStatus(ArbitraryResourceStatus.Status.valueOf(status));
				}

				if (returnMetadata) {
					String titleResult = resultSet.getString(9);
					String descriptionResult = resultSet.getString(10);
					String category = resultSet.getString(11);
					String tag1 = resultSet.getString(12);
					String tag2 = resultSet.getString(13);
					String tag3 = resultSet.getString(14);
					String tag4 = resultSet.getString(15);
					String tag5 = resultSet.getString(16);
					ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
					metadata.setTitle(titleResult);
					metadata.setDescription(descriptionResult);
					metadata.setCategory(Category.uncategorizedValueOf(category));

					List<String> tags = new ArrayList<>();
					if (tag1 != null) tags.add(tag1);
					if (tag2 != null) tags.add(tag2);
					if (tag3 != null) tags.add(tag3);
					if (tag4 != null) tags.add(tag4);
					if (tag5 != null) tags.add(tag5);
					metadata.setTags(!tags.isEmpty() ? tags : null);

					if (metadata.hasMetadata()) {
						arbitraryResourceData.metadata = metadata;
					}
				}

				arbitraryResources.add(arbitraryResourceData);
			} while (resultSet.next());

			return arbitraryResources;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch arbitrary resources from repository", e);
		}
	}

	@Override
	public List<ArbitraryResourceData> searchArbitraryResourcesSimple(
			Service service,
			String identifier,
			List<String> names,
			boolean prefixOnly,
			Long before,
			Long after,
			Integer limit,
			Integer offset,
			Boolean reverse,
			Boolean caseInsensitive) throws DataException {
		StringBuilder sql = new StringBuilder(512);
		List<Object> bindParams = new ArrayList<>();

		sql.append("SELECT name, service, identifier, size, status, created_when, updated_when, latest_signature ");
		sql.append("FROM ArbitraryResourcesCache ");
		sql.append("WHERE name IS NOT NULL");

		if (service != null) {
			sql.append(" AND service = ?");
			bindParams.add(service.value);
		}

		// Handle identifier matches
		if (identifier != null) {
			if(caseInsensitive || prefixOnly) {
				// Search anywhere in the identifier, unless "prefixOnly" has been requested
				String queryWildcard = getQueryWildcard(identifier, prefixOnly, caseInsensitive);
				sql.append(caseInsensitive ? " AND LCASE(identifier) LIKE ?" : " AND identifier LIKE ?");
				bindParams.add(queryWildcard);
			}
			else {
				sql.append(" AND identifier = ?");
				bindParams.add(identifier);
			}
		}

		// Handle name searches
		if (names != null && !names.isEmpty()) {
			sql.append(" AND (");

			if( caseInsensitive || prefixOnly ) {
				for (int i = 0; i < names.size(); ++i) {
					// Search anywhere in the name, unless "prefixOnly" has been requested
					String queryWildcard = getQueryWildcard(names.get(i), prefixOnly, caseInsensitive);
					if (i > 0) sql.append(" OR ");
					sql.append(caseInsensitive ? "LCASE(name) LIKE ?" : "name LIKE ?");
					bindParams.add(queryWildcard);
				}
			}
			else {
				for (int i = 0; i < names.size(); ++i) {
					if (i > 0) sql.append(" OR ");
					sql.append("name = ?");
					bindParams.add(names.get(i));
				}
			}

			sql.append(")");
		}

		// Timestamp range
		if (before != null) {
			sql.append(" AND created_when < ?");
			bindParams.add(before);
		}
		if (after != null) {
			sql.append(" AND created_when > ?");
			bindParams.add(after);
		}

		sql.append(" ORDER BY created_when");

		if (reverse != null && reverse) {
			sql.append(" DESC");
		}

		HSQLDBRepository.limitOffsetSql(sql, limit, offset);

		List<ArbitraryResourceData> arbitraryResources = new ArrayList<>();

		try (ResultSet resultSet = this.repository.checkedExecute(sql.toString(), bindParams.toArray())) {
			if (resultSet == null)
				return arbitraryResources;

			do {
				String nameResult = resultSet.getString(1);
				Service serviceResult = Service.valueOf(resultSet.getInt(2));
				String identifierResult = resultSet.getString(3);
				Integer sizeResult = resultSet.getInt(4);
				Integer status = resultSet.getInt(5);
				Long created = resultSet.getLong(6);
				Long updated = resultSet.getLong(7);
				byte[] latestSignatureResult = resultSet.getBytes(8);

				identifierResult = ArbitraryResourceCache.fromStoredIdentifier(identifierResult);

				ArbitraryResourceData arbitraryResourceData = new ArbitraryResourceData();
				arbitraryResourceData.name = nameResult;
				arbitraryResourceData.service = serviceResult;
				arbitraryResourceData.identifier = identifierResult;
				arbitraryResourceData.size = sizeResult;
				arbitraryResourceData.created = created;
				arbitraryResourceData.updated = (updated == 0) ? null : updated;
				arbitraryResourceData.latestSignature = latestSignatureResult;

				arbitraryResources.add(arbitraryResourceData);
			} while (resultSet.next());

			return arbitraryResources;
		} catch (SQLException e) {
			throw new DataException("Unable to fetch simple arbitrary resources from repository", e);
		}
	}

	private static String getQueryWildcard(String value, boolean prefixOnly, boolean caseInsensitive) {
		String valueToUse = caseInsensitive ? value.toLowerCase() : value;
		return prefixOnly ? String.format("%s%%", valueToUse) : valueToUse;
	}


	// Arbitrary resources cache save/load

	@Override
	public void save(ArbitraryResourceData arbitraryResourceData) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ArbitraryResourcesCache");

		// "status" isn't saved here as we update this field separately
		saveHelper.bind("service", arbitraryResourceData.service.value).bind("name", arbitraryResourceData.name)
				.bind("lower_case_name", arbitraryResourceData.name.toLowerCase(Locale.ROOT))
				.bind("identifier", arbitraryResourceData.identifier).bind("size", arbitraryResourceData.size)
				.bind("created_when", arbitraryResourceData.created).bind("updated_when", arbitraryResourceData.updated)
				.bind( "latest_signature", arbitraryResourceData.latestSignature);

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save arbitrary resource info into repository", e);
		}
	}

	@Override
	public boolean setStatus(ArbitraryResourceData arbitraryResourceData, ArbitraryResourceStatus.Status status) throws DataException {
		if (status == null) {
			return false;
		}
		String updateSql = "UPDATE ArbitraryResourcesCache SET status = ? " +
				"WHERE service = ? AND lower_case_name = ? AND identifier = ? AND (status IS NULL OR status <> ?)";

		try {
			return this.repository.executeCheckedUpdate(updateSql, status.value, arbitraryResourceData.service.value,
					arbitraryResourceData.name.toLowerCase(Locale.ROOT), arbitraryResourceData.identifier,
					status.value) > 0;
		} catch (SQLException e) {
			throw new DataException("Unable to set status for arbitrary resource", e);
		}
	}

	@Override
	public void delete(ArbitraryResourceData arbitraryResourceData) throws DataException {
		// NOTE: arbitrary metadata are deleted automatically by the database thanks to "ON DELETE CASCADE"
		// in ArbitraryMetadataCache' FOREIGN KEY definition.
		try {
			this.repository.delete("ArbitraryResourcesCache", "service = ? AND lower_case_name = ? AND identifier = ?",
					arbitraryResourceData.service.value, arbitraryResourceData.name.toLowerCase(Locale.ROOT), arbitraryResourceData.identifier);

		} catch (SQLException e) {
			throw new DataException("Unable to delete account from repository", e);
		}
	}


	/* Arbitrary metadata cache */

	@Override
	public void save(ArbitraryResourceMetadata metadata) throws DataException {
		HSQLDBSaver saveHelper = new HSQLDBSaver("ArbitraryMetadataCache");

		ArbitraryResourceData arbitraryResourceData = metadata.getArbitraryResourceData();
		if (arbitraryResourceData == null) {
			throw new DataException("Can't save metadata without a referenced resource");
		}

		// Trim metadata values if they are too long to fit in the db
		String title = ArbitraryDataTransactionMetadata.limitTitle(metadata.getTitle());
		String description = ArbitraryDataTransactionMetadata.limitDescription(metadata.getDescription());
		List<String> tags = ArbitraryDataTransactionMetadata.limitTags(metadata.getTags());

		String tag1 = null;
		String tag2 = null;
		String tag3 = null;
		String tag4 = null;
		String tag5 = null;

		if (tags != null) {
			if (!tags.isEmpty()) tag1 = tags.get(0);
			if (tags.size() > 1) tag2 = tags.get(1);
			if (tags.size() > 2) tag3 = tags.get(2);
			if (tags.size() > 3) tag4 = tags.get(3);
			if (tags.size() > 4) tag5 = tags.get(4);
		}

		String category = metadata.getCategory() != null ? metadata.getCategory().toString() : null;

		saveHelper.bind("service", arbitraryResourceData.service.value).bind("name", arbitraryResourceData.name)
				.bind("identifier", ArbitraryResourceCache.toStoredIdentifier(arbitraryResourceData.identifier))
				.bind("title", title)
				.bind("description", description).bind("category", category)
				.bind("tag1", tag1).bind("tag2", tag2).bind("tag3", tag3).bind("tag4", tag4)
				.bind("tag5", tag5)
				.bind("metadata_hash", metadata.getMetadataHash());

		try {
			saveHelper.execute(this.repository);
		} catch (SQLException e) {
			throw new DataException("Unable to save arbitrary metadata into repository", e);
		}
	}

	@Override
	public void delete(ArbitraryResourceMetadata metadata) throws DataException {
		ArbitraryResourceData arbitraryResourceData = metadata.getArbitraryResourceData();
		if (arbitraryResourceData == null) {
			throw new DataException("Can't delete metadata without a referenced resource");
		}

		// Resolve the canonical spelling through the resource table so deleting works even when the
		// caller holds a differently-cased name after a rename.
		ArbitraryResourceData resource = null;
		if (arbitraryResourceData.service != null && arbitraryResourceData.name != null) {
			resource = this.getArbitraryResource(arbitraryResourceData.service, arbitraryResourceData.name,
					arbitraryResourceData.identifier);
		}
		final String name = resource != null ? resource.name : arbitraryResourceData.name;
		final String identifier = resource != null
				? ArbitraryResourceCache.toStoredIdentifier(resource.identifier)
				: ArbitraryResourceCache.toStoredIdentifier(arbitraryResourceData.identifier);

		try {
			this.repository.delete("ArbitraryMetadataCache", "service = ? AND name = ? AND identifier = ?",
					arbitraryResourceData.service.value, name, identifier);

		} catch (SQLException e) {
			throw new DataException("Unable to delete arbitrary metadata from repository", e);
		}
	}

	@Override
	public int deleteArbitraryMetadataBatch(List<ArbitraryResourceMetadata> metadataRows) throws DataException {
		if (metadataRows == null || metadataRows.isEmpty()) {
			return 0;
		}

		List<Object[]> batchedObjects = new ArrayList<>(metadataRows.size());
		List<ArbitraryResourceMetadata> deletedMetadata = new ArrayList<>(metadataRows.size());

		for (ArbitraryResourceMetadata metadata : metadataRows) {
			if (metadata == null) {
				continue;
			}

			ArbitraryResourceData resource = metadata.getArbitraryResourceData();
			if (resource == null || resource.service == null || resource.name == null) {
				continue;
			}

			String identifier = ArbitraryResourceCache.toStoredIdentifier(resource.identifier);
			batchedObjects.add(new Object[] { resource.service.value, resource.name, identifier });
			deletedMetadata.add(metadata);
		}

		if (batchedObjects.isEmpty()) {
			return 0;
		}

		try {
			// Check existence first so a batch of already-clean rows does not open an uncommitted
			// repository transaction for nothing.
			List<Object[]> existingObjects = new ArrayList<>();
			List<ArbitraryResourceMetadata> existingMetadata = new ArrayList<>();
			for (int i = 0; i < batchedObjects.size(); i++) {
				Object[] objects = batchedObjects.get(i);
				if (this.repository.exists("ArbitraryMetadataCache", "service = ? AND name = ? AND identifier = ?",
						objects)) {
					existingObjects.add(objects);
					existingMetadata.add(deletedMetadata.get(i));
				}
			}

			if (existingObjects.isEmpty()) {
				return 0;
			}

			int deleted = this.repository.deleteBatch("ArbitraryMetadataCache",
					"service = ? AND name = ? AND identifier = ?", existingObjects);
			this.repository.saveChanges();

			if (Settings.getInstance().isDbCacheEnabled()) {
				ArbitraryResourceCache cache = ArbitraryResourceCache.getInstance();
				synchronized (cache.getDataByService()) {
					for (ArbitraryResourceMetadata metadata : existingMetadata) {
						ArbitraryResourceData resource = metadata.getArbitraryResourceData();
						if (resource == null || resource.service == null || resource.name == null) continue;

						Map<String, ArbitraryResourceData> byKey = cache.getDataByService().get(resource.service.value);
						if (byKey == null) continue;

						ArbitraryResourceData cached = byKey.get(
								ArbitraryResourceCache.resourceKey(resource.name, resource.identifier));
						if (cached != null) {
							cached.metadata = null;
							cache.put(cached);
						}
					}
				}
			}

			return deleted;
		} catch (SQLException e) {
			throw new DataException("Unable to delete arbitrary metadata batch from repository", e);
		}
	}

}
