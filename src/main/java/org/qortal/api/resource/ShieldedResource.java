package org.qortal.api.resource;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.qortal.api.ApiError;
import org.qortal.api.ApiErrors;
import org.qortal.api.ApiExceptionFactory;
import org.qortal.api.model.ShieldedCommitmentInfo;
import org.qortal.api.model.ShieldedPoolInfo;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.shielded.ShieldedCommitmentData;
import org.qortal.data.shielded.ShieldedPoolStateData;
import org.qortal.data.transaction.ShieldTransactionData;
import org.qortal.data.transaction.ShieldedPaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.data.transaction.UnshieldTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.ShieldedRepository;
import org.qortal.settings.Settings;
import org.qortal.shielded.QsvpPayload;
import org.qortal.shielded.ShieldedNative;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.transform.TransformationException;
import org.qortal.transform.Transformer;
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.Base58;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import java.util.List;
import java.util.stream.Collectors;

/**
 * API surface for the Qortal Shielded Value Pool (QSVP).
 *
 * <p>Build endpoints follow the raw-unsigned-transaction pattern of
 * {@link PaymentsResource}: they return a Base58-encoded unsigned transaction that the wallet
 * signs locally and submits through {@code /transactions/process}. No spending keys, viewing
 * keys or note ownership are ever accepted or exposed by this resource; see plan §4.8.
 */
@Path("/shielded")
@Tag(name = "Shielded")
public class ShieldedResource {

	private static final long DEFAULT_COMMITMENTS_FROM = 0L;
	private static final int DEFAULT_COMMITMENTS_LIMIT = 100;
	private static final int MAX_COMMITMENTS_LIMIT = 1000;

	@Context
	HttpServletRequest request;

	// Transaction build endpoints

	@POST
	@Path("/build/shield")
	@Operation(
		summary = "Build raw, unsigned, SHIELD transaction",
		requestBody = @RequestBody(
			required = true,
			content = @Content(
				mediaType = MediaType.APPLICATION_JSON,
				schema = @Schema(implementation = ShieldTransactionData.class)
			)
		),
		responses = {
			@ApiResponse(
				description = "raw, unsigned, SHIELD transaction encoded in Base58",
				content = @Content(
					mediaType = MediaType.TEXT_PLAIN,
					schema = @Schema(type = "string")
				)
			)
		}
	)
	@ApiErrors({ApiError.NON_PRODUCTION, ApiError.INVALID_DATA, ApiError.TRANSACTION_INVALID, ApiError.TRANSFORMATION_ERROR, ApiError.REPOSITORY_ISSUE})
	public String buildShield(ShieldTransactionData transactionData) {
		if (Settings.getInstance().isApiRestricted())
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.NON_PRODUCTION);

		try {
			if (transactionData == null)
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

			return buildUnsignedTransaction(transactionData, TransactionType.SHIELD,
					transactionData.getSenderPublicKey(), transactionData.getPayload());
		} catch (TransformationException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.TRANSFORMATION_ERROR, e);
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@POST
	@Path("/build/shielded-payment")
	@Operation(
		summary = "Build raw, unsigned, SHIELDED_PAYMENT transaction",
		requestBody = @RequestBody(
			required = true,
			content = @Content(
				mediaType = MediaType.APPLICATION_JSON,
				schema = @Schema(implementation = ShieldedPaymentTransactionData.class)
			)
		),
		responses = {
			@ApiResponse(
				description = "raw, unsigned, SHIELDED_PAYMENT transaction encoded in Base58",
				content = @Content(
					mediaType = MediaType.TEXT_PLAIN,
					schema = @Schema(type = "string")
				)
			)
		}
	)
	@ApiErrors({ApiError.NON_PRODUCTION, ApiError.INVALID_DATA, ApiError.TRANSACTION_INVALID, ApiError.TRANSFORMATION_ERROR, ApiError.REPOSITORY_ISSUE})
	public String buildShieldedPayment(ShieldedPaymentTransactionData transactionData) {
		if (Settings.getInstance().isApiRestricted())
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.NON_PRODUCTION);

		try {
			if (transactionData == null)
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

			return buildUnsignedTransaction(transactionData, TransactionType.SHIELDED_PAYMENT,
					transactionData.getSenderPublicKey(), transactionData.getPayload());
		} catch (TransformationException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.TRANSFORMATION_ERROR, e);
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@POST
	@Path("/build/unshield")
	@Operation(
		summary = "Build raw, unsigned, UNSHIELD transaction",
		requestBody = @RequestBody(
			required = true,
			content = @Content(
				mediaType = MediaType.APPLICATION_JSON,
				schema = @Schema(implementation = UnshieldTransactionData.class)
			)
		),
		responses = {
			@ApiResponse(
				description = "raw, unsigned, UNSHIELD transaction encoded in Base58",
				content = @Content(
					mediaType = MediaType.TEXT_PLAIN,
					schema = @Schema(type = "string")
				)
			)
		}
	)
	@ApiErrors({ApiError.NON_PRODUCTION, ApiError.INVALID_DATA, ApiError.TRANSACTION_INVALID, ApiError.TRANSFORMATION_ERROR, ApiError.REPOSITORY_ISSUE})
	public String buildUnshield(UnshieldTransactionData transactionData) {
		if (Settings.getInstance().isApiRestricted())
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.NON_PRODUCTION);

		try {
			if (transactionData == null)
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

			String recipient = transactionData.getRecipient();
			if (recipient == null || !Crypto.isValidAddress(recipient))
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

			return buildUnsignedTransaction(transactionData, TransactionType.UNSHIELD,
					transactionData.getSenderPublicKey(), transactionData.getPayload());
		} catch (TransformationException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.TRANSFORMATION_ERROR, e);
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	/**
	 * Shared build/validate/serialize path for the shielded transaction categories.
	 * Validates using the same {@link Transaction#isValidUnconfirmed()} rules used for import,
	 * then returns the unsigned transaction bytes (no outer signature) encoded in Base58.
	 */
	private String buildUnsignedTransaction(TransactionData transactionData, TransactionType expectedType,
			byte[] senderPublicKey, byte[] payload) throws TransformationException, DataException {
		if (transactionData == null || transactionData.getType() != expectedType)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

		if (senderPublicKey == null || senderPublicKey.length != Transformer.PUBLIC_KEY_LENGTH)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

		Long fee = transactionData.getFee();
		if (fee == null || fee < 0)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

		if (payload == null || payload.length == 0 || payload.length > QsvpPayload.MAX_PAYLOAD_SIZE)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_DATA);

		// Mirror the sender public key onto the common transaction envelope and ensure the
		// returned bytes are unsigned (the wallet signs locally).
		transactionData.setCreatorPublicKey(senderPublicKey);
		transactionData.setSignature(null);

		try (final Repository repository = RepositoryManager.getRepository()) {
			Transaction transaction = Transaction.fromData(repository, transactionData);

			ValidationResult result = transaction.isValidUnconfirmed();
			if (result != ValidationResult.OK)
				throw TransactionsResource.createTransactionInvalidException(request, result);

			byte[] bytes = TransactionTransformer.toBytes(transactionData);
			return Base58.encode(bytes);
		}
	}

	// Public read-only pool data

	@GET
	@Path("/pool")
	@Operation(
		summary = "Get aggregate Qortal Shielded Value Pool state",
		responses = {
			@ApiResponse(
				description = "shielded pool aggregate state",
				content = @Content(
					mediaType = MediaType.APPLICATION_JSON,
					schema = @Schema(implementation = ShieldedPoolInfo.class)
				)
			)
		}
	)
	@ApiErrors({ApiError.REPOSITORY_ISSUE})
	public ShieldedPoolInfo getPoolInfo() {
		try (final Repository repository = RepositoryManager.getRepository()) {
			ShieldedRepository shieldedRepository = repository.getShieldedRepository();
			ShieldedPoolStateData state = shieldedRepository.getPoolState();
			long commitmentCount = shieldedRepository.getCommitmentCount();

			int protocolVersion = state != null ? state.getProtocolVersion() : ShieldedNative.PROTOCOL_VERSION;
			long poolValue = state != null ? state.getPoolValue() : 0L;
			long treeSize = state != null ? state.getTreeSize() : 0L;
			byte[] currentRoot = state != null ? state.getCurrentRoot() : ShieldedNative.treeDefaultRoot();

			long activationHeight = BlockChain.getInstance().getShieldedValuePoolHeight();
			int blockchainHeight = repository.getBlockRepository().getBlockchainHeight();
			boolean active = (long) blockchainHeight + 1L >= activationHeight;

			return new ShieldedPoolInfo(protocolVersion, poolValue, treeSize, commitmentCount,
					currentRoot, activationHeight, blockchainHeight, active);
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@GET
	@Path("/commitments")
	@Operation(
		summary = "List shielded commitment leaves in position order",
		responses = {
			@ApiResponse(
				description = "shielded commitment leaves",
				content = @Content(
					mediaType = MediaType.APPLICATION_JSON,
					array = @ArraySchema(schema = @Schema(implementation = ShieldedCommitmentInfo.class))
				)
			)
		}
	)
	@ApiErrors({ApiError.INVALID_CRITERIA, ApiError.REPOSITORY_ISSUE})
	public List<ShieldedCommitmentInfo> getCommitments(
			@Parameter(description = "Start position (inclusive)") @QueryParam("from") Long from,
			@Parameter(description = "Maximum number of commitments to return (1-" + MAX_COMMITMENTS_LIMIT + ")") @QueryParam("limit") Integer limit) {
		long fromPosition = from != null ? from : DEFAULT_COMMITMENTS_FROM;
		int commitmentLimit = limit != null ? limit : DEFAULT_COMMITMENTS_LIMIT;

		if (fromPosition < 0 || commitmentLimit < 1 || commitmentLimit > MAX_COMMITMENTS_LIMIT)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);

		try (final Repository repository = RepositoryManager.getRepository()) {
			List<ShieldedCommitmentData> commitments = repository.getShieldedRepository()
					.getCommitments(fromPosition, commitmentLimit);

			return commitments.stream()
					.map(commitment -> new ShieldedCommitmentInfo(commitment.getPosition(),
							commitment.getCmx(), commitment.getTransactionSignature(), commitment.getBlockHeight()))
					.collect(Collectors.toList());
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

}
