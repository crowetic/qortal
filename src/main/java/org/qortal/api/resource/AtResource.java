package org.qortal.api.resource;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.ciyam.at.MachineState;
import org.qortal.api.ApiError;
import org.qortal.api.ApiErrors;
import org.qortal.api.ApiException;
import org.qortal.api.ApiExceptionFactory;
import org.qortal.api.model.AtCreationRequest;
import org.qortal.crosschain.BitcoinACCTv3;
import org.qortal.crosschain.DigibyteACCTv3;
import org.qortal.crosschain.DogecoinACCTv3;
import org.qortal.crosschain.LitecoinACCTv3;
import org.qortal.crosschain.PirateChainACCTv3;
import org.qortal.crosschain.RavencoinACCTv3;
import org.qortal.data.at.ATData;
import org.qortal.block.BlockChain;
import org.qortal.controller.tradebot.MoneroTestnetAt;
import org.qortal.account.Account;
import org.qortal.asset.Asset;
import org.qortal.crypto.Crypto;
import org.json.JSONObject;
import org.qortal.controller.tradebot.MoneroOrderBook;
import java.util.HexFormat;
import org.qortal.data.at.ATDataDisplayDetail;
import org.qortal.data.at.ATStateData;
import org.qortal.data.transaction.DeployAtTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.transaction.DeployAtTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.transform.TransformationException;
import org.qortal.transform.transaction.DeployAtTransactionTransformer;
import org.qortal.utils.Base58;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.*;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


@Path("/at")
@Tag(name = "Automated Transactions")
public class AtResource {
	private static final Logger logger = LoggerFactory.getLogger(AtResource.class);

	@Context
	HttpServletRequest request;

	private void requireXmrTestnet() {
		if (!Settings.getInstance().isTestNet() || !BlockChain.getInstance().isTestChain()
				|| BlockChain.getInstance().getAtValidateHeight() != Integer.MAX_VALUE)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);
	}

	@GET
	@Path("/xmr/orders")
	@Produces(MediaType.APPLICATION_JSON)
	@Operation(summary = "Confirmed, unfilled QORT sell orders on the open XMR test chain")
	public String xmrOrders(@QueryParam("offset") @DefaultValue("0") int offset) {
		requireXmrTestnet();
		if (offset < 0 || offset > 1000000)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);
		try (Repository repo = RepositoryManager.getRepository()) {
			return MoneroOrderBook.page(repo, offset).toString();
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	/** Public chain evidence only. Never accept a private wallet key or spend share here. */
	@GET
	@Path("/xmr/{signature}")
	@Produces(MediaType.APPLICATION_JSON)
	@Operation(summary = "Inspect a confirmed matched XMR deployment on the open trading test chain")
	public String xmrTestnetState(@PathParam("signature") String signature) {
		requireXmrTestnet();
		byte[] id;
		try {
			if (signature == null || signature.length() < 64 || signature.length() > 88)
				throw new NumberFormatException();
			id = Base58.decode(signature);
			if (id.length != 64)
				throw new NumberFormatException();
		} catch (NumberFormatException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_SIGNATURE);
		}
		try (Repository repo = RepositoryManager.getRepository()) {
			if (!(repo.getTransactionRepository().fromSignature(id) instanceof DeployAtTransactionData deploy)
					|| deploy.getBlockHeight() == null || deploy.getBlockHeight() < 1 || deploy.getAssetId() != 0)
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.TRANSACTION_UNKNOWN);
			String seller = Crypto.toAddress(deploy.getCreatorPublicKey());
			if (!MoneroTestnetAt.isProgram(deploy.getCreationBytes(), seller)) {
				var order = MoneroOrderBook.describe(repo, deploy, true);
				if (order != null)
					return order.toString();
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);
			}
			DeployAtTransaction.ensureATAddress(deploy);
			String address = deploy.getAtAddress();
			ATData at = repo.getATRepository().fromATAddress(address);
			ATStateData state = repo.getATRepository().getLatestATState(address);
			if (at == null || state == null || state.getStateData() == null || at.getHadFatalError() || at.getIsFrozen())
				throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);
			var evidence = MoneroTestnetAt.read(state.getStateData());
			int height = repo.getBlockRepository().getBlockchainHeight();
			boolean confirmed = switch (evidence.mode()) {
				case MoneroTestnetAt.LOCKED -> height - deploy.getBlockHeight() >= 2;
				case MoneroTestnetAt.READY -> {
					var prior = repo.getATRepository().getATStateAtHeight(address, height - 2);
					if (prior == null || prior.getStateData() == null)
						yield false;
					var then = MoneroTestnetAt.read(prior.getStateData());
					yield then.mode() == evidence.mode() && java.util.Arrays.equals(then.txid(), evidence.txid());
				}
				case MoneroTestnetAt.PAID, MoneroTestnetAt.REFUNDED -> at.getIsFinished() && height - state.getHeight() >= 2;
				default -> false;
			};
			var hex = HexFormat.of();
			long paid = at.getIsFinished()
					? MoneroTestnetAt.paidToBuyer(repo, address, deploy.getCreationBytes(), state.getHeight()) : 0L;
			long balance = new Account(repo, address).getConfirmedBalance(Asset.QORT);
			return new JSONObject().put("at", address).put("seller", seller)
					.put("paid", Long.toString(paid)).put("balance", Long.toString(balance))
					.put("description", deploy.getDescription()).put("amount", Long.toString(deploy.getAmount()))
					.put("creation", hex.formatHex(deploy.getCreationBytes())).put("mode", evidence.mode())
					.put("txid", hex.formatHex(evidence.txid())).put("witness", hex.formatHex(evidence.witness()))
					.put("finished", at.getIsFinished()).put("deployed", deploy.getBlockHeight())
					.put("updated", state.getHeight()).put("height", height).put("confirmed", confirmed).toString();
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@GET
	@Path("/byfunction/{codehash}")
	@Operation(
		summary = "Find automated transactions with matching functionality (code hash)",
		responses = {
			@ApiResponse(
				description = "automated transactions",
				content = @Content(
					array = @ArraySchema(
						schema = @Schema(
							implementation = ATData.class
						)
					)
				)
			)
		}
	)
	@ApiErrors({
		ApiError.INVALID_CRITERIA, ApiError.REPOSITORY_ISSUE
	})
	public List<ATData> getByFunctionality(
			@PathParam("codehash")
			String codeHash58,
			@Parameter(description = "whether to include ATs that can run, or not, or both (if omitted)")
			@QueryParam("isExecutable")
			Boolean isExecutable,
			@Parameter( ref = "limit") @QueryParam("limit") Integer limit,
			@Parameter( ref = "offset" ) @QueryParam("offset") Integer offset,
			@Parameter( ref = "reverse" ) @QueryParam("reverse") Boolean reverse) {
		// Decode codeHash
		byte[] codeHash;
		try {
			codeHash = Base58.decode(codeHash58);
		} catch (NumberFormatException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA, e);
		}

		// codeHash must be present and have correct length
		if (codeHash == null || codeHash.length != 32)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);

		// Impose a limit on 'limit'
		if (limit != null && limit > 100)
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.INVALID_CRITERIA);

		try (final Repository repository = RepositoryManager.getRepository()) {
			return repository.getATRepository().getATsByFunctionality(codeHash, isExecutable, limit, offset, reverse);
		} catch (ApiException e) {
			throw e;
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@GET
	@Path("/{ataddress}")
	@Operation(
		summary = "Fetch info associated with AT address",
		responses = {
			@ApiResponse(
				description = "automated transaction",
				content = @Content(
					schema = @Schema(implementation = ATData.class)
				)
			)
		}
	)
	@ApiErrors({
		ApiError.REPOSITORY_ISSUE
	})
	public ATData getByAddress(@PathParam("ataddress") String atAddress) {
		try (final Repository repository = RepositoryManager.getRepository()) {
			return repository.getATRepository().fromATAddress(atAddress);
		} catch (ApiException e) {
			throw e;
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@GET
	@Path("/executables")
	@Operation(
			summary = "Fetch info for all executable AT's",
			responses = {
					@ApiResponse(
							description = "all executable automated transactions",
							content = @Content(
									array = @ArraySchema(
											schema = @Schema(
													implementation = ATDataDisplayDetail.class
											)
									)
							)
					)
			}
	)
	@ApiErrors({
			ApiError.REPOSITORY_ISSUE
	})
	public List<ATDataDisplayDetail> getAllExecutableATs() {

		List<ATDataDisplayDetail> details = new ArrayList<>();

		Map<String, String> atNameByHash = new HashMap<>();

		atNameByHash.put("9gS2L74FdaG3zuEeYv815xVyHkhvLguq7ZGD6pf24i8F", "q-fund version 1 - refund");
		atNameByHash.put("HaqJBVVr9gZqgARZ5UZd7EU9ybyvVK2fCo9sx3gMMFsr", "q-fund version 2 - no refund");
		atNameByHash.put("GA2GF79hfJeTy1TezS4sUZWS4vxJKs4qqwJ49h3NN8H9", "lottery");
		atNameByHash.put(Base58.encode(LitecoinACCTv3.CODE_BYTES_HASH), LitecoinACCTv3.NAME);
		atNameByHash.put(Base58.encode(BitcoinACCTv3.CODE_BYTES_HASH), BitcoinACCTv3.NAME);
		atNameByHash.put(Base58.encode(DogecoinACCTv3.CODE_BYTES_HASH), DogecoinACCTv3.NAME);
		atNameByHash.put(Base58.encode(DigibyteACCTv3.CODE_BYTES_HASH), DigibyteACCTv3.NAME);
		atNameByHash.put(Base58.encode(RavencoinACCTv3.CODE_BYTES_HASH), RavencoinACCTv3.NAME);
		atNameByHash.put(Base58.encode(PirateChainACCTv3.CODE_BYTES_HASH), PirateChainACCTv3.NAME);
		atNameByHash.put("5xwLAjTo1RyKLQS5gM1TvUvDR53H2ARCGyNwyyGcDp4q", "escrow v1-lite");

		try (final Repository repository = RepositoryManager.getRepository()) {
			List<ATData> allExecutableATs = repository.getATRepository().getAllExecutableATs();

			for( ATData executableAT : allExecutableATs) {
				executableAT.getCodeHash();

				String codeHash58 = Base58.encode(executableAT.getCodeHash());

				details.add(
					new ATDataDisplayDetail(
						executableAT.getATAddress(),
						executableAT.getCreatorPublicKey(),
						executableAT.getCreation(),
						executableAT.getIsSleeping(),
						executableAT.getIsFinished(),
						executableAT.getHadFatalError(),
						executableAT.getIsFrozen(),
						executableAT.getFrozenBalance(),
						codeHash58,
							atNameByHash.getOrDefault(codeHash58, "-")
					)
				);
			}

			return details;
		} catch (ApiException e) {
			throw e;
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@GET
	@Path("/{ataddress}/data")
	@Operation(
		summary = "Fetch data segment associated with AT address",
		responses = {
			@ApiResponse(
				description = "automated transaction",
				content = @Content(
					schema = @Schema(implementation = byte[].class)
				)
			)
		}
	)
	@ApiErrors({
		ApiError.REPOSITORY_ISSUE
	})
	public byte[] getDataByAddress(@PathParam("ataddress") String atAddress) {
		try (final Repository repository = RepositoryManager.getRepository()) {
			ATStateData atStateData = repository.getATRepository().getLatestATState(atAddress);
			byte[] stateData = atStateData.getStateData();

			byte[] dataBytes = MachineState.extractDataBytes(stateData);

			return dataBytes;
		} catch (ApiException e) {
			throw e;
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

	@POST
	@Path("/create")
	@Operation(
			summary = "Create base58-encoded AT creation bytes from the provided parameters",
			requestBody = @RequestBody(
					required = true,
					content = @Content(
							mediaType = MediaType.APPLICATION_JSON,
							schema = @Schema(
									implementation = AtCreationRequest.class
							)
					)
			),
			responses = {
					@ApiResponse(
							description = "AT creation bytes suitable for use in a DEPLOY_AT transaction",
							content = @Content(
									mediaType = MediaType.TEXT_PLAIN,
									schema = @Schema(
											type = "string"
									)
							)
					)
			}
	)
	public String create(AtCreationRequest atCreationRequest) {
		if (atCreationRequest.getCiyamAtVersion() < 2) {
			throw ApiExceptionFactory.INSTANCE.createCustomException(request, ApiError.INVALID_CRITERIA, "ciyamAtVersion must be at least 2");
		}
		if (atCreationRequest.getCodeBytes() == null) {
			throw ApiExceptionFactory.INSTANCE.createCustomException(request, ApiError.INVALID_CRITERIA, "Valid codeBytesBase64 must be supplied");
		}
		if (atCreationRequest.getDataBytes() == null) {
			throw ApiExceptionFactory.INSTANCE.createCustomException(request, ApiError.INVALID_CRITERIA, "Valid dataBytesBase64 must be supplied");
		}

		byte[] creationBytes = MachineState.toCreationBytes(
				atCreationRequest.getCiyamAtVersion(),
				atCreationRequest.getCodeBytes(),
				atCreationRequest.getDataBytes(),
				atCreationRequest.getNumCallStackPages(),
				atCreationRequest.getNumUserStackPages(),
				atCreationRequest.getMinActivationAmount()
		);
		return Base58.encode(creationBytes);
	}
	@POST
	@Operation(
		summary = "Build raw, unsigned, DEPLOY_AT transaction",
		requestBody = @RequestBody(
			required = true,
			content = @Content(
				mediaType = MediaType.APPLICATION_JSON,
				schema = @Schema(
					implementation = DeployAtTransactionData.class
				)
			)
		),
		responses = {
			@ApiResponse(
				description = "raw, unsigned, DEPLOY_AT transaction encoded in Base58",
				content = @Content(
					mediaType = MediaType.TEXT_PLAIN,
					schema = @Schema(
						type = "string"
					)
				)
			)
		}
	)
	@ApiErrors({ApiError.NON_PRODUCTION, ApiError.TRANSACTION_INVALID, ApiError.TRANSFORMATION_ERROR, ApiError.REPOSITORY_ISSUE})
	public String createDeployAt(DeployAtTransactionData transactionData) {
		if (Settings.getInstance().isApiRestricted())
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.NON_PRODUCTION);

		try (final Repository repository = RepositoryManager.getRepository()) {
			Transaction transaction = Transaction.fromData(repository, transactionData);

			ValidationResult result = transaction.isValidUnconfirmed();
			if (result != ValidationResult.OK)
				throw TransactionsResource.createTransactionInvalidException(request, result);

			byte[] bytes = DeployAtTransactionTransformer.toBytes(transactionData);
			return Base58.encode(bytes);
		} catch (TransformationException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.TRANSFORMATION_ERROR, e);
		} catch (DataException e) {
			throw ApiExceptionFactory.INSTANCE.createException(request, ApiError.REPOSITORY_ISSUE, e);
		}
	}

}
