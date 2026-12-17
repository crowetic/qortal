package org.qortal.controller.tradebot;

import org.json.JSONArray;
import org.json.JSONObject;
import org.qortal.account.Account;
import org.qortal.asset.Asset;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.DeployAtTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.transaction.DeployAtTransaction;
import org.qortal.utils.Base58;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;

import static org.qortal.controller.tradebot.MoneroTestnetAt.*;

/** Chain-derived testnet order book. Core holds no signing keys or wallet sessions here. */
public final class MoneroOrderBook {
	private static final int PAGE = 25;
	private static final HexFormat HEX = HexFormat.of();

	private MoneroOrderBook() {}

	public static JSONObject page(Repository repo, int offset) throws DataException {
		var orders = new JSONArray();
		var candidates = repo.getATRepository().getATsByFunctionality(offerCodeHash(), true, PAGE, offset, true);
		for (var at : candidates) {
			var signature = repo.getATRepository().getDeploymentSignature(at.getATAddress());
			if (signature == null || !(repo.getTransactionRepository().fromSignature(signature) instanceof DeployAtTransactionData tx))
				continue;
			var order = describe(repo, tx, false);
			if (order != null)
				orders.put(order);
		}
		return new JSONObject().put("market", 3).put("orders", orders).put("next", candidates.size() == PAGE ? offset + PAGE : JSONObject.NULL);
	}

	public static JSONObject describe(Repository repo, DeployAtTransactionData tx, boolean detail) throws DataException {
		String seller = Crypto.toAddress(tx.getCreatorPublicKey());
		var creation = tx.getCreationBytes();
		var terms = offerTerms(creation, seller);
		if (terms == null || tx.getBlockHeight() == null || tx.getBlockHeight() < 1 || tx.getAssetId() != Asset.QORT
				|| tx.getAmount() != terms.qort() + 10_000_000L)
			return null;
		DeployAtTransaction.ensureATAddress(tx);
		String address = tx.getAtAddress();
		var at = repo.getATRepository().fromATAddress(address);
		var state = repo.getATRepository().getLatestATState(address);
		if (at == null || at.getHadFatalError() || at.getIsFrozen() || state == null || state.getStateData() == null)
			return null;
		int tip = repo.getBlockRepository().getBlockchainHeight();
		var evidence = read(state.getStateData());
		int mode = evidence.mode();
		long balance = new Account(repo, address).getConfirmedBalance(Asset.QORT);
		boolean confirmed = tip - tx.getBlockHeight() >= 2;
		if (!detail && (mode != OFFERING || !confirmed || at.getIsFinished()
				|| terms.deadline() - tip <= 150 || balance < terms.qort() + 1_000_000L))
			return null;
		var result = new JSONObject().put("market", terms.market()).put("signature", Base58.encode(tx.getSignature()))
				.put("seller", seller).put("at", address).put("height", tip).put("deadline", terms.deadline())
				.put("qort", BigDecimal.valueOf(terms.qort(), 8).stripTrailingZeros().toPlainString())
				.put("xmr", BigDecimal.valueOf(terms.xmr(), 12).stripTrailingZeros().toPlainString())
				.put("mode", mode).put("balance", Long.toString(balance)).put("deployed", tx.getBlockHeight());
		if (!detail)
			return result;

		var binding = binding(state.getStateData());
		if (at.getIsFinished()) {
			confirmed = tip - state.getHeight() >= 2;
		} else if (mode != OFFERING) {
			var prior = tip > 2 ? repo.getATRepository().getATStateAtHeight(address, tip - 2) : null;
			byte[] bytes = prior == null ? null : prior.getStateData();
			confirmed = bytes != null && read(bytes).mode() == mode && Arrays.equals(binding, binding(bytes))
					&& Arrays.equals(evidence.txid(), read(bytes).txid());
		}
		String buyer = Base58.encode(Arrays.copyOf(binding, 25));
		var messages = new JSONArray();
		// Read the seller separately so unsolicited bids cannot evict the selection.
		if (mode != OFFERING && mode != CANCELLED) {
			for (var msg : repo.getMessageRepository().getMessagesByParticipants(tx.getCreatorPublicKey(), address, 32, 0, false)) {
				var data = msg.getData();
				if (msg.getBlockHeight() != null && msg.getBlockHeight() > 0 && data.length == SELECT_SIZE
						&& Arrays.equals(binding, Arrays.copyOf(data, 128))) {
					result.put("description", new String(data, 128, SELECT_SIZE - 128, StandardCharsets.US_ASCII).trim());
					break;
				}
			}
		}
		if (mode == OFFERING || mode == LOCKED) {
			// Filter at the repository boundary. Unrelated bids must not push a
			// confirmed deposit out of the selected buyer's receipt window.
			var owner = mode == LOCKED ? repo.getAccountRepository().getAccount(buyer) : null;
			byte[] sender = owner == null ? null : owner.getPublicKey();
			if (mode == LOCKED && sender == null)
				return null;
			for (var msg : repo.getMessageRepository().getMessagesByParticipants(sender, address, 64, 0, true)) {
				if (msg.getBlockHeight() == null || msg.getBlockHeight() < tx.getBlockHeight()
						|| tip - msg.getBlockHeight() < 2 || msg.isEncrypted() || msg.isText())
					continue;
				String from = Crypto.toAddress(msg.getCreatorPublicKey());
				var data = msg.getData();
				if (mode == OFFERING && data.length >= 550 && data.length <= 700 && data[0] == 'q')
					messages.put(new JSONObject().put("from", from).put("ticket", new String(data, StandardCharsets.US_ASCII)));
				if (mode == LOCKED && from.equals(buyer) && data.length == 33 && data[0] == 2)
					messages.put(new JSONObject().put("from", from).put("receipt", HEX.formatHex(data, 1, 33)));
			}
		}
		long paid = mode == PAID && at.getIsFinished()
				? paidToAddress(repo, address, buyer, state.getHeight()) : 0L;
		return result.put("confirmed", confirmed).put("finished", at.getIsFinished()).put("messages", messages)
				.put("creation", HEX.formatHex(creation)).put("binding", HEX.formatHex(binding))
				.put("amount", Long.toString(tx.getAmount())).put("paid", Long.toString(paid))
				.put("txid", HEX.formatHex(evidence.txid())).put("witness", HEX.formatHex(evidence.witness()));
	}
}
