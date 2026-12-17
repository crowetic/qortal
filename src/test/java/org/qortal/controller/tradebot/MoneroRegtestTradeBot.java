package org.qortal.controller.tradebot;

import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.util.Arrays;
import java.util.HexFormat;

import static org.qortal.controller.tradebot.MoneroRegtestAt.*;

/**
 * Two isolated test actors. Each poll reloads a TradeBotStates row. The caller
 * supplies a fresh observation from its own joint-address scanner. Never wire
 * this experiment to TradeBot.getInstance(), live keys or an HTTP endpoint.
 */
final class MoneroRegtestTradeBot {
	enum Role { SELLER, BUYER }
	enum Phase { WAIT_DEPOSIT, WAIT_READY, READY_SENT, CLAIM_SENT, REFUND_SENT, PAID_QORT, REFUNDED_QORT, HOLD }

	record Deposit(String txid, byte[] joint, long amount, int confirmations, boolean unlocked) {}

	private static final String NAME = "MoneroRegtest";
	private final Repository repository;
	private final PrivateKeyAccount account;
	private final String at;
	private final Role role;

	MoneroRegtestTradeBot(Repository repository, PrivateKeyAccount account, String at, Role role) {
		if (!BlockChain.getInstance().isTestChain())
			throw new IllegalStateException("Test chain only");
		this.repository = repository;
		this.account = account;
		this.at = at;
		this.role = role;
	}

	void register(byte[] share, byte[] joint, long qort, long xmr, int deadline) throws DataException {
		if (repository.getCrossChainRepository().getTradeBotData(account.getPrivateKey()) != null)
			throw new IllegalStateException("Duplicate test actor");
		// The fixture uses a fresh in-memory repository and synthetic test keys.
		var row = new TradeBotData(account.getPrivateKey(), NAME, "", 0, account.getAddress(), at,
				System.currentTimeMillis(), qort, account.getPublicKey(), Crypto.hash160(account.getPublicKey()),
				account.getAddress(), share, Crypto.digest(share), "XMR", joint, Crypto.hash160(joint),
				xmr, null, null, deadline, joint);
		save(row, Phase.WAIT_DEPOSIT);
	}

	private void save(TradeBotData row, Phase phase) throws DataException {
		row.setState(role.name() + "_" + phase.name());
		row.setStateValue(phase.ordinal());
		row.setTimestamp(System.currentTimeMillis());
		repository.getCrossChainRepository().save(row);
		repository.saveChanges();
	}

	TradeBotData load() throws DataException {
		var row = repository.getCrossChainRepository().getTradeBotData(account.getPrivateKey());
		if (row == null || !NAME.equals(row.getAcctName()) || !at.equals(row.getAtAddress())
				|| !row.getState().startsWith(role.name() + "_"))
			throw new IllegalStateException("Missing or mismatched actor");
		return row;
	}

	Phase phase() throws DataException {
		return Phase.values()[load().getStateValue()];
	}

	// Persist intent before returning any message. A restart or an orphan must
	// never trigger a second disclosure or a switch to the other payout.
	byte[] progress(Deposit observation) throws DataException {
		return progress(observation, false);
	}

	byte[] cancelBeforeFunding() throws DataException {
		if (role != Role.SELLER || phase() != Phase.WAIT_DEPOSIT)
			return null;
		return progress(null, true);
	}

	private byte[] progress(Deposit observation, boolean cancel) throws DataException {
		var row = load();
		Phase phase = Phase.values()[row.getStateValue()];
		if (phase == Phase.HOLD)
			return null;
		var state = repository.getATRepository().getLatestATState(at);
		var contract = repository.getATRepository().fromATAddress(at);
		if (state == null || contract == null || contract.getHadFatalError() || contract.getIsFrozen()
				|| !MoneroRegtestAt.matches(state.getStateData(), row, role == Role.SELLER)) {
			save(row, Phase.HOLD);
			return null;
		}
		var lock = MoneroRegtestAt.read(state.getStateData());
		if (contract.getIsFinished() != (lock.mode() == PAID || lock.mode() == REFUNDED)) {
			save(row, Phase.HOLD);
			return null;
		}
		int height = repository.getBlockRepository().getBlockchainHeight();
		boolean expired = height + 1 >= row.getLockTimeA();
		boolean funded = observation != null && observation.txid() != null
				&& observation.txid().matches("[0-9a-f]{64}") && !observation.txid().equals("0".repeat(64))
				&& Arrays.equals(observation.joint(), row.getReceivingAccountInfo())
				&& observation.amount() == row.getForeignAmount() && observation.confirmations() >= 10
				&& observation.unlocked();
		// Check the original funding reference even after expiry and on a
		// same-mode replacement of a previously accepted payout.
		if ((lock.mode() == READY || lock.mode() == PAID) && row.getFundingTxid() != null
				&& !row.getFundingTxid().equals(HexFormat.of().formatHex(lock.txid()))) {
			save(row, Phase.HOLD);
			return null;
		}
		if (phase == Phase.PAID_QORT || phase == Phase.REFUNDED_QORT) {
			if (lock.mode() != (phase == Phase.PAID_QORT ? PAID : REFUNDED))
				save(row, Phase.HOLD);
			return null;
		}
		if (lock.mode() == PAID || lock.mode() == REFUNDED) {
			boolean conflict = lock.mode() == PAID
					? phase == Phase.REFUND_SENT || row.getFundingTxid() == null
					: phase == Phase.CLAIM_SENT;
			save(row, conflict ? Phase.HOLD : lock.mode() == PAID ? Phase.PAID_QORT : Phase.REFUNDED_QORT);
			return null;
		}
		if (phase == Phase.CLAIM_SENT || phase == Phase.REFUND_SENT)
			return null;
		if (row.getFundingTxid() != null && (!funded || !row.getFundingTxid().equals(observation.txid()))) {
			save(row, Phase.HOLD);
			return null;
		}
		if (lock.mode() == READY && row.getFundingTxid() == null
				&& (!funded || !observation.txid().equals(HexFormat.of().formatHex(lock.txid())))) {
			save(row, Phase.HOLD);
			return null;
		}
		if (expired || (cancel && lock.mode() == LOCKED)) {
			if (role == Role.SELLER) {
				save(row, Phase.REFUND_SENT);
				return row.getSecret();
			}
			return null;
		}
		if (!funded)
			return null;
		if (phase == Phase.WAIT_DEPOSIT) {
			row.setFundingTxid(observation.txid());
			save(row, Phase.WAIT_READY);
		}
		byte[] txid = HexFormat.of().parseHex(observation.txid());
		// Reserve one block to include each message and one to execute it.
		if (role == Role.SELLER && lock.mode() == LOCKED && phase != Phase.READY_SENT
				&& height + 4 < row.getLockTimeA()) {
			save(row, Phase.READY_SENT);
			return txid;
		}
		if (role == Role.BUYER && lock.mode() == READY && height + 2 < row.getLockTimeA()) {
			save(row, Phase.CLAIM_SENT);
			return row.getSecret();
		}
		return null;
	}
}
