package org.qortal.crosschain;

import java.util.Arrays;
import java.util.concurrent.locks.ReentrantLock;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.controller.Controller;
import org.qortal.crypto.Crypto;
import org.qortal.data.at.ATData;
import org.qortal.data.crosschain.CrossChainTradeData;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.transaction.MessageTransaction;
import org.qortal.transaction.Transaction.ValidationResult;

/** Local trade safety policy. Never changes AT execution or the stored mode. */
public final class TradeBacking {
	private TradeBacking() {}

	public static final int MIN_TIMEOUT_MINUTES = 60;
	public static final int MAX_TIMEOUT_MINUTES = 1440;
	public static final int MIN_REDEMPTION_BLOCKS = 10;

	public static boolean validTimeout(int minutes) {
		return minutes >= MIN_TIMEOUT_MINUTES && minutes <= MAX_TIMEOUT_MINUTES;
	}

	/** The existing HTLC implementation stores epoch seconds in a signed int. */
	public static int newLockTime(Long nowMillis, int minutes) {
		if (nowMillis == null || nowMillis <= 0 || !validTimeout(minutes))
			return 0;
		long deadline = nowMillis / 1000L + minutes * 60L;
		return deadline <= Integer.MAX_VALUE ? (int) deadline : 0;
	}

	/** Do not hand out or broadcast funding that a seller would already refuse. */
	public static boolean canFund(CrossChainTradeData offer, Integer lockSeconds, Long nowMillis) {
		return lockSeconds != null && nowMillis != null && canLock(offer, nowMillis, lockSeconds, nowMillis);
	}

	/**
	 * The AT receives roughly half the interval from the buyer's message to lock A.
	 * Allow funding/confirmation to consume at most one quarter of the advertised
	 * lifetime, leaving at least another quarter for the seller to collect.
	 * Check both clocks before narrowing the wire value and again before submission.
	 */
	public static boolean canLock(CrossChainTradeData trade, long messageMillis, long lockSeconds, Long nowMillis) {
		if (trade == null || !trade.constantsVerified || trade.mode != AcctMode.OFFERING
				|| !validTimeout(trade.tradeTimeout) || nowMillis == null || nowMillis <= 0 || messageMillis <= 0
				|| lockSeconds <= 0 || lockSeconds > Integer.MAX_VALUE)
			return false;
		long duration = trade.tradeTimeout * 60L;
		long fromMessage = lockSeconds - messageMillis / 1000L;
		long remaining = lockSeconds - nowMillis / 1000L;
		long minimum = duration * 3 / 4;
		return fromMessage >= minimum && fromMessage <= duration
				&& remaining >= minimum && remaining <= duration;
	}

	// Allow a full execution round for locking and another for redemption.
	// Recheck at redemption because intervening execution can consume more fees.
	public static boolean covers(long balance, long payment, int rounds) {
		BlockChain.CiyamAtSettings fees = BlockChain.getInstance().getCiyamAtSettings();
		return payment > 0 && balance >= payment && rounds > 0 && fees.maxStepsPerRound > 0
				&& fees.feePerStep >= 0 && (balance - payment) / rounds / fees.maxStepsPerRound >= fees.feePerStep;
	}

	public static boolean usable(ATData at, CrossChainTradeData trade, AcctMode required) {
		return at != null && at.getAssetId() == Asset.QORT && !at.getIsFinished() && !at.getHadFatalError() && !at.getIsFrozen()
				&& trade != null && trade.constantsVerified && trade.mode == required && trade.expectedForeignAmount > 0
				&& (required != AcctMode.OFFERING || validTimeout(trade.tradeTimeout))
				&& at.getATAddress().equals(trade.qortalAtAddress)
				&& (required == AcctMode.OFFERING || required == AcctMode.TRADING)
				&& covers(trade.qortBalance, trade.qortAmount, required == AcctMode.OFFERING ? 2 : 1);
	}

	/** Re-read the AT and confirmed balance rather than trusting the listing snapshot. */
	public static boolean currentOffer(Repository repository, ACCT acct, CrossChainTradeData offer) throws DataException {
		if (offer == null || offer.mode != AcctMode.OFFERING || offer.qortalAtAddress == null)
			return false;
		ATData at = repository.getATRepository().fromATAddress(offer.qortalAtAddress);
		if (at == null || !Arrays.equals(at.getCodeHash(), acct.getCodeBytesHash()))
			return false;
		CrossChainTradeData current = acct.populateTradeData(repository, at);
		return usable(at, current, AcctMode.OFFERING) && current.qortAmount == offer.qortAmount
				&& current.expectedForeignAmount == offer.expectedForeignAmount
				&& current.tradeTimeout == offer.tradeTimeout
				&& java.util.Objects.equals(current.qortalCreatorTradeAddress, offer.qortalCreatorTradeAddress)
				&& Arrays.equals(current.hashOfSecretB, offer.hashOfSecretB)
				&& Arrays.equals(current.creatorForeignPKH, offer.creatorForeignPKH);
	}

	// Leave time for delayed inclusion, AT execution and a short reorganization.
	// Refund takes precedence at equality. Recheck under the chain lock before import.
	public static boolean hasRedemptionWindow(Repository repository, CrossChainTradeData trade) throws DataException {
		if (trade == null || trade.tradeRefundHeight == null)
			return false;
		int tip = repository.getBlockRepository().getBlockchainHeight();
		return tip > 0 && (long) trade.tradeRefundHeight - tip >= MIN_REDEMPTION_BLOCKS;
	}

	/** Called after discarding repository changes. Keep the final check and import on the same tip. */
	public static ValidationResult submitRedemption(Repository repository, TradeBotData buyer,
			MessageTransaction message) throws DataException {
		return submitChecked(message, () -> canRedeem(repository, buyer));
	}

	/** Legacy manual endpoints have a signed request instead of a saved buyer record. */
	public static ValidationResult submitManualRedemption(Repository repository, ACCT acct,
			CrossChainTradeData expected, String partner, byte[] secret, MessageTransaction message) throws DataException {
		return submitChecked(message, () -> {
			ATData at = repository.getATRepository().fromATAddress(expected.qortalAtAddress);
			if (at == null || !Arrays.equals(at.getCodeHash(), acct.getCodeBytesHash()))
				return false;
			CrossChainTradeData trade = acct.populateTradeData(repository, at);
			return usable(at, trade, AcctMode.TRADING) && partner.equals(trade.qortalPartnerAddress)
					&& trade.qortAmount == expected.qortAmount && trade.expectedForeignAmount == expected.expectedForeignAmount
					&& Arrays.equals(Crypto.hash160(secret), trade.hashOfSecretA)
					&& hasRedemptionWindow(repository, trade);
		});
	}

	@FunctionalInterface
	private interface RedemptionCheck {
		boolean valid() throws DataException;
	}

	private static ValidationResult submitChecked(MessageTransaction message, RedemptionCheck check) throws DataException {
		ReentrantLock lock = Controller.getInstance().getBlockchainLock();
		lock.lock();
		try {
			if (!check.valid())
				return ValidationResult.INVALID_AT_TRANSACTION;
			return message.importAsUnconfirmed();
		} finally {
			lock.unlock();
		}
	}

	public static boolean canRedeem(Repository repository, TradeBotData buyer) throws DataException {
		ATData at = repository.getATRepository().fromATAddress(buyer.getAtAddress());
		if (at == null)
			return false;
		ACCT acct = SupportedBlockchain.getAcctByCodeHash(at.getCodeHash());
		if (acct == null)
			return false;
		CrossChainTradeData trade = acct.populateTradeData(repository, at);
		return usable(at, trade, AcctMode.TRADING) && trade.qortAmount == buyer.getQortAmount()
				&& trade.expectedForeignAmount == buyer.getForeignAmount()
				&& trade.hashOfSecretA != null && Arrays.equals(trade.hashOfSecretA, buyer.getHashOfSecret())
				&& trade.lockTimeA != null && trade.lockTimeA.equals(buyer.getLockTimeA())
				&& buyer.getTradeNativeAddress().equals(trade.qortalPartnerAddress)
				&& hasRedemptionWindow(repository, trade);
	}
}
