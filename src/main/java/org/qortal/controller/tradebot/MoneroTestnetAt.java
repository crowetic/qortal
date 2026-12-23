package org.qortal.controller.tradebot;

import org.ciyam.at.API;
import org.ciyam.at.MachineState;
import org.ciyam.at.Timestamp;
import org.qortal.at.QortalFunctionCode;
import org.qortal.crypto.Crypto;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.utils.Base58;
import org.qortal.asset.Asset;
import org.qortal.data.transaction.ATTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.ciyam.at.FunctionCode.*;
import static org.ciyam.at.OpCode.*;

/**
 * Matched QORT/XMR AT for the open trading test chain. Neither the VM nor this
 * decoder verifies a Monero deposit. The seller authorizes its exact txid,
 * then the buyer may reveal the claim witness. The seller must remain able to
 * publish the refund witness. This is not a mainnet ACCT registration.
 */
public final class MoneroTestnetAt {
	// Version 3 separates buyer selection from the point where a deposit may be at risk.
	public static final int RESERVED = 6, EXPIRED = 7;
	public static final int OFFERING = 4, CANCELLED = 5, SELECT_SIZE = 1328;
	public static final int LOCKED = 0, READY = 1, PAID = 2, REFUNDED = 3;
	private static final int SELLER = 0, BUYER = 4, CLAIM_HASH = 8, REFUND_HASH = 12, JOINT = 16;
	private static final int QORT = 20, XMR = 21, DEADLINE = 22, TYPE = 23, SIZE = 24;
	private static final int SENDER_PTR = 25, DATA_PTR = 26, CLAIM_PTR = 27, REFUND_PTR = 28, BUYER_PTR = 29;
	private static final int SENDER = 30, DATA = 34, TXID = 38, MODE = 42, CURSOR = 43, NOW = 44, TEMP = 45;

	private static final int WAKE_HEIGHT = TEMP + 1;
	private static final int LINK_PTR = WAKE_HEIGHT + 1, LINK = LINK_PTR + 1;

	static final int CLAIM_COMMITTED = 8, BUYER_READY = 9;
	// Only the intent candidate stores these four pairs to fit the 1024-byte code limit.
	private static final int COPY_TABLE = WAKE_HEIGHT + 1;

	private enum Program {
		MATCHED, OFFER_V2, OFFER_V3, SLEEPING, CLAIM_INTENT, PAIRED, LINKED;

		boolean sleeps() {
			return this == SLEEPING || this == CLAIM_INTENT || this == PAIRED || this == LINKED;
		}
	}

	public record State(int mode, byte[] txid, byte[] witness) {}

	static boolean matches(byte[] state, TradeBotData row, boolean seller) {
		ByteBuffer b = ByteBuffer.wrap(state).slice(MachineState.HEADER_LENGTH, (TEMP + 1) * 8);
		byte[] address = new byte[32], hash = new byte[32], joint = new byte[32];
		b.get((seller ? SELLER : BUYER) * 8, address);
		b.get((seller ? REFUND_HASH : CLAIM_HASH) * 8, hash);
		b.get(JOINT * 8, joint);
		return Arrays.equals(address, Arrays.copyOf(Base58.decode(row.getTradeNativeAddress()), 32))
				&& Arrays.equals(hash, row.getHashOfSecret())
				&& Arrays.equals(joint, row.getReceivingAccountInfo())
				&& b.getLong(QORT * 8) == row.getQortAmount()
				&& b.getLong(XMR * 8) == row.getForeignAmount()
				&& b.getLong(DEADLINE * 8) == Timestamp.toLong(row.getLockTimeA() - 1, 0);
	}

	public static State read(byte[] state) {
		ByteBuffer b = ByteBuffer.wrap(state).slice(MachineState.HEADER_LENGTH, (TEMP + 1) * 8);
		int mode = Math.toIntExact(b.getLong(MODE * 8));
		byte[] txid = new byte[32], witness = new byte[32];
		b.get(TXID * 8, txid);
		if (mode == PAID || mode == REFUNDED)
			b.get(DATA * 8, witness);
		return new State(mode, txid, witness);
	}

	/** Confirm actual QORT movement independently of the contract's mode flag. */
	public static long paidToBuyer(Repository repo, String address, byte[] creation, int height) throws DataException {
		int start = creation.length - (TEMP + 1) * 8 + BUYER * 8;
		return paidToAddress(repo, address, Base58.encode(Arrays.copyOfRange(creation, start, start + 25)), height);
	}

	static long paidToAddress(Repository repo, String address, String buyer, int height) throws DataException {
		var block = repo.getBlockRepository().fromHeight(height);
		if (block == null) return 0L;
		long total = 0L;
		for (var transaction : repo.getBlockRepository().getTransactionsFromSignature(block.getSignature()))
			if (transaction instanceof ATTransactionData payment && address.equals(payment.getATAddress())
					&& buyer.equals(payment.getRecipient()) && payment.getAmount() != null
					&& payment.getAssetId() != null && payment.getAssetId() == Asset.QORT)
				total = Math.addExact(total, payment.getAmount());
		return total;
	}

	/** Verify the entire creation program before interpreting any live state. */
	public static boolean isProgram(byte[] bytes, String creator) {
		if (bytes == null || bytes.length < (TEMP + 1) * 8)
			return false;
		try {
			ByteBuffer b = ByteBuffer.wrap(bytes, bytes.length - (TEMP + 1) * 8, (TEMP + 1) * 8).slice();
			byte[] buyer = new byte[25], claim = new byte[32], refund = new byte[32], joint = new byte[32];
			b.get(BUYER * 8, buyer).get(CLAIM_HASH * 8, claim).get(REFUND_HASH * 8, refund).get(JOINT * 8, joint);
			int deadline = (int) (b.getLong(DEADLINE * 8) >>> 32) + 1;
			return Arrays.equals(bytes, create(creator, Base58.encode(buyer), claim, refund, joint,
					b.getLong(QORT * 8), b.getLong(XMR * 8), deadline));
		} catch (Exception e) {
			return false;
		}
	}

	public static byte[] create(String seller, String buyer, byte[] claim, byte[] refund, byte[] joint,
			long qort, long xmr, int deadline) throws Exception {
		return matched(seller, buyer, claim, refund, joint, qort, xmr, deadline, Program.MATCHED);
	}

	/** Offline matched trade. Both wallets acknowledge the same deposit before disclosure. */
	static byte[] pairedTrade(String seller, String buyer, byte[] claim, byte[] refund, byte[] joint,
			long qort, long xmr, int deadline) throws Exception {
		return matched(seller, buyer, claim, refund, joint, qort, xmr, deadline, Program.PAIRED);
	}

	/** Offline only. Pin the second AT in the seller's activation before any deposit. */
	static byte[] linkedTrade(String seller, String buyer, byte[] claim, byte[] refund, byte[] joint,
			long qort, long xmr, int deadline) throws Exception {
		return matched(seller, buyer, claim, refund, joint, qort, xmr, deadline, Program.LINKED);
	}

	static byte[] linkedDestination(byte[] state) {
		int offset = MachineState.HEADER_LENGTH + LINK * MachineState.VALUE_SIZE;
		byte[] destination = new byte[32];
		ByteBuffer.wrap(state).get(offset, destination);
		return destination;
	}

	private static byte[] matched(String seller, String buyer, byte[] claim, byte[] refund, byte[] joint,
			long qort, long xmr, int deadline, Program variant) throws Exception {
		if (seller.equals(buyer) || !Crypto.isValidAddress(seller) || !Crypto.isValidAddress(buyer)
				|| claim.length != 32 || refund.length != 32 || joint.length != 32 || Arrays.equals(claim, refund)
				|| qort <= 0 || xmr <= 0 || deadline < 4)
			throw new IllegalArgumentException("Invalid matched trade");
		return assemble(seller, buyer, claim, refund, joint, qort, xmr, deadline, variant);
	}

	public static byte[] offer(String seller, long qort, long xmr, int deadline) throws Exception {
		return offer(seller, qort, xmr, deadline, true);
	}

	static byte[] offer(String seller, long qort, long xmr, int deadline, boolean reserve) throws Exception {
		return offer(seller, qort, xmr, deadline, reserve ? Program.OFFER_V3 : Program.OFFER_V2);
	}

	/** Offline candidate only. Excluded from order discovery and offerTerms until wallet support and recovery are ready. */
	static byte[] sleepingOffer(String seller, long qort, long xmr, int deadline) throws Exception {
		return offer(seller, qort, xmr, deadline, Program.SLEEPING);
	}

	/** Offline only. A buyer that disappears after committing can strand both legs. */
	static byte[] claimIntentOffer(String seller, long qort, long xmr, int deadline) throws Exception {
		return offer(seller, qort, xmr, deadline, Program.CLAIM_INTENT);
	}

	private static byte[] offer(String seller, long qort, long xmr, int deadline, Program variant) throws Exception {
		if (!Crypto.isValidAddress(seller) || !seller.startsWith("Q") || deadline < 4
				|| qort < 1 || qort > 100_000_000L || xmr <= 10_000_000_000L || xmr > 1_000_000_000_000L)
			throw new IllegalArgumentException("Invalid XMR offer");
		return assemble(seller, null, new byte[32], new byte[32], new byte[32], qort, xmr, deadline, variant);
	}

	public record Terms(long qort, long xmr, int deadline, int market) {}

	public static Terms offerTerms(byte[] creation, String seller) {
		try {
			var b = ByteBuffer.wrap(creation).slice(creation.length - (TEMP + 1) * 8, (TEMP + 1) * 8);
			long qort = b.getLong(QORT * 8), xmr = b.getLong(XMR * 8);
			int deadline = (int)(b.getLong(DEADLINE * 8) >>> 32) + 1;
			for (int market = 3; market >= 2; --market)
				if (Arrays.equals(creation, offer(seller, qort, xmr, deadline, market == 3)))
					return new Terms(qort, xmr, deadline, market);
			return null;
		} catch (Exception invalid) {
			return null;
		}
	}

	public static byte[] binding(byte[] state) {
		return Arrays.copyOfRange(state, MachineState.HEADER_LENGTH + BUYER * 8, MachineState.HEADER_LENGTH + QORT * 8);
	}

	private static byte[] assemble(String seller, String buyer, byte[] claim, byte[] refund, byte[] joint,
			long qort, long xmr, int deadline, Program variant) throws Exception {
		int words = variant.sleeps() ? WAKE_HEIGHT + 1 : TEMP + 1;
		if (variant == Program.CLAIM_INTENT)
			words = COPY_TABLE + 8;
		if (variant == Program.LINKED)
			words = LINK + 4;
		ByteBuffer data = ByteBuffer.allocate(8 * words);
		if (variant == Program.LINKED)
			data.putLong(LINK_PTR * 8, LINK);
		if (variant == Program.CLAIM_INTENT) {
			data.position(COPY_TABLE * 8);
			for (int i = 0; i < 4; i++)
				data.putLong(32L * i).putLong(BUYER + 4L * i);
		}
		if (variant.sleeps())
			data.putLong(WAKE_HEIGHT * 8, deadline); // Scheduler uses the candidate height, not the parent timestamp.
		data.position(SELLER * 8).put(Arrays.copyOf(Base58.decode(seller), 32));
		if (buyer != null)
			data.position(BUYER * 8).put(Arrays.copyOf(Base58.decode(buyer), 32));
		else
			data.putLong(MODE * 8, OFFERING);
		if (variant == Program.PAIRED || variant == Program.LINKED)
			data.putLong(MODE * 8, RESERVED);
		data.position(CLAIM_HASH * 8).put(claim).put(refund);
		data.position(JOINT * 8).put(joint);
		// The VM reports the parent height during block execution.
		data.position(QORT * 8).putLong(qort).putLong(xmr).putLong(Timestamp.toLong(deadline - 1, 0))
				.putLong(API.ATTransactionType.MESSAGE.value).putLong(32)
				.putLong(SENDER).putLong(DATA).putLong(CLAIM_HASH).putLong(REFUND_HASH).putLong(BUYER);

		return MachineState.toCreationBytes((short) 2, program(variant), data.array(), (short) 0, (short) 0, 0L);
	}

	public static byte[] offerCodeHash() {
		try {
			return Crypto.digest(program(Program.OFFER_V3));
		} catch (Exception e) {
			throw new IllegalStateException(e);
		}
	}

	private static byte[] program(Program variant) throws Exception {
		if (variant == Program.PAIRED || variant == Program.LINKED)
			return pairedProgram(variant == Program.LINKED);
		boolean sleeping = variant.sleeps();
		boolean reserve = sleeping || variant == Program.OFFER_V3;
		ByteBuffer code = ByteBuffer.allocate(1024);
		Integer check = null, before = null, ready = null, authorize = null;
		int claimStart = 0;
		Integer rejectRefund = null, rejectClaim = null, checkDeadline = null, invalidWitness = null;
		for (int pass = 0; pass < 2; ++pass) {
			code.clear();
			code.put(EXT_FUN_RET.compile(GET_CREATION_TIMESTAMP, CURSOR));
			if (variant != Program.MATCHED)
				offerLoop(code, reserve, sleeping, variant == Program.CLAIM_INTENT);
			if (reserve)
				reservationLoop(code, sleeping, false);
			code.put(SET_PCS.compile());
			int next = code.position();
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, CURSOR));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, TEMP));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, check)));
			// An activated trade cannot expire without a witness. Only a new transaction can advance it.
			awaitInput(code, sleeping, false, next);
			check = code.position();
			code.put(EXT_FUN_RET.compile(GET_TIMESTAMP_FROM_TX_IN_A, CURSOR));
			code.put(EXT_FUN_RET.compile(GET_TYPE_FROM_TX_IN_A, TEMP));
			code.put(BNE_DAT.compile(TEMP, TYPE, calcOffset(code, next)));
			code.put(EXT_FUN_RET.compile(QortalFunctionCode.GET_MESSAGE_LENGTH_FROM_TX_IN_A.value, TEMP));
			code.put(BNE_DAT.compile(TEMP, SIZE, calcOffset(code, next)));
			code.put(EXT_FUN.compile(PUT_ADDRESS_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, SENDER_PTR));
			code.put(EXT_FUN.compile(PUT_MESSAGE_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, DATA_PTR));
			if (variant == Program.CLAIM_INTENT) {
				// After buyer acceptance only the claim can finish, even past the deadline.
				// A relay may resubmit the disclosed witness but cannot redirect payment.
				code.put(SET_VAL.compile(TEMP, (long) CLAIM_COMMITTED));
				code.put(BNE_DAT.compile(MODE, TEMP, calcOffset(code, checkDeadline)));
				claimPayment(code, invalidWitness, false);
				invalidWitness = code.position();
				code.put(JMP_ADR.compile(next));
				checkDeadline = code.position();
			}
			code.put(EXT_FUN_RET.compile(GET_BLOCK_TIMESTAMP, NOW));
			code.put(BLT_DAT.compile(NOW, DEADLINE, calcOffset(code, before)));

			// After expiry a V3 refund witness can be relayed, including after an
			// orphaned refund. FIN always pays the creator regardless of submitter.
			if (!reserve)
				matchSender(code, SELLER, rejectRefund);
			checkHash(code, REFUND_PTR, rejectRefund);
			code.put(SET_VAL.compile(MODE, (long) REFUNDED));
			code.put(FIN_IMD.compile());
			rejectRefund = code.position();
			code.put(JMP_ADR.compile(next));

			before = code.position();
			code.put(BZR_DAT.compile(MODE, calcOffset(code, ready)));
			code.put(JMP_ADR.compile(claimStart));
			ready = code.position();
			matchSender(code, SELLER, rejectRefund);
			// A seller can cancel before authorization only by revealing the
			// refund share, so a racing deposit can still be recovered.
			checkHash(code, REFUND_PTR, authorize);
			code.put(SET_VAL.compile(MODE, (long) REFUNDED));
			code.put(FIN_IMD.compile());
			authorize = code.position();
			for (int i = 0; i < 4; i++)
				code.put(SET_DAT.compile(TXID + i, DATA + i));
			code.put(SET_VAL.compile(MODE, (long) READY));
			code.put(JMP_ADR.compile(next));

			claimStart = code.position();
			matchSender(code, BUYER, rejectClaim);
			if (variant == Program.CLAIM_INTENT) {
				// Echo the public seller authorization. The buyer keeps its share private
				// until it has observed the committed state on its accepted history.
				for (int i = 0; i < 4; i++)
					code.put(BNE_DAT.compile(DATA + i, TXID + i, calcOffset(code, rejectClaim)));
				code.put(SET_VAL.compile(MODE, (long) CLAIM_COMMITTED));
			} else {
				claimPayment(code, rejectClaim, false);
			}
			rejectClaim = code.position();
			code.put(JMP_ADR.compile(next));
		}
		return Arrays.copyOf(code.array(), code.position());
	}

	// A paired trade starts with both addresses and all commitments fixed at deployment.
	// The seller arms it before funding. The first acknowledgment pins a deposit ID.
	private static byte[] pairedProgram(boolean linked) throws Exception {
		ByteBuffer code = ByteBuffer.allocate(1024);
		Integer seen = null, witness = null, acknowledge = 0, claim = null, reject = null;
		Integer buyer = null, signer = 0, first = null, retry = null, skip = null;
		for (int pass = 0; pass < 2; pass++) {
			code.clear();
			code.put(EXT_FUN_RET.compile(GET_CREATION_TIMESTAMP, CURSOR));
			reservationLoop(code, true, linked);
			code.put(SET_PCS.compile());
			int next = code.position();
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, CURSOR));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, TEMP));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, seen)));
			awaitInput(code, true, false, next);
			seen = code.position();
			code.put(EXT_FUN_RET.compile(GET_TIMESTAMP_FROM_TX_IN_A, CURSOR));
			code.put(EXT_FUN_RET.compile(GET_TYPE_FROM_TX_IN_A, TEMP));
			code.put(BNE_DAT.compile(TEMP, TYPE, calcOffset(code, next)));
			code.put(EXT_FUN_RET.compile(QortalFunctionCode.GET_MESSAGE_LENGTH_FROM_TX_IN_A.value, TEMP));
			code.put(SET_VAL.compile(NOW, (long) CLAIM_COMMITTED));
			code.put(BEQ_DAT.compile(MODE, NOW, calcOffset(code, witness)));
			code.put(EXT_FUN_RET.compile(GET_BLOCK_TIMESTAMP, NOW));
			code.put(BGE_DAT.compile(NOW, DEADLINE, calcOffset(code, witness)));
			code.put(JMP_ADR.compile(acknowledge));

			// Once committed, only a claim can pay. Otherwise expiry permits only a refund.
			witness = code.position();
			code.put(BNE_DAT.compile(TEMP, SIZE, calcOffset(code, reject)));
			code.put(EXT_FUN.compile(PUT_MESSAGE_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, DATA_PTR));
			code.put(SET_VAL.compile(NOW, (long) CLAIM_COMMITTED));
			code.put(BEQ_DAT.compile(MODE, NOW, calcOffset(code, claim)));
			checkHash(code, REFUND_PTR, reject);
			code.put(SET_VAL.compile(MODE, (long) REFUNDED));
			if (linked)
				notifyLinkedTrade(code);
			code.put(FIN_IMD.compile());
			reject = code.position();
			code.put(JMP_ADR.compile(next));
			claim = code.position();
			claimPayment(code, reject, linked);

			// Signed 64-byte acknowledgment: joint commitment followed by deposit ID.
			acknowledge = code.position();
			code.put(SET_VAL.compile(NOW, 64L));
			code.put(BNE_DAT.compile(TEMP, NOW, calcOffset(code, reject)));
			code.put(EXT_FUN.compile(PUT_MESSAGE_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, DATA_PTR));
			for (int i = 0; i < 4; i++)
				code.put(BNE_DAT.compile(DATA + i, JOINT + i, calcOffset(code, skip)));
			code.put(EXT_FUN.compile(PUT_ADDRESS_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, SENDER_PTR));
			matchSender(code, SELLER, buyer);
			code.put(SET_VAL.compile(NOW, (long) READY));
			code.put(JMP_ADR.compile(signer));
			skip = code.position();
			code.put(JMP_ADR.compile(next));
			buyer = code.position();
			matchSender(code, BUYER, skip);
			code.put(SET_VAL.compile(NOW, (long) BUYER_READY));
			signer = code.position();
			code.put(BEQ_DAT.compile(MODE, NOW, calcOffset(code, skip)));
			code.put(EXT_FUN_DAT.compile(QortalFunctionCode.PUT_PARTIAL_MESSAGE_FROM_TX_IN_A_INTO_B.value, SIZE));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, DATA_PTR));
			code.put(BZR_DAT.compile(MODE, calcOffset(code, first)));
			for (int i = 0; i < 4; i++)
				code.put(BNE_DAT.compile(DATA + i, TXID + i, calcOffset(code, retry)));
			code.put(SET_VAL.compile(MODE, (long) CLAIM_COMMITTED));
			retry = code.position();
			code.put(JMP_ADR.compile(next));
			first = code.position();
			for (int i = 0; i < 4; i++)
				code.put(SET_DAT.compile(TXID + i, DATA + i));
			code.put(SET_DAT.compile(MODE, NOW));
			code.put(JMP_ADR.compile(next));
		}
		return Arrays.copyOf(code.array(), code.position());
	}

	private static void notifyLinkedTrade(ByteBuffer code) throws Exception {
		code.put(EXT_FUN_DAT.compile(SET_A_IND, DATA_PTR));
		code.put(EXT_FUN_DAT.compile(SET_B_IND, LINK_PTR));
		code.put(EXT_FUN.compile(MESSAGE_A_TO_ADDRESS_IN_B));
	}

	private static void claimPayment(ByteBuffer code, Integer reject, boolean linked) throws Exception {
		checkHash(code, CLAIM_PTR, reject);
		code.put(EXT_FUN_DAT.compile(SET_B_IND, BUYER_PTR));
		code.put(EXT_FUN_DAT.compile(PAY_TO_ADDRESS_IN_B, QORT));
		code.put(SET_VAL.compile(MODE, (long) PAID));
		if (linked)
			notifyLinkedTrade(code);
		code.put(FIN_IMD.compile());
	}

	// Sleep only after draining the inbox. Resume at the phase's deadline check
	// or scan, never fall through with an empty transaction register.
	private static void awaitInput(ByteBuffer code, boolean sleeping, boolean expire, int resume) throws Exception {
		if (!sleeping) {
			code.put(STP_IMD.compile()); // Preserve every byte of deployed programs.
			return;
		}
		if (expire)
			code.put(EXT_FUN_DAT_2.compile(QortalFunctionCode.SLEEP_UNTIL_MESSAGE_OR_HEIGHT.value, CURSOR, WAKE_HEIGHT));
		else
			code.put(EXT_FUN_DAT.compile(QortalFunctionCode.SLEEP_UNTIL_MESSAGE.value, CURSOR));
		code.put(JMP_ADR.compile(resume));
	}

	// No buyer funds exist in OFFERING. Expiry returns escrow even if the
	// seller is offline. After activation only the witnessed refund is valid.
	private static void offerLoop(ByteBuffer code, boolean reserve, boolean sleeping, boolean useCopyTable) throws Exception {
		int start = code.position();
		Integer active = null, seen = null, skip = null, bind = null, cancel = null, sizeCheck = null;
		for (int pass = 0; pass < 2; ++pass) {
			code.position(start);
			code.put(SET_PCS.compile());
			int tick = code.position();
			code.put(EXT_FUN_RET.compile(GET_BLOCK_TIMESTAMP, NOW));
			code.put(BLT_DAT.compile(NOW, DEADLINE, calcOffset(code, active)));
			cancel = code.position();
			code.put(SET_VAL.compile(MODE, (long) CANCELLED));
			code.put(FIN_IMD.compile());
			active = code.position();
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, CURSOR));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, TEMP));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, seen)));
			awaitInput(code, sleeping, true, tick);
			seen = code.position();
			code.put(EXT_FUN_RET.compile(GET_TIMESTAMP_FROM_TX_IN_A, CURSOR));
			code.put(EXT_FUN_RET.compile(GET_TYPE_FROM_TX_IN_A, TEMP));
			code.put(BNE_DAT.compile(TEMP, TYPE, calcOffset(code, skip)));
			code.put(EXT_FUN.compile(PUT_ADDRESS_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, SENDER_PTR));
			matchSender(code, SELLER, skip);
			code.put(EXT_FUN_RET.compile(QortalFunctionCode.GET_MESSAGE_LENGTH_FROM_TX_IN_A.value, TEMP));
			// TYPE is one. A one-byte cancellation can never be a 32-byte READY.
			code.put(BNE_DAT.compile(TEMP, TYPE, calcOffset(code, sizeCheck)));
			code.put(JMP_ADR.compile(cancel));
			sizeCheck = code.position();
			code.put(SET_VAL.compile(NOW, (long) SELECT_SIZE));
			code.put(BEQ_DAT.compile(TEMP, NOW, calcOffset(code, bind)));
			skip = code.position();
			code.put(JMP_ADR.compile(tick));
			bind = code.position();
			// Copy the selected address and the three commitments. The trailing
			// signed description is independently checked by both Hub wallets.
			for (int i = 0; i < 4; i++) {
				if (useCopyTable) {
					int offset = COPY_TABLE + 2 * i;
					code.put(EXT_FUN_DAT.compile(QortalFunctionCode.PUT_PARTIAL_MESSAGE_FROM_TX_IN_A_INTO_B.value, offset));
					code.put(EXT_FUN_DAT.compile(GET_B_IND, offset + 1));
					continue;
				}
				// Shorter offset instructions keep the new program within the 1024-byte CIYAM code limit.
				if (sleeping)
					code.put(i == 0 ? CLR_DAT.compile(TEMP) : ADD_DAT.compile(TEMP, SIZE));
				else
					code.put(SET_VAL.compile(TEMP, 32L * i));
				code.put(EXT_FUN_DAT.compile(QortalFunctionCode.PUT_PARTIAL_MESSAGE_FROM_TX_IN_A_INTO_B.value, TEMP));
				code.put(SET_VAL.compile(NOW, (long) BUYER + 4L * i));
				code.put(EXT_FUN_DAT.compile(GET_B_IND, NOW));
			}
			code.put(SET_VAL.compile(MODE, (long) (reserve ? RESERVED : LOCKED)));
		}
	}

	/**
	 * Before the seller explicitly arms this AT, neither party has permission to
	 * deposit. Expire without publishing either spend share, even with both wallets down.
	 * Never apply this rule after arming: a missing receipt is not evidence of no deposit.
	 */
	private static void reservationLoop(ByteBuffer code, boolean sleeping, boolean linked) throws Exception {
		int start = code.position();
		Integer active = null, seen = null, skip = null, arm = 0;
		for (int pass = 0; pass < 2; ++pass) {
			code.position(start);
			code.put(SET_PCS.compile());
			int tick = code.position();
			code.put(EXT_FUN_RET.compile(GET_BLOCK_TIMESTAMP, NOW));
			code.put(BLT_DAT.compile(NOW, DEADLINE, calcOffset(code, active)));
			code.put(SET_VAL.compile(MODE, (long) EXPIRED));
			code.put(FIN_IMD.compile());
			active = code.position();
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, CURSOR));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, TEMP));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, seen)));
			awaitInput(code, sleeping, true, tick);
			seen = code.position();
			code.put(EXT_FUN_RET.compile(GET_TIMESTAMP_FROM_TX_IN_A, CURSOR));
			code.put(EXT_FUN_RET.compile(GET_TYPE_FROM_TX_IN_A, TEMP));
			code.put(BNE_DAT.compile(TEMP, TYPE, calcOffset(code, tick)));
			code.put(EXT_FUN_RET.compile(QortalFunctionCode.GET_MESSAGE_LENGTH_FROM_TX_IN_A.value, TEMP));
			// Activation reserves byte zero, then carries the 32-byte commitment.
			// The linked experiment appends a destination that wallets must verify.
			code.put(SET_VAL.compile(NOW, linked ? 65L : 33L));
			code.put(BNE_DAT.compile(TEMP, NOW, calcOffset(code, tick)));
			code.put(EXT_FUN.compile(PUT_ADDRESS_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, SENDER_PTR));
			matchSender(code, SELLER, skip);
			// Require the exact joint-address commitment, never a bid, deposit notice or witness.
			code.put(EXT_FUN_DAT.compile(QortalFunctionCode.PUT_PARTIAL_MESSAGE_FROM_TX_IN_A_INTO_B.value, TYPE));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, DATA_PTR));
			for (int i = 0; i < 4; i++)
				code.put(BNE_DAT.compile(DATA + i, JOINT + i, calcOffset(code, skip)));
			code.put(JMP_ADR.compile(arm));
			skip = code.position();
			code.put(JMP_ADR.compile(tick));
			arm = code.position();
			if (linked) {
				// The final 32 bytes of the 65-byte activation hold the padded AT address.
				code.put(SET_VAL.compile(NOW, 33L));
				code.put(EXT_FUN_DAT.compile(QortalFunctionCode.PUT_PARTIAL_MESSAGE_FROM_TX_IN_A_INTO_B.value, NOW));
				code.put(EXT_FUN_DAT.compile(GET_B_IND, LINK_PTR));
			}
			code.put(SET_VAL.compile(MODE, (long) LOCKED));
		}
	}

	private static void matchSender(ByteBuffer code, int address, Integer reject) throws Exception {
		for (int i = 0; i < 4; i++)
			code.put(BNE_DAT.compile(SENDER + i, address + i, calcOffset(code, reject)));
	}

	private static void checkHash(ByteBuffer code, int pointer, Integer reject) throws Exception {
		code.put(EXT_FUN_DAT.compile(SET_B_IND, pointer));
		code.put(EXT_FUN_RET_DAT_2.compile(CHECK_SHA256_WITH_B, TEMP, DATA_PTR, SIZE));
		code.put(BZR_DAT.compile(TEMP, calcOffset(code, reject)));
	}
}
