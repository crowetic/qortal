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
	public static final int LOCKED = 0, READY = 1, PAID = 2, REFUNDED = 3;
	private static final int SELLER = 0, BUYER = 4, CLAIM_HASH = 8, REFUND_HASH = 12, JOINT = 16;
	private static final int QORT = 20, XMR = 21, DEADLINE = 22, TYPE = 23, SIZE = 24;
	private static final int SENDER_PTR = 25, DATA_PTR = 26, CLAIM_PTR = 27, REFUND_PTR = 28, BUYER_PTR = 29;
	private static final int SENDER = 30, DATA = 34, TXID = 38, MODE = 42, CURSOR = 43, NOW = 44, TEMP = 45;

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
		var block = repo.getBlockRepository().fromHeight(height);
		if (block == null)
			return 0L;
		int start = creation.length - (TEMP + 1) * 8 + BUYER * 8;
		String buyer = Base58.encode(Arrays.copyOfRange(creation, start, start + 25));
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
		if (seller.equals(buyer) || !Crypto.isValidAddress(seller) || !Crypto.isValidAddress(buyer)
				|| claim.length != 32 || refund.length != 32 || joint.length != 32 || Arrays.equals(claim, refund)
				|| qort <= 0 || xmr <= 0 || deadline < 4)
			throw new IllegalArgumentException("Invalid matched trade");
		ByteBuffer data = ByteBuffer.allocate(8 * (TEMP + 1));
		data.position(SELLER * 8).put(Arrays.copyOf(Base58.decode(seller), 32));
		data.position(BUYER * 8).put(Arrays.copyOf(Base58.decode(buyer), 32));
		data.position(CLAIM_HASH * 8).put(claim).put(refund);
		data.position(JOINT * 8).put(joint);
		// The VM reports the parent height during block execution.
		data.position(QORT * 8).putLong(qort).putLong(xmr).putLong(Timestamp.toLong(deadline - 1, 0))
				.putLong(API.ATTransactionType.MESSAGE.value).putLong(32)
				.putLong(SENDER).putLong(DATA).putLong(CLAIM_HASH).putLong(REFUND_HASH).putLong(BUYER);

		ByteBuffer code = ByteBuffer.allocate(1024);
		Integer check = null, before = null, ready = null, authorize = null;
		int claimStart = 0;
		Integer rejectRefund = null, rejectClaim = null;
		for (int pass = 0; pass < 2; ++pass) {
			code.clear();
			code.put(EXT_FUN_RET.compile(GET_CREATION_TIMESTAMP, CURSOR));
			code.put(SET_PCS.compile());
			int next = code.position();
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, CURSOR));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, TEMP));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, check)));
			code.put(STP_IMD.compile());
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
			code.put(EXT_FUN_RET.compile(GET_BLOCK_TIMESTAMP, NOW));
			code.put(BLT_DAT.compile(NOW, DEADLINE, calcOffset(code, before)));

			// Refund requires the seller's actual witness. No timer can create it.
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
			checkHash(code, CLAIM_PTR, rejectClaim);
			code.put(EXT_FUN_DAT.compile(SET_B_IND, BUYER_PTR));
			code.put(EXT_FUN_DAT.compile(PAY_TO_ADDRESS_IN_B, QORT));
			code.put(SET_VAL.compile(MODE, (long) PAID));
			code.put(FIN_IMD.compile());
			rejectClaim = code.position();
			code.put(JMP_ADR.compile(next));
		}
		return MachineState.toCreationBytes((short) 2, Arrays.copyOf(code.array(), code.position()),
				data.array(), (short) 0, (short) 0, 0L);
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
