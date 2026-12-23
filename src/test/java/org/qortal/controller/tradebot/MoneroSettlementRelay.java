package org.qortal.controller.tradebot;

import org.ciyam.at.MachineState;
import org.qortal.at.QortalFunctionCode;
import org.qortal.utils.Base58;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.ciyam.at.FunctionCode.*;
import static org.ciyam.at.OpCode.*;

/**
 * Offline companion to linkedTrade. Only the paired escrow can trigger the
 * output. The context and every byte used to calculate that output are public.
 */
final class MoneroSettlementRelay {
	private static final int ESCROW = 0, SELLER = 4, BUYER = 8, CLAIM = 12, REFUND = 16;
	private static final int INPUT = 20, CONTEXT = 24, CURSOR = 28, TEMP = 29;
	private static final int INPUT_PTR = 30, CLAIM_PTR = 31, REFUND_PTR = 32, SIZE = 33, PAIR_SIZE = 34, TARGET = 35;

	private MoneroSettlementRelay() {}

	static byte[] context(byte[] data) {
		return Arrays.copyOfRange(data, CONTEXT * 8, CONTEXT * 8 + 32);
	}

	static byte[] create(String escrow, String seller, String buyer, byte[] claimHash, byte[] refundHash,
			byte[] context) throws Exception {
		if (claimHash.length != 32 || refundHash.length != 32 || context.length != 32
				|| Arrays.equals(claimHash, refundHash) || seller.equals(buyer))
			throw new IllegalArgumentException("Invalid settlement relay terms");
		var data = ByteBuffer.allocate((TARGET + 1) * MachineState.VALUE_SIZE);
		for (String address : new String[] { escrow, seller, buyer })
			data.put(Arrays.copyOf(Base58.decode(address), 32));
		data.put(claimHash).put(refundHash);
		data.position(CONTEXT * 8).put(context);
		data.position(INPUT_PTR * 8).putLong(INPUT).putLong(CLAIM).putLong(REFUND).putLong(32).putLong(64);

		var code = ByteBuffer.allocate(512);
		Integer seen = null, skip = null, attempt = 0, sale = null, emit = 0;
		for (int pass = 0; pass < 2; pass++) {
			code.clear();
			code.put(EXT_FUN_RET.compile(GET_CREATION_TIMESTAMP, CURSOR));
			code.put(SET_PCS.compile());
			int next = code.position();
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, CURSOR));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, TEMP));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, seen)));
			code.put(EXT_FUN_DAT.compile(QortalFunctionCode.SLEEP_UNTIL_MESSAGE.value, CURSOR));
			code.put(JMP_ADR.compile(next));
			seen = code.position();
			code.put(EXT_FUN_RET.compile(GET_TIMESTAMP_FROM_TX_IN_A, CURSOR));
			code.put(EXT_FUN_RET.compile(QortalFunctionCode.GET_MESSAGE_LENGTH_FROM_TX_IN_A.value, TEMP));
			code.put(BNE_DAT.compile(TEMP, SIZE, calcOffset(code, skip)));
			code.put(EXT_FUN.compile(PUT_ADDRESS_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, INPUT_PTR));
			for (int i = 0; i < 4; i++)
				code.put(BNE_DAT.compile(INPUT + i, ESCROW + i, calcOffset(code, skip)));
			code.put(JMP_ADR.compile(attempt));
			skip = code.position();
			code.put(JMP_ADR.compile(next));
			attempt = code.position();
			code.put(EXT_FUN.compile(PUT_MESSAGE_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, INPUT_PTR));
			code.put(EXT_FUN_DAT.compile(SET_B_IND, CLAIM_PTR));
			code.put(EXT_FUN_RET_DAT_2.compile(CHECK_SHA256_WITH_B, TEMP, INPUT_PTR, SIZE));
			code.put(BNZ_DAT.compile(TEMP, calcOffset(code, sale)));
			code.put(EXT_FUN_DAT.compile(SET_B_IND, REFUND_PTR));
			code.put(EXT_FUN_RET_DAT_2.compile(CHECK_SHA256_WITH_B, TEMP, INPUT_PTR, SIZE));
			code.put(BZR_DAT.compile(TEMP, calcOffset(code, skip)));
			code.put(SET_VAL.compile(TARGET, (long) BUYER));
			code.put(JMP_ADR.compile(emit));
			sale = code.position();
			code.put(SET_VAL.compile(TARGET, (long) SELLER));
			emit = code.position();
			// INPUT and CONTEXT occupy 64 consecutive bytes.
			code.put(EXT_FUN_DAT_2.compile(SHA256_INTO_B, INPUT_PTR, PAIR_SIZE));
			code.put(EXT_FUN.compile(COPY_A_FROM_B));
			code.put(EXT_FUN_DAT.compile(SET_B_IND, TARGET));
			code.put(EXT_FUN.compile(MESSAGE_A_TO_ADDRESS_IN_B));
			code.put(FIN_IMD.compile());
		}
		return MachineState.toCreationBytes((short) 2, Arrays.copyOf(code.array(), code.position()),
				data.array(), (short) 0, (short) 0, 0L);
	}
}
