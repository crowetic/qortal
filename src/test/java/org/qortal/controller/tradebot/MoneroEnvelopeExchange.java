package org.qortal.controller.tradebot;

import org.ciyam.at.API;
import org.ciyam.at.MachineState;
import org.qortal.at.QortalFunctionCode;
import org.qortal.utils.Base58;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.ciyam.at.FunctionCode.*;
import static org.ciyam.at.OpCode.*;

/**
 * Test-only delivery experiment. AT state and incoming messages are public.
 * The VM checks sender and length only. Never send real spending material here.
 */
final class MoneroEnvelopeExchange {
	static final int LENGTH = 96;
	private static final int SELLER = 0, BUYER = 4, SENDER = 8;
	private static final int TO_BUYER = 12, TO_SELLER = 24;
	private static final int CURSOR = 36, TEMP = 37, TYPE = 38, SIZE = 39, SENDER_PTR = 40;
	private static final int FROM_SELLER = 41, FROM_BUYER = 42, OFFSET = 43, POINTER = 44;

	private MoneroEnvelopeExchange() {}

	static byte[] forBuyer(byte[] data) {
		int offset = TO_BUYER * MachineState.VALUE_SIZE;
		return Arrays.copyOfRange(data, offset, offset + LENGTH);
	}

	static byte[] create(String seller, String buyer) throws Exception {
		if (seller.equals(buyer))
			throw new IllegalArgumentException("Two distinct accounts required");
		var data = ByteBuffer.allocate((POINTER + 1) * MachineState.VALUE_SIZE);
		data.put(Arrays.copyOf(Base58.decode(seller), 32)).put(Arrays.copyOf(Base58.decode(buyer), 32));
		data.putLong(TYPE * 8, API.ATTransactionType.MESSAGE.value);
		data.putLong(SIZE * 8, LENGTH);
		data.putLong(SENDER_PTR * 8, SENDER);

		var code = ByteBuffer.allocate(1024);
		Integer seen = null, storeSeller = 0, skipSeller = null, skipBuyer = null, check = 0, storeBuyer = null;
		Integer incomplete = null, complete = null;
		for (int pass = 0; pass < 2; ++pass) {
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
			code.put(EXT_FUN_RET.compile(GET_TYPE_FROM_TX_IN_A, TEMP));
			code.put(BNE_DAT.compile(TEMP, TYPE, calcOffset(code, next)));
			code.put(EXT_FUN_RET.compile(QortalFunctionCode.GET_MESSAGE_LENGTH_FROM_TX_IN_A.value, TEMP));
			code.put(BNE_DAT.compile(TEMP, SIZE, calcOffset(code, next)));
			code.put(EXT_FUN.compile(PUT_ADDRESS_FROM_TX_IN_A_INTO_B));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, SENDER_PTR));

			for (int i = 0; i < 4; i++)
				code.put(BNE_DAT.compile(SENDER + i, SELLER + i, calcOffset(code, skipSeller)));
			code.put(BNZ_DAT.compile(FROM_SELLER, calcOffset(code, skipBuyer)));
			code.put(JMP_ADR.compile(storeSeller));
			skipSeller = code.position();
			for (int i = 0; i < 4; i++)
				code.put(BNE_DAT.compile(SENDER + i, BUYER + i, calcOffset(code, skipBuyer)));
			code.put(BZR_DAT.compile(FROM_BUYER, calcOffset(code, storeBuyer)));
			skipBuyer = code.position();
			code.put(JMP_ADR.compile(next));
			storeBuyer = code.position();
			store(code, TO_SELLER, FROM_BUYER);
			code.put(JMP_ADR.compile(check));
			storeSeller = code.position();
			store(code, TO_BUYER, FROM_SELLER);
			check = code.position();
			code.put(BZR_DAT.compile(FROM_BUYER, calcOffset(code, incomplete)));
			code.put(BNZ_DAT.compile(FROM_SELLER, calcOffset(code, complete)));
			incomplete = code.position();
			code.put(JMP_ADR.compile(next));
			complete = code.position();
			deliver(code, TO_BUYER, BUYER);
			deliver(code, TO_SELLER, SELLER);
			code.put(FIN_IMD.compile());
		}
		return MachineState.toCreationBytes((short) 2, Arrays.copyOf(code.array(), code.position()),
				data.array(), (short) 0, (short) 0, 0L);
	}

	private static void store(ByteBuffer code, int slot, int received) throws Exception {
		for (int i = 0; i < 3; i++) {
			code.put(SET_VAL.compile(OFFSET, 32L * i));
			code.put(EXT_FUN_DAT.compile(QortalFunctionCode.PUT_PARTIAL_MESSAGE_FROM_TX_IN_A_INTO_B.value, OFFSET));
			code.put(SET_VAL.compile(POINTER, slot + 4L * i));
			code.put(EXT_FUN_DAT.compile(GET_B_IND, POINTER));
		}
		code.put(SET_VAL.compile(received, 1L));
	}

	private static void deliver(ByteBuffer code, int slot, int recipient) throws Exception {
		for (int i = 0; i < 3; i++) {
			code.put(SET_VAL.compile(POINTER, slot + 4L * i));
			code.put(EXT_FUN_DAT.compile(SET_A_IND, POINTER));
			code.put(SET_VAL.compile(POINTER, (long) recipient));
			code.put(EXT_FUN_DAT.compile(SET_B_IND, POINTER));
			code.put(EXT_FUN.compile(MESSAGE_A_TO_ADDRESS_IN_B));
		}
	}
}
