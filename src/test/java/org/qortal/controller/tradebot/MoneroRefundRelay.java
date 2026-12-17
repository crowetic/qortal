package org.qortal.controller.tradebot;

import org.ciyam.at.MachineState;
import org.ciyam.at.Timestamp;
import org.qortal.at.QortalFunctionCode;
import org.qortal.utils.Base58;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.ciyam.at.FunctionCode.*;
import static org.ciyam.at.OpCode.*;

/**
 * Deliberately public, test-only second AT. Sends the first 32 bytes of its
 * data to a V3 escrow at the specified height. Never use real secrets here.
 */
final class MoneroRefundRelay {
	static final int ATTACHMENT_OFFSET = 14 * MachineState.VALUE_SIZE;

	private MoneroRefundRelay() {}

	static byte[] create(String escrow, int height, byte[] message, byte[]... attachments) throws Exception {
		if (message.length != 32)
			throw new IllegalArgumentException("Expected a single AT register");
		int messagePtr = 8, escrowPtr = 9, deadline = 10, now = 11, cursor = 12, wake = 13;
		int size = ATTACHMENT_OFFSET + Arrays.stream(attachments).mapToInt(a -> a.length).sum();
		var data = ByteBuffer.allocate(size);
		data.put(message).put(Arrays.copyOf(Base58.decode(escrow), 32));
		// The VM returns the parent height during candidate execution.
		data.putLong(0).putLong(4).putLong(Timestamp.toLong(height - 1, 0)).putLong(0).putLong(0).putLong(height);
		for (var attachment : attachments)
			data.put(attachment);

		var code = ByteBuffer.allocate(128);
		Integer send = null, sleep = null;
		for (int pass = 0; pass < 2; ++pass) {
			code.clear();
			code.put(EXT_FUN_RET.compile(GET_CREATION_TIMESTAMP, cursor));
			int tick = code.position();
			code.put(EXT_FUN_RET.compile(GET_BLOCK_TIMESTAMP, now));
			code.put(BGE_DAT.compile(now, deadline, calcOffset(code, send)));
			// Consume unsolicited traffic before sleeping again. No message can trigger early release.
			code.put(EXT_FUN_DAT.compile(PUT_TX_AFTER_TIMESTAMP_INTO_A, cursor));
			code.put(EXT_FUN_RET.compile(CHECK_A_IS_ZERO, now));
			code.put(BNZ_DAT.compile(now, calcOffset(code, sleep)));
			code.put(EXT_FUN_RET.compile(GET_TIMESTAMP_FROM_TX_IN_A, cursor));
			code.put(JMP_ADR.compile(tick));
			sleep = code.position();
			code.put(EXT_FUN_DAT_2.compile(QortalFunctionCode.SLEEP_UNTIL_MESSAGE_OR_HEIGHT.value, cursor, wake));
			code.put(JMP_ADR.compile(tick));
			send = code.position();
			code.put(EXT_FUN_DAT.compile(SET_A_IND, messagePtr));
			code.put(EXT_FUN_DAT.compile(SET_B_IND, escrowPtr));
			code.put(EXT_FUN.compile(MESSAGE_A_TO_ADDRESS_IN_B));
			code.put(FIN_IMD.compile());
		}
		return MachineState.toCreationBytes((short) 2, Arrays.copyOf(code.array(), code.position()),
				data.array(), (short) 0, (short) 0, 0L);
	}
}
