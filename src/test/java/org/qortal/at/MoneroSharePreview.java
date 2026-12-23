package org.qortal.at;

import org.ciyam.at.ExecutionException;
import org.ciyam.at.FunctionData;
import org.ciyam.at.IllegalFunctionCodeException;
import org.ciyam.at.MachineState;
import org.qortal.crypto.Crypto;
import org.qortal.data.at.ATData;
import org.qortal.data.transaction.ATTransactionData;
import org.qortal.repository.Repository;

import java.util.Arrays;
import java.util.List;

import static org.ciyam.at.FunctionCode.CHECK_SHA256_WITH_B;
import static org.ciyam.at.OpCode.EXT_FUN_RET_DAT_2;
import static org.junit.Assert.*;

/**
 * Unsaved preview of a hypothetical seed-to-public-key comparison. Never
 * registers a function with Core or writes the candidate code or payouts.
 */
public final class MoneroSharePreview extends QortalATAPI {
	private static final short TEST_ONLY = 0x05fe;
	private int checks;

	private MoneroSharePreview(Repository repo, ATData at, long timestamp) {
		super(repo, at, timestamp);
	}

	public record Result(byte[] state, long fees, List<ATTransactionData> payments) {}

	public static Result run(Repository repo, String address) throws Exception {
		var ats = repo.getATRepository();
		var at = ats.fromATAddress(address);
		var blocks = repo.getBlockRepository();
		var api = new MoneroSharePreview(repo, at, blocks.getLastBlock().getTimestamp() + 1);
		assertTrue(api.willExecute(blocks.getBlockchainHeight() + 1));
		byte[] previous = ats.getLatestATState(address).getStateData();
		byte[] code = at.getCodeBytes();
		if (code == null)
			code = ats.getCodePayload(at.getCodeHash());
		var vm = MachineState.fromBytes(api, QortalAtLoggerFactory.getInstance(), previous.clone(), candidate(code));
		api.preExecute(vm);
		vm.execute();
		assertFalse(vm.hadFatalError());
		assertEquals(1, api.checks);
		assertArrayEquals(previous, ats.getLatestATState(address).getStateData());
		return new Result(vm.toBytes(), api.calcFinalFees(vm), api.getTransactions().stream()
				.map(tx -> (ATTransactionData) tx.getTransactionData()).toList());
	}

	private static byte[] candidate(byte[] original) throws Exception {
		// Keep the cursor and branch offsets of the paired fixture. Only its two
		// witness checks change. Fail if the assembler or operand layout changes.
		assertNull(QortalFunctionCode.valueOf(TEST_ONLY));
		byte[] code = original.clone();
		byte[] hash = EXT_FUN_RET_DAT_2.compile(CHECK_SHA256_WITH_B, 45, 26, 24);
		byte[] check = EXT_FUN_RET_DAT_2.compile(TEST_ONLY, 45, 26, 24);
		assertEquals(hash.length, check.length);
		int sites = 0;
		for (int i = 0; i <= code.length - hash.length; i++) {
			if (Arrays.equals(code, i, i + hash.length, hash, 0, hash.length)) {
				System.arraycopy(check, 0, code, i, check.length);
				sites++;
			}
		}
		assertEquals(2, sites);
		return code;
	}

	@Override
	public void platformSpecificPreExecuteCheck(int count, boolean returns, MachineState state, short code)
			throws IllegalFunctionCodeException {
		if (code != TEST_ONLY) {
			super.platformSpecificPreExecuteCheck(count, returns, state, code);
			return;
		}
		assertEquals(2, count);
		assertTrue(returns);
	}

	@Override
	public void platformSpecificPostCheckExecute(FunctionData data, MachineState state, short code)
			throws ExecutionException {
		if (code != TEST_ONLY) {
			super.platformSpecificPostCheckExecute(data, state, code);
			return;
		}
		// A still references the current message. B contains the expected key
		// selected by the AT's existing claim/refund branch.
		assertEquals(34L, data.value1.longValue());
		assertEquals(32L, data.value2.longValue());
		byte[] seed = getMessageFromTransaction(getTransactionFromA(state));
		data.returnValue = seed != null && seed.length == 32 && Arrays.equals(Crypto.toPublicKey(seed), getB(state))
				? 1L : 0L;
		checks++;
	}
}
