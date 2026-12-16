package org.qortal.test.at;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.ciyam.at.FunctionCode;
import org.ciyam.at.MachineState;
import org.ciyam.at.OpCode;
import org.ciyam.at.Timestamp;
import org.junit.Test;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.AtUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.Map;

import static org.junit.Assert.*;

/** Refund-only test program. There is deliberately no claim, swap registration or production deployment path. */
public class MoneroRefundAtTests extends Common {
	// Fixed synthetic trade vector in tools/xmr-trading/test_lock_prototype.py
	private static final byte[] COMMITMENT = HexFormat.of().parseHex("2bdf1d231b9067615838e7a14b7b3c68ef41ea337b9a708cd816bf87cc8ca505");
	private static final int REFUND = 5;
	private static final long AMOUNT = 100_000_000L;

	private static byte[] program() throws Exception {
		var data = ByteBuffer.allocate(8 * MachineState.VALUE_SIZE);
		// CIYAM GET_BLOCK_TIMESTAMP reports the parent height during candidate execution.
		data.put(COMMITMENT).putLong(AMOUNT).putLong(100_000_000_001L).putLong(Timestamp.toLong(REFUND - 1, 0)).putLong(0);
		int deadline = 6, now = 7;
		var code = ByteBuffer.allocate(64);
		int wait = 0;
		for (int pass = 0; pass < 2; pass++) {
			code.clear();
			code.put(OpCode.SET_PCS.compile());
			code.put(OpCode.EXT_FUN_RET.compile(FunctionCode.GET_BLOCK_TIMESTAMP, now));
			code.put(OpCode.BLT_DAT.compile(now, deadline, OpCode.calcOffset(code, wait)));
			code.put(OpCode.FIN_IMD.compile());
			wait = code.position();
			code.put(OpCode.STP_IMD.compile());
		}
		return MachineState.toCreationBytes((short) 2, java.util.Arrays.copyOf(code.array(), code.position()),
				data.array(), (short) 0, (short) 0, 0L);
	}

	@Test
	@SuppressWarnings("unchecked")
	public void returnsEscrowAtDeadlineAndReversesOnOrphan() throws Exception {
		Common.useDefaultSettings();
		var triggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		String key = BlockChain.FeatureTrigger.atValidateHeight.name();
		Long old = triggers.put(key, (long) Integer.MAX_VALUE);
		try (var repository = RepositoryManager.getRepository()) {
			var seller = Common.getTestAccount(repository, "bob");
			var at = AtUtils.doDeployAT(repository, seller, program(), AMOUNT).getATAccount();
			var ats = repository.getATRepository();
			BlockUtils.mintBlocks(repository, 2);
			assertEquals(REFUND - 1, repository.getBlockRepository().getBlockchainHeight());
			assertFalse(ats.fromATAddress(at.getAddress()).getIsFinished());
			long held = at.getConfirmedBalance(Asset.QORT);
			assertTrue(held > 0 && held <= AMOUNT);
			long before = seller.getConfirmedBalance(Asset.QORT);
			for (int pass = 0; pass < 2; pass++) {
				BlockUtils.mintBlock(repository);
				assertTrue(ats.fromATAddress(at.getAddress()).getIsFinished());
				assertEquals(0, at.getConfirmedBalance(Asset.QORT));
				long fee = ats.getATStateAtHeight(at.getAddress(), REFUND).getFees();
				assertTrue(fee > 0);
				assertEquals(before + held - fee, seller.getConfirmedBalance(Asset.QORT));
				BlockUtils.orphanLastBlock(repository);
				assertFalse(ats.fromATAddress(at.getAddress()).getIsFinished());
				assertEquals(before, seller.getConfirmedBalance(Asset.QORT));
				assertEquals(held, at.getConfirmedBalance(Asset.QORT));
			}
		} finally {
			triggers.put(key, old);
		}
	}
}
