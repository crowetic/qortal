package org.qortal.test.minting;

import org.junit.Before;
import org.junit.Test;
import org.qortal.block.Block;
import org.qortal.block.Block.ValidationResult;
import org.qortal.controller.OnlineAccountsManager;
import org.qortal.data.block.BlockData;
import org.qortal.data.network.OnlineAccountData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;

import java.nio.ByteBuffer;

import static org.junit.Assert.*;

/** Checks of the online accounts' signatures and nonces in a block. */
public class BlockOnlineAccountsTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testSignaturesAreCheckedBeforeNonces() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			BlockData blockData = BlockUtils.mintBlock(repository).getBlockData();
			assertEquals(ValidationResult.OK, validate(repository, blockData, blockData.getOnlineAccountsSignatures()));

			// One account, so one signature and then one nonce
			assertEquals(1, blockData.getOnlineAccountsCount());
			byte[] signatureAndNonce = blockData.getOnlineAccountsSignatures().clone();
			ByteBuffer.wrap(signatureAndNonce).putInt(signatureAndNonce.length - 4, getInvalidNonce(blockData));
			assertEquals(ValidationResult.ONLINE_ACCOUNT_NONCE_INCORRECT, validate(repository, blockData, signatureAndNonce));

			// Nonce is still invalid, but takes longer to check
			signatureAndNonce[0] ^= 1;
			assertEquals(ValidationResult.ONLINE_ACCOUNT_SIGNATURE_INCORRECT, validate(repository, blockData, signatureAndNonce));
		}
	}

	private static ValidationResult validate(Repository repository, BlockData blockData, byte[] signaturesAndNonces) throws DataException {
		BlockData newBlockData = new BlockData(blockData);
		newBlockData.setOnlineAccountsSignatures(signaturesAndNonces);
		return new Block(repository, newBlockData).areOnlineAccountsValid();
	}

	private static int getInvalidNonce(BlockData blockData) throws DataException {
		byte[] publicKey = Common.getTestAccount(null, "alice-reward-share").getPublicKey();
		for (int nonce = 0; ; ++nonce)
			if (!OnlineAccountsManager.getInstance().verifyMemoryPoW(new OnlineAccountData(blockData.getOnlineAccountsTimestamp(), null, publicKey, nonce), null))
				return nonce;
	}

}
