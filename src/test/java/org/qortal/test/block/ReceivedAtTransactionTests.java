package org.qortal.test.block;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.Block;
import org.qortal.controller.OnlineAccountsManager;
import org.qortal.data.block.BlockData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.network.message.BlocksMessage;
import org.qortal.network.message.MessageException;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.AtTestTransaction;
import org.qortal.test.common.transaction.PaymentTestTransaction;
import org.qortal.transform.TransformationException;
import org.qortal.transform.block.BlockTransformer;
import org.qortal.transform.transaction.TransactionTransformer;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;

/** AT transactions are created by each node itself, so they are not accepted in a block from elsewhere. */
public class ReceivedAtTransactionTests extends Common {

	/** Version, timestamp, reference, minter's public key, two signatures, and the length of no AT states */
	private static final int TRANSACTION_COUNT_POSITION = 4 + 8 + 128 + 32 + 64 + 64 + 4;

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testBlockValidity() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			Block block = mint(repository);
			assertEquals(Block.ValidationResult.OK, block.isValid());
			assertEquals(Block.ValidationResult.OK, asReceived(repository, block, Collections.emptyList()).isValid());

			TransactionData atTransactionData = AtTestTransaction.messageType(repository, Common.getTestAccount(repository, "bob"), true);
			assertEquals(Block.ValidationResult.AT_STATES_MISMATCH,
					asReceived(repository, block, Collections.singletonList(atTransactionData)).isValid());

			repository.discardChanges();
		}
	}

	@Test
	public void testParsing() throws DataException, TransformationException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			byte[] blockBytes = BlockTransformer.toBytes(mint(repository));
			PrivateKeyAccount bob = Common.getTestAccount(repository, "bob");

			TransactionData payment = PaymentTestTransaction.randomTransaction(repository, bob, true);
			payment.setSignature(new byte[64]);
			assertEquals(1, BlockTransformer.fromBytes(withTransaction(blockBytes, payment)).getTransactions().size());

			TransactionData atTransactionData = AtTestTransaction.messageType(repository, bob, true);
			atTransactionData.setSignature(new byte[64]);
			byte[] bytes = withTransaction(blockBytes, atTransactionData);
			try {
				BlockTransformer.fromBytes(bytes);
				fail("A block with an AT transaction should be refused");
			} catch (TransformationException e) {
				// Expected
			}

			repository.discardChanges();
		}
	}

	@Test
	public void testBlocksMessageWithInvalidBlock() throws DataException, MessageException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			byte[] messageBytes = new BlocksMessage(Collections.singletonList(mint(repository))).toBytes();
			// Skip magic, type, ID flag, length and checksum
			byte[] dataBytes = Arrays.copyOfRange(messageBytes, 4 + 4 + 1 + 4 + 4, messageBytes.length);
			BlocksMessage message = (BlocksMessage) BlocksMessage.fromByteBuffer(1, ByteBuffer.wrap(dataBytes));
			assertEquals(1, message.getBlocks().size());

			try {
				BlocksMessage.fromByteBuffer(1, ByteBuffer.wrap(dataBytes, 0, 100));
				fail("An incomplete block should be refused");
			} catch (MessageException e) {
				// Expected
			}
		}
	}

	private static Block mint(Repository repository) throws DataException {
		PrivateKeyAccount minter = Common.getTestAccount(repository, "alice-reward-share");
		OnlineAccountsManager.getInstance().ensureTestingAccountsOnline(minter);

		Block block = Block.mint(repository, repository.getBlockRepository().getLastBlock(), minter);
		assertNotNull(block);
		block.sign();
		return block;
	}

	private static Block asReceived(Repository repository, Block block, List<TransactionData> transactions) throws DataException {
		return new Block(repository, new BlockData(block.getBlockData()), transactions, block.getATStates());
	}

	private static byte[] withTransaction(byte[] blockBytes, TransactionData transactionData) throws TransformationException {
		byte[] transactionBytes = TransactionTransformer.toBytes(transactionData);

		return Bytes.concat(Arrays.copyOf(blockBytes, TRANSACTION_COUNT_POSITION),
				Ints.toByteArray(1), Ints.toByteArray(transactionBytes.length), transactionBytes,
				Arrays.copyOfRange(blockBytes, TRANSACTION_COUNT_POSITION + 4, blockBytes.length));
	}

}
