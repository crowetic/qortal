package org.qortal.test;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.Block;
import org.qortal.controller.BlockMinter;
import org.qortal.crypto.Crypto;
import org.qortal.data.at.ATStateData;
import org.qortal.data.block.BlockData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.network.message.BlocksMessage;
import org.qortal.repository.*;
import org.qortal.repository.hsqldb.HSQLDBRepository;
import org.qortal.settings.Settings;
import org.qortal.test.common.AtUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.transaction.DeployAtTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transform.TransformationException;
import org.qortal.transform.block.BlockTransformation;
import org.qortal.transform.block.BlockTransformer;
import org.qortal.utils.BlockArchiveUtils;
import org.qortal.utils.NTP;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.List;

import static org.junit.Assert.*;

public class BlockArchiveV2Tests extends Common {

	@Before
	public void beforeTest() throws DataException, IllegalAccessException {
		Common.useSettings("test-settings-v2-block-archive.json");
		NTP.setFixedOffset(Settings.getInstance().getTestNtpOffset());
		this.deleteArchiveDirectory();

		// Set default archive version to 2, so that archive builds in these tests use V2
		FieldUtils.writeField(Settings.getInstance(), "defaultArchiveVersion", 2, true);
	}

	@After
	public void afterTest() throws DataException {
		this.deleteArchiveDirectory();
	}


	@Test
	public void testV2HashesExecutedStatesInOrder() throws Exception {
		try (Repository repository = RepositoryManager.getRepository()) {
			BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));
			BlockData header = repository.getBlockRepository().getLastBlock();
			header.setATCount(2);
			byte[] first = Crypto.digest(new byte[] { 1 });
			byte[] second = Crypto.digest(new byte[] { 2 });
			List<ATStateData> states = List.of(new ATStateData("A1", first, 123L),
					new ATStateData("A2", header.getHeight(), first, 0L, true),
					new ATStateData("A3", second, 4_294_967_297L));
			Block block = new Block(repository, header, List.of(), states);
			byte[] expected = ByteBuffer.allocate(2 * (2 + 32 + Long.BYTES))
					.put((byte) 'A').put((byte) '1').put(first).putLong(123L)
					.put((byte) 'A').put((byte) '3').put(second).putLong(4_294_967_297L).array();
			BlockTransformation decoded = BlockTransformer.fromByteBufferV2(ByteBuffer.wrap(BlockTransformer.toBytesV2(block)));
			assertArrayEquals(Crypto.digest(expected), decoded.getAtStatesHash());
			assertEquals(4_294_967_420L, decoded.getBlockData().getATFees());
		}
	}

	@Test
	public void testV2DigestRoundTrip() throws Exception {
		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount minter = Common.getTestAccount(repository, "alice-reward-share");
			BlockMinter.mintTestingBlock(repository, minter);
			assertV2RoundTrip(repository, Crypto.digest(new byte[0]));

			DeployAtTransaction deployment = AtUtils.doDeployAT(repository, Common.getTestAccount(repository, "alice"),
					AtUtils.buildSimpleAT(), 1_00000000L);
			// Deployment creates an initial state, excluded from the AT digest.
			assertV2RoundTrip(repository, Crypto.digest(new byte[0]));
			BlockMinter.mintTestingBlock(repository, minter);
			int height = repository.getBlockRepository().getBlockchainHeight();
			String address = deployment.getATAccount().getAddress();
			ATStateData state = repository.getATRepository().getATStateAtHeight(address, height);
			byte[] addressBytes = address.getBytes(StandardCharsets.UTF_8);
			ByteBuffer preimage = ByteBuffer.allocate(addressBytes.length + 32 + Long.BYTES);
			preimage.put(addressBytes).put(state.getStateHash()).putLong(state.getFees());
			assertV2RoundTrip(repository, Crypto.digest(preimage.array()));
		}
	}

	private static void assertV2RoundTrip(Repository repository, byte[] expectedHash) throws Exception {
		Block original = new Block(repository, repository.getBlockRepository().getLastBlock());
		byte[] bytes = BlockTransformer.toBytesV2(original);
		BlockTransformation decoded = BlockTransformer.fromByteBufferV2(ByteBuffer.wrap(bytes));
		assertArrayEquals(expectedHash, decoded.getAtStatesHash());
		Block restored = new Block(repository, decoded.getBlockData(), decoded.getTransactions(), decoded.getAtStatesHash());
		assertArrayEquals(bytes, BlockTransformer.toBytesV2(restored));
		Block malformed = new Block(repository, decoded.getBlockData(), decoded.getTransactions(), new byte[31]);
		assertThrows(TransformationException.class, () -> BlockTransformer.toBytesV2(malformed));
	}

	@Test
	public void testSequentialBatchReaderAndMessage() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			for (int i = 0; i < 12; ++i)
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));

			BlockArchiveWriter firstWriter = new BlockArchiveWriter(2, 6, 2,
					Paths.get(Settings.getInstance().getRepositoryPath(), "archive"), repository);
			firstWriter.setShouldEnforceFileSizeTarget(false);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, firstWriter.write());

			BlockArchiveWriter secondWriter = new BlockArchiveWriter(7, 12, 2,
					Paths.get(Settings.getInstance().getRepositoryPath(), "archive"), repository);
			secondWriter.setShouldEnforceFileSizeTarget(false);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, secondWriter.write());

			BlockArchiveReader reader = BlockArchiveReader.getInstance();
			List<BlockArchiveReader.SerializedBlock> archivedBlocks = reader.fetchSerializedBlocksFromHeight(
					2, 10, BlocksMessage.getMaximumPayloadSize());
			assertEquals(10, archivedBlocks.size());
			assertEquals(2, archivedBlocks.get(0).getHeight());
			assertEquals(11, archivedBlocks.get(9).getHeight());

			BlockData genesis = repository.getBlockRepository().fromHeight(1);
			BlocksMessage outgoing = new BlocksMessage(genesis.getSignature(), archivedBlocks);
			byte[] payload = (byte[]) FieldUtils.readField(outgoing, "dataBytes", true);
			BlocksMessage decoded = (BlocksMessage) BlocksMessage.fromByteBuffer(123, ByteBuffer.wrap(payload));
			assertNotNull(decoded);
			assertEquals(10, decoded.getBlocks().size());

			for (int i = 0; i < decoded.getBlocks().size(); ++i) {
				BlockData expected = repository.getBlockRepository().fromHeight(i + 2);
				BlockData actual = decoded.getBlocks().get(i).getBlockData();
				assertEquals(i + 2, actual.getHeight().intValue());
				assertArrayEquals(expected.getSignature(), actual.getSignature());
			}

			int oneBlockLimit = Integer.BYTES + archivedBlocks.get(0).getWireSize();
			assertEquals(1, reader.fetchSerializedBlocksFromHeight(2, 10, oneBlockLimit).size());
			assertTrue(reader.fetchSerializedBlocksFromHeight(13, 10,
					BlocksMessage.getMaximumPayloadSize()).isEmpty());

			byte[] firstBytes = archivedBlocks.get(0).getBytes();
			int referenceOffset = Integer.BYTES + Long.BYTES;
			firstBytes[referenceOffset] ^= 1;
			try {
				new BlocksMessage(genesis.getSignature(), archivedBlocks);
				fail("Expected a broken archive parent link to be rejected");
			} catch (TransformationException expected) {
				// Expected
			} finally {
				firstBytes[referenceOffset] ^= 1;
			}
		}
	}

	@Test
	public void testIncompleteArchiveDoesNotPublishIndexRows() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			for (int i = 0; i < 5; ++i)
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));

			BlockData block2 = repository.getBlockRepository().fromHeight(2);
			assertNotNull(block2);

			BlockArchiveWriter writer = new BlockArchiveWriter(2, 6, 2,
					Paths.get(Settings.getInstance().getRepositoryPath(), "archive"), repository);
			writer.setFileSizeTarget(Long.MAX_VALUE);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.NOT_ENOUGH_BLOCKS, writer.write());

			assertNull(repository.getBlockArchiveRepository()
					.getBlockArchiveDataForSignature(block2.getSignature()));
			File archiveDirectory = Paths.get(Settings.getInstance().getRepositoryPath(), "archive").toFile();
			File[] temporaryFiles = archiveDirectory.listFiles((directory, name) -> name.endsWith(".tmp"));
			assertNotNull(temporaryFiles);
			assertEquals(0, temporaryFiles.length);
		}
	}

	@Test
	public void testWriter() throws DataException, InterruptedException, TransformationException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {

			System.out.println("Starting testWriter");

			// Mint some blocks so that we are able to archive them later
			System.out.println("Minting 1000 blocks...");
			for (int i = 0; i < 1000; i++) {
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));
				// Log every 100 blocks
				if ((i + 1) % 100 == 0) {
					System.out.println("Minted block " + (i + 1));
				}
			}
			System.out.println("Finished minting blocks.");

			// 900 blocks are trimmed (this specifies the first untrimmed height)
			repository.getBlockRepository().setOnlineAccountsSignaturesTrimHeight(901);
			repository.getATRepository().setAtTrimHeight(901);
			System.out.println("Set trim heights to 901.");

			// Check the max archive height - this should be one less than the first untrimmed height
			final int maximumArchiveHeight = BlockArchiveWriter.getMaxArchiveHeight(repository);
			System.out.println("Maximum archive height (Expected 900): " + maximumArchiveHeight);
			assertEquals(900, maximumArchiveHeight);

			// Write blocks 2-900 to the archive
			System.out.println("Writing blocks 2 to " + maximumArchiveHeight + " to the archive...");
			BlockArchiveWriter writer = new BlockArchiveWriter(0, maximumArchiveHeight, repository);
			writer.setShouldEnforceFileSizeTarget(false); // To avoid the need to pre-calculate file sizes
			BlockArchiveWriter.BlockArchiveWriteResult result = writer.write();
			System.out.println("Finished writing blocks to archive. Result: " + result);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, result);

			// Make sure that the archive contains the correct number of blocks
			System.out.println("Archive contains " + writer.getWrittenCount() + " blocks. (Expected 899)");
			assertEquals(900 - 1, writer.getWrittenCount());

			// Increment block archive height
			repository.getBlockArchiveRepository().setBlockArchiveHeight(writer.getWrittenCount());
			repository.saveChanges();
			assertEquals(900 - 1, repository.getBlockArchiveRepository().getBlockArchiveHeight());

			// Ensure the file exists
			File outputFile = writer.getOutputPath().toFile();
			assertTrue(outputFile.exists());
			System.out.println("Archive file exists at: " + outputFile.getAbsolutePath());

			System.out.println("testWriter completed successfully.");
		}
	}

	@Test
	public void testWriterAndReader() throws DataException, InterruptedException, TransformationException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {

			System.out.println("Starting testWriterAndReader");

			// Mint some blocks so that we are able to archive them later
			System.out.println("Minting 1000 blocks...");
			for (int i = 0; i < 1000; i++) {
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));
				// Log every 100 blocks
				if ((i + 1) % 100 == 0) {
					System.out.println("Minted block " + (i + 1));
				}
			}
			System.out.println("Finished minting blocks.");

			// 900 blocks are trimmed (this specifies the first untrimmed height)
			repository.getBlockRepository().setOnlineAccountsSignaturesTrimHeight(901);
			repository.getATRepository().setAtTrimHeight(901);
			System.out.println("Set trim heights to 901.");

			// Check the max archive height - this should be one less than the first untrimmed height
			final int maximumArchiveHeight = BlockArchiveWriter.getMaxArchiveHeight(repository);
			System.out.println("Maximum archive height (Expected 900): " + maximumArchiveHeight);
			assertEquals(900, maximumArchiveHeight);

			// Write blocks 2-900 to the archive
			System.out.println("Writing blocks 2 to " + maximumArchiveHeight + " to the archive...");
			BlockArchiveWriter writer = new BlockArchiveWriter(0, maximumArchiveHeight, repository);
			writer.setShouldEnforceFileSizeTarget(false); // To avoid the need to pre-calculate file sizes
			BlockArchiveWriter.BlockArchiveWriteResult result = writer.write();
			System.out.println("Finished writing blocks to archive. Result: " + result);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, result);

			// Make sure that the archive contains the correct number of blocks
			System.out.println("Archive contains " + writer.getWrittenCount() + " blocks. (Expected 899)");
			assertEquals(900 - 1, writer.getWrittenCount());

			// Increment block archive height
			repository.getBlockArchiveRepository().setBlockArchiveHeight(writer.getWrittenCount());
			repository.saveChanges();
			assertEquals(900 - 1, repository.getBlockArchiveRepository().getBlockArchiveHeight());

			// Ensure the file exists
			File outputFile = writer.getOutputPath().toFile();
			assertTrue(outputFile.exists());
			System.out.println("Archive file exists at: " + outputFile.getAbsolutePath());

			// Read block 2 from the archive
			System.out.println("Reading block 2 from the archive...");
			BlockArchiveReader reader = BlockArchiveReader.getInstance();
			BlockTransformation block2Info = reader.fetchBlockAtHeight(2);
			BlockData block2ArchiveData = block2Info.getBlockData();

			// Read block 2 from the repository
			BlockData block2RepositoryData = repository.getBlockRepository().fromHeight(2);

			// Ensure the values match
			System.out.println("Comparing block 2 data...");
			assertEquals(block2ArchiveData.getHeight(), block2RepositoryData.getHeight());
			assertArrayEquals(block2ArchiveData.getSignature(), block2RepositoryData.getSignature());

			// Test some values in the archive
			assertEquals(1, block2ArchiveData.getOnlineAccountsCount());

			// Read block 900 from the archive
			System.out.println("Reading block 900 from the archive...");
			BlockTransformation block900Info = reader.fetchBlockAtHeight(900);
			BlockData block900ArchiveData = block900Info.getBlockData();

			// Read block 900 from the repository
			BlockData block900RepositoryData = repository.getBlockRepository().fromHeight(900);

			// Ensure the values match
			System.out.println("Comparing block 900 data...");
			assertEquals(block900ArchiveData.getHeight(), block900RepositoryData.getHeight());
			assertArrayEquals(block900ArchiveData.getSignature(), block900RepositoryData.getSignature());

			// Test some values in the archive
			assertEquals(1, block900ArchiveData.getOnlineAccountsCount());

			System.out.println("testWriterAndReader completed successfully.");
		}
	}

	@Test
	public void testArchivedAtStates() throws DataException, InterruptedException, TransformationException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {

			System.out.println("Starting testArchivedAtStates");

			// Deploy an AT so that we have AT state data
			System.out.println("Deploying AT...");
			PrivateKeyAccount deployer = Common.getTestAccount(repository, "alice");
			byte[] creationBytes = AtUtils.buildSimpleAT();
			long fundingAmount = 1_00000000L;
			DeployAtTransaction deployAtTransaction =  AtUtils.doDeployAT(repository, deployer, creationBytes, fundingAmount);
			String atAddress = deployAtTransaction.getATAccount().getAddress();
			System.out.println("AT deployed at address: " + atAddress);

			// Mint some blocks so that we are able to archive them later
			System.out.println("Minting 1000 blocks...");
			for (int i = 0; i < 1000; i++) {
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));
				// Log every 100 blocks
				if ((i + 1) % 100 == 0) {
					System.out.println("Minted block " + (i + 1));
				}
			}
			System.out.println("Finished minting blocks.");

			// 9 blocks are trimmed (this specifies the first untrimmed height)
			repository.getBlockRepository().setOnlineAccountsSignaturesTrimHeight(10);
			repository.getATRepository().setAtTrimHeight(10);
			System.out.println("Set trim heights to 10.");

			// Check the max archive height
			final int maximumArchiveHeight = BlockArchiveWriter.getMaxArchiveHeight(repository);
			System.out.println("Maximum archive height (Expected 9): " + maximumArchiveHeight);
			assertEquals(9, maximumArchiveHeight);

			// Write blocks 2-9 to the archive
			System.out.println("Writing blocks 2 to " + maximumArchiveHeight + " to the archive...");
			BlockArchiveWriter writer = new BlockArchiveWriter(0, maximumArchiveHeight, repository);
			writer.setShouldEnforceFileSizeTarget(false); // To avoid the need to pre-calculate file sizes
			BlockArchiveWriter.BlockArchiveWriteResult result = writer.write();
			System.out.println("Finished writing blocks to archive. Result: " + result);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, result);

			// Make sure that the archive contains the correct number of blocks
			System.out.println("Archive contains " + writer.getWrittenCount() + " blocks. (Expected 8)");
			assertEquals(9 - 1, writer.getWrittenCount());

			// Increment block archive height
			repository.getBlockArchiveRepository().setBlockArchiveHeight(writer.getWrittenCount());
			repository.saveChanges();
			assertEquals(9 - 1, repository.getBlockArchiveRepository().getBlockArchiveHeight());
			System.out.println("Block archive height updated to: " + (9 - 1));

			// Ensure the file exists
			File outputFile = writer.getOutputPath().toFile();
			assertTrue(outputFile.exists());
			System.out.println("Archive file exists at: " + outputFile.getAbsolutePath());

			// Check blocks 3-9
			System.out.println("Checking blocks 2 to 9...");
			for (Integer testHeight = 2; testHeight <= 9; testHeight++) {

				System.out.println("Reading block " + testHeight + " from the archive...");
				// Read a block from the archive
				BlockArchiveReader reader = BlockArchiveReader.getInstance();
				BlockTransformation blockInfo = reader.fetchBlockAtHeight(testHeight);
				BlockData archivedBlockData = blockInfo.getBlockData();
				byte[] archivedAtStateHash = blockInfo.getAtStatesHash();
				List<TransactionData> archivedTransactions = blockInfo.getTransactions();

				// Read the same block from the repository
				BlockData repositoryBlockData = repository.getBlockRepository().fromHeight(testHeight);
				ATStateData repositoryAtStateData = repository.getATRepository().getATStateAtHeight(atAddress, testHeight);

				// Ensure the repository has full AT state data
				assertNotNull(repositoryAtStateData.getStateHash());
				assertNotNull(repositoryAtStateData.getStateData());

				// Check the archived AT state
				if (testHeight == 2) {
					System.out.println("Checking block " + testHeight + " AT state data (expected transactions)...");
					assertEquals(1, archivedTransactions.size());
					assertEquals(Transaction.TransactionType.DEPLOY_AT, archivedTransactions.get(0).getType());
				}
				else {
					System.out.println("Checking block " + testHeight + " AT state data (no transactions expected)...");
					// Blocks 3+ shouldn't have any transactions
					assertTrue(archivedTransactions.isEmpty());
				}

				// Ensure the archive has the AT states hash
				System.out.println("Checking block " + testHeight + " AT states hash...");
				assertNotNull(archivedAtStateHash);

				// Also check the online accounts count and height
				assertEquals(1, archivedBlockData.getOnlineAccountsCount());
				assertEquals(testHeight, archivedBlockData.getHeight());

				// Ensure the values match
				System.out.println("Comparing block " + testHeight + " data...");
				assertEquals(archivedBlockData.getHeight(), repositoryBlockData.getHeight());
				assertArrayEquals(archivedBlockData.getSignature(), repositoryBlockData.getSignature());
				assertEquals(archivedBlockData.getOnlineAccountsCount(), repositoryBlockData.getOnlineAccountsCount());
				assertArrayEquals(archivedBlockData.getMinterSignature(), repositoryBlockData.getMinterSignature());
				assertEquals(archivedBlockData.getATCount(), repositoryBlockData.getATCount());
				assertEquals(archivedBlockData.getOnlineAccountsCount(), repositoryBlockData.getOnlineAccountsCount());
				assertArrayEquals(archivedBlockData.getReference(), repositoryBlockData.getReference());
				assertEquals(archivedBlockData.getTimestamp(), repositoryBlockData.getTimestamp());
				assertEquals(archivedBlockData.getATFees(), repositoryBlockData.getATFees());
				assertEquals(archivedBlockData.getTotalFees(), repositoryBlockData.getTotalFees());
				assertEquals(archivedBlockData.getTransactionCount(), repositoryBlockData.getTransactionCount());
				assertArrayEquals(archivedBlockData.getTransactionsSignature(), repositoryBlockData.getTransactionsSignature());

				Block restored = new Block(repository, archivedBlockData, archivedTransactions, archivedAtStateHash);
				assertArrayEquals(BlockTransformer.toBytesV2(new Block(repository, repositoryBlockData)),
						BlockTransformer.toBytesV2(restored));
			}

			// Check block 10 (unarchived)
			System.out.println("Checking block 10 (should not be in archive)...");
			BlockArchiveReader reader = BlockArchiveReader.getInstance();
			BlockTransformation blockInfo = reader.fetchBlockAtHeight(10);
			assertNull(blockInfo);

			System.out.println("testArchivedAtStates completed successfully.");
		}

	}

	@Test
	public void testArchiveAndPrune() throws DataException, InterruptedException, TransformationException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {

			System.out.println("Starting testArchiveAndPrune");

			// Deploy an AT so that we have AT state data
			System.out.println("Deploying AT...");
			PrivateKeyAccount deployer = Common.getTestAccount(repository, "alice");
			byte[] creationBytes = AtUtils.buildSimpleAT();
			long fundingAmount = 1_00000000L;
			AtUtils.doDeployAT(repository, deployer, creationBytes, fundingAmount);
			System.out.println("AT deployed successfully.");

			// Mint some blocks so that we are able to archive them later
			System.out.println("Minting 1000 blocks...");
			for (int i = 0; i < 1000; i++) {
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));
				// Log every 100 blocks
				if ((i + 1) % 100 == 0) {
					System.out.println("Minted block " + (i + 1));
				}
			}
			System.out.println("Finished minting blocks.");

			// Assume 900 blocks are trimmed (this specifies the first untrimmed height)
			repository.getBlockRepository().setOnlineAccountsSignaturesTrimHeight(901);
			repository.getATRepository().setAtTrimHeight(901);
			System.out.println("Set trim heights to 901.");

			// Check the max archive height - this should be one less than the first untrimmed height
			final int maximumArchiveHeight = BlockArchiveWriter.getMaxArchiveHeight(repository);
			System.out.println("Maximum archive height (Expected 900): " + maximumArchiveHeight);
			assertEquals(900, maximumArchiveHeight);

			// Write blocks 2-900 to the archive
			System.out.println("Writing blocks 2 to " + maximumArchiveHeight + " to the archive...");
			BlockArchiveWriter writer = new BlockArchiveWriter(0, maximumArchiveHeight, repository);
			writer.setShouldEnforceFileSizeTarget(false); // To avoid the need to pre-calculate file sizes
			BlockArchiveWriter.BlockArchiveWriteResult result = writer.write();
			System.out.println("Finished writing blocks to archive. Result: " + result);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, result);

			// Make sure that the archive contains the correct number of blocks
			System.out.println("Archive contains " + writer.getWrittenCount() + " blocks. (Expected 899)");
			assertEquals(900 - 1, writer.getWrittenCount());

			// Increment block archive height
			repository.getBlockArchiveRepository().setBlockArchiveHeight(901);
			repository.saveChanges();
			assertEquals(901, repository.getBlockArchiveRepository().getBlockArchiveHeight());

			// Ensure the file exists
			File outputFile = writer.getOutputPath().toFile();
			assertTrue(outputFile.exists());
			System.out.println("Archive file exists at: " + outputFile.getAbsolutePath());

			// Ensure the SQL repository contains blocks 2 and 900...
			System.out.println("Verifying that blocks 2 and 900 exist in the repository...");
			assertNotNull(repository.getBlockRepository().fromHeight(2));
			assertNotNull(repository.getBlockRepository().fromHeight(900));
			System.out.println("Blocks 2 and 900 are present in the repository.");

			// Prune all the archived blocks
			System.out.println("Pruning blocks 2 to 900...");
			int numBlocksPruned = repository.getBlockRepository().pruneBlocks(0, 900);
			System.out.println("Number of blocks pruned (Expected 899): " + numBlocksPruned);
			assertEquals(900-1, numBlocksPruned);
			repository.getBlockRepository().setBlockPruneHeight(901);

			// Prune the AT states for the archived blocks
			System.out.println("Pruning AT states up to height 900...");
			repository.saveChanges();
			int numATStatesPruned = repository.getATRepository().pruneAtStates(0, 900);
				System.out.println("Number of AT block results pruned (Expected 899): " + numATStatesPruned);
				assertEquals(900-1, numATStatesPruned);
			repository.getATRepository().setAtPruneHeight(901);

			// Now ensure the SQL repository is missing blocks 2 and 900...
			System.out.println("Verifying that blocks 2 and 900 have been pruned...");
			assertNull(repository.getBlockRepository().fromHeight(2));
			assertNull(repository.getBlockRepository().fromHeight(900));
			System.out.println("Blocks 2 and 900 have been successfully pruned.");

			// ... but it's not missing blocks 1 and 901 (we don't prune the genesis block)
			System.out.println("Verifying that blocks 1 and 901 still exist...");
			assertNotNull(repository.getBlockRepository().fromHeight(1));
			assertNotNull(repository.getBlockRepository().fromHeight(901));
			System.out.println("Blocks 1 and 901 are present in the repository.");

			// Validate the latest block height in the repository
			int lastBlockHeight = repository.getBlockRepository().getLastBlock().getHeight();
			System.out.println("Latest block height in repository (Expected 1002): " + lastBlockHeight);
			assertEquals(1002, lastBlockHeight);

			System.out.println("testArchiveAndPrune completed successfully.");
		}
	}

	@Test
	public void testTrimArchivePruneAndOrphan() throws DataException, InterruptedException, TransformationException, IOException {
		try (final Repository repository = RepositoryManager.getRepository()) {

			System.out.println("Starting testTrimArchivePruneAndOrphan");

			// Deploy an AT so that we have AT state data
			System.out.println("Deploying AT...");
			PrivateKeyAccount deployer = Common.getTestAccount(repository, "alice");
			byte[] creationBytes = AtUtils.buildSimpleAT();
			long fundingAmount = 1_00000000L;
			AtUtils.doDeployAT(repository, deployer, creationBytes, fundingAmount);
			System.out.println("AT deployed successfully.");

			// Mint some blocks so that we are able to archive them later
			System.out.println("Minting 1000 blocks...");
			for (int i = 0; i < 1000; i++) {
				BlockMinter.mintTestingBlock(repository, Common.getTestAccount(repository, "alice-reward-share"));
				// Log every 100 blocks
				if ((i + 1) % 100 == 0) {
					System.out.println("Minted block " + (i + 1));
				}
			}
			System.out.println("Finished minting blocks.");

			// Make sure that block 500 has full AT state data and data hash
			System.out.println("Verifying block 500 AT state data...");
			List<ATStateData> block500AtStatesData = repository.getATRepository().getBlockATStatesAtHeight(500);
			ATStateData atStatesData = repository.getATRepository().getATStateAtHeight(block500AtStatesData.get(0).getATAddress(), 500);
			assertNotNull(atStatesData.getStateHash());
			assertNotNull(atStatesData.getStateData());
			System.out.println("Block 500 AT state data verified.");

			// Trim the first 500 blocks
			System.out.println("Trimming first 500 blocks...");
			repository.getBlockRepository().trimOldOnlineAccountsSignatures(0, 500);
			repository.getBlockRepository().setOnlineAccountsSignaturesTrimHeight(501);
			repository.getATRepository().trimAtStates(0, 500, 1000);
			repository.getATRepository().setAtTrimHeight(501);
			System.out.println("Trimming completed.");

				// Content-addressed payloads can remain readable when a newer/current state
				// shares the same immutable bytes.
			System.out.println("Checking block 499 AT state data...");
			List<ATStateData> block499AtStatesData = repository.getATRepository().getBlockATStatesAtHeight(499);
			atStatesData = repository.getATRepository().getATStateAtHeight(block499AtStatesData.get(0).getATAddress(), 499);
			assertNotNull(atStatesData.getStateHash());
				assertNotNull(atStatesData.getStateData());
				System.out.println("Block 499 shares a retained immutable payload as expected.");

			// ... but block 500 should have the full data (due to being retained as the "latest" AT state in the trimmed range
			System.out.println("Verifying block 500 AT state data again...");
			block500AtStatesData = repository.getATRepository().getBlockATStatesAtHeight(500);
			atStatesData = repository.getATRepository().getATStateAtHeight(block500AtStatesData.get(0).getATAddress(), 500);
			assertNotNull(atStatesData.getStateHash());
			assertNotNull(atStatesData.getStateData());
			System.out.println("Block 500 AT state data contains full data.");

			// ... and block 501 should also have the full data
			System.out.println("Verifying block 501 AT state data...");
			List<ATStateData> block501AtStatesData = repository.getATRepository().getBlockATStatesAtHeight(501);
			atStatesData = repository.getATRepository().getATStateAtHeight(block501AtStatesData.get(0).getATAddress(), 501);
			assertNotNull(atStatesData.getStateHash());
			assertNotNull(atStatesData.getStateData());
			System.out.println("Block 501 AT state data contains full data.");

			// Check the max archive height - this should be one less than the first untrimmed height
			final int maximumArchiveHeight = BlockArchiveWriter.getMaxArchiveHeight(repository);
			System.out.println("Maximum archive height determined (Expected 500): " + maximumArchiveHeight);
			assertEquals(500, maximumArchiveHeight);

			BlockData block3DataPreArchive = repository.getBlockRepository().fromHeight(3);

			// Write blocks 2-500 to the archive
			System.out.println("Writing blocks 2 to " + maximumArchiveHeight + " to the archive...");
			BlockArchiveWriter writer = new BlockArchiveWriter(0, maximumArchiveHeight, repository);
			writer.setShouldEnforceFileSizeTarget(false); // To avoid the need to pre-calculate file sizes
			BlockArchiveWriter.BlockArchiveWriteResult result = writer.write();
			System.out.println("Finished writing blocks to archive. Result: " + result);
			assertEquals(BlockArchiveWriter.BlockArchiveWriteResult.OK, result);

			// Make sure that the archive contains the correct number of blocks
			System.out.println("Number of blocks written to archive (Expected 499): " + writer.getWrittenCount());
			assertEquals(500 - 1, writer.getWrittenCount()); // -1 for the genesis block

			// Increment block archive height
			repository.getBlockArchiveRepository().setBlockArchiveHeight(writer.getWrittenCount());
			repository.saveChanges();
			assertEquals(500 - 1, repository.getBlockArchiveRepository().getBlockArchiveHeight());
			System.out.println("Block archive height updated to: " + (500 - 1));

			// Ensure the file exists
			File outputFile = writer.getOutputPath().toFile();
			assertTrue(outputFile.exists());
			System.out.println("Archive file exists at: " + outputFile.getAbsolutePath());

			// Ensure the SQL repository contains blocks 2 and 500...
			System.out.println("Verifying that blocks 2 and 500 exist in the repository...");
			assertNotNull(repository.getBlockRepository().fromHeight(2));
			assertNotNull(repository.getBlockRepository().fromHeight(500));
			System.out.println("Blocks 2 and 500 are present in the repository.");

			// Prune all the archived blocks
			System.out.println("Pruning blocks 2 to 500...");
			int numBlocksPruned = repository.getBlockRepository().pruneBlocks(0, 500);
			System.out.println("Number of blocks pruned (Expected 499): " + numBlocksPruned);
			assertEquals(500-1, numBlocksPruned);
			repository.getBlockRepository().setBlockPruneHeight(501);

			// Prune the AT states for the archived blocks
			System.out.println("Pruning AT states up to height 500...");
			repository.saveChanges();
			int numATStatesPruned = repository.getATRepository().pruneAtStates(2, 500);
			System.out.println("Number of AT block results pruned (Expected 499): " + numATStatesPruned);
			assertEquals(499, numATStatesPruned);
			repository.getATRepository().setAtPruneHeight(501);

			// Now ensure the SQL repository is missing blocks 2 and 500...
			System.out.println("Verifying that blocks 2 and 500 have been pruned...");
			assertNull(repository.getBlockRepository().fromHeight(2));
			assertNull(repository.getBlockRepository().fromHeight(500));
			System.out.println("Blocks 2 and 500 have been successfully pruned.");

			// ... but it's not missing blocks 1 and 501 (we don't prune the genesis block)
			System.out.println("Verifying that blocks 1 and 501 still exist...");
			assertNotNull(repository.getBlockRepository().fromHeight(1));
			assertNotNull(repository.getBlockRepository().fromHeight(501));
			System.out.println("Blocks 1 and 501 are present in the repository.");

			// Validate the latest block height in the repository
			int lastBlockHeight = repository.getBlockRepository().getLastBlock().getHeight();
			System.out.println("Latest block height in repository (Expected 1002): " + lastBlockHeight);
			assertEquals(1002, lastBlockHeight);

			// Now orphan some unarchived blocks.
			System.out.println("Orphaning 500 blocks...");
			BlockUtils.orphanBlocks(repository, 500);
			int currentLastBlockHeight = repository.getBlockRepository().getLastBlock().getHeight();
			System.out.println("New last block height after orphaning (Expected 502): " + currentLastBlockHeight);
			assertEquals(502, currentLastBlockHeight);

			// We're close to the lower limit of the SQL database now, so
			// we need to import some blocks from the archive
			System.out.println("Importing blocks 401 to 500 from the archive...");
			BlockArchiveUtils.importFromArchive(401, 500, repository);

			// Ensure the SQL repository now contains block 401 but not 400...
			System.out.println("Verifying that block 401 exists and block 400 does not...");
			assertNotNull(repository.getBlockRepository().fromHeight(401));
			assertNull(repository.getBlockRepository().fromHeight(400));
			System.out.println("Block 401 exists, block 400 does not.");

			// Import the remaining 399 blocks
			System.out.println("Importing blocks 2 to 400 from the archive...");
			BlockArchiveUtils.importFromArchive(2, 400, repository);

			// Verify that block 3 matches the original
			System.out.println("Verifying that block 3 matches the original data...");
			BlockData block3DataPostArchive = repository.getBlockRepository().fromHeight(3);
			assertArrayEquals(block3DataPreArchive.getSignature(), block3DataPostArchive.getSignature());
			assertEquals(block3DataPreArchive.getHeight(), block3DataPostArchive.getHeight());
			System.out.println("Block 3 data matches the original.");

			// These unpruned blocks still have individual AT receipts in the repository.
			// The retained-state row supplies the exact VM payload at the trim boundary.
			System.out.println("Orphaning 1 more block...");
			BlockUtils.orphanBlocks(repository, 1);
			System.out.println("Orphaned 1 block successfully.");
			System.out.println("Orphaning the retained AT boundary block...");
			BlockUtils.orphanBlocks(repository, 1);
			System.out.println("Retained AT boundary block orphaned successfully.");

			// V2 imports only the combined AT hash, so the next block's pruned individual
			// state summaries are unavailable even before we try to load its parent payload.
			System.out.println("Attempting to orphan beyond retained AT data...");
			int retainedBoundaryHeight = repository.getBlockRepository().getBlockchainHeight();
			int expectedATCount = repository.getBlockRepository().getLastBlock().getATCount();
			assertTrue(expectedATCount > 0);
			assertTrue(repository.getATRepository().getBlockATStatesAtHeight(retainedBoundaryHeight).isEmpty());
			try {
				BlockUtils.orphanBlocks(repository, 1);
				fail("Orphaning without individual AT state summaries must fail");
			} catch (DataException e) {
				assertEquals(String.format("AT state summary count mismatch at block %d: expected %d, found 0",
						retainedBoundaryHeight, expectedATCount), e.getMessage());
			} finally {
				repository.discardChanges();
			}

			assertEquals(retainedBoundaryHeight, repository.getBlockRepository().getBlockchainHeight());

			System.out.println("testTrimArchivePruneAndOrphan completed successfully.");
		}
	}


	private void deleteArchiveDirectory() {
		// Delete archive directory if exists
		Path archivePath = Paths.get(Settings.getInstance().getRepositoryPath(), "archive").toAbsolutePath();
		try {
			FileUtils.deleteDirectory(archivePath.toFile());
			System.out.println("Deleted archive directory at: " + archivePath);
		} catch (IOException e) {

			System.out.println("Failed to delete archive directory: " + e.getMessage());
		}
	}

}
