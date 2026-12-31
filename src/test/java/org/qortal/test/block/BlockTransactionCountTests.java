package org.qortal.test.block;

import org.junit.Before;
import org.junit.Test;
import org.qortal.block.Block;
import org.qortal.data.block.BlockData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.transform.TransformationException;
import org.qortal.transform.block.BlockTransformer;

import java.nio.ByteBuffer;

import static org.junit.Assert.*;

public class BlockTransactionCountTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testNegativeCountIsRefused() throws DataException, TransformationException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			Block block = BlockUtils.mintBlock(repository);

			BlockData blockData = BlockTransformer.fromBytes(BlockTransformer.toBytes(block)).getBlockData();
			assertEquals(0, blockData.getTransactionCount());

			block.getBlockData().setTransactionCount(-1);
			byte[] bytes = BlockTransformer.toBytes(block);
			byte[] bytesV2 = BlockTransformer.toBytesV2(block);

			try {
				BlockTransformer.fromBytes(bytes);
				fail("A negative count should be refused");
			} catch (TransformationException e) {
				// Expected
			}

			try {
				BlockTransformer.fromByteBufferV2(ByteBuffer.wrap(bytesV2));
				fail("A negative count should be refused");
			} catch (TransformationException e) {
				// Expected
			}
		}
	}

}
