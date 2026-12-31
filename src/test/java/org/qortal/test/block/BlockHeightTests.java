package org.qortal.test.block;

import org.junit.Before;
import org.junit.Test;
import org.qortal.block.Block;
import org.qortal.block.Block.ValidationResult;
import org.qortal.data.at.ATStateData;
import org.qortal.data.block.BlockData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;

import java.util.Collections;

import static org.junit.Assert.assertEquals;

public class BlockHeightTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testHeightFollowsParent() throws DataException {
		try (final Repository repository = RepositoryManager.getRepository()) {
			BlockUtils.mintBlock(repository);
			BlockData blockData = BlockUtils.mintBlock(repository).getBlockData();
			BlockUtils.orphanLastBlock(repository);

			assertEquals(ValidationResult.OK, receivedBlock(repository, blockData).isValid());

			int height = blockData.getHeight();
			for (Integer wrongHeight : new Integer[] { null, 1, height - 1, height + 1 }) {
				BlockData wrongBlockData = new BlockData(blockData);
				wrongBlockData.setHeight(wrongHeight);
				assertEquals("Height " + wrongHeight, ValidationResult.HEIGHT_INCORRECT, receivedBlock(repository, wrongBlockData).isValid());
			}
		}
	}

	private static Block receivedBlock(Repository repository, BlockData blockData) {
		return new Block(repository, blockData, Collections.emptyList(), Collections.<ATStateData>emptyList());
	}

}
