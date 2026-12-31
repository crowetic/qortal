package org.qortal.test.minting;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.block.Block;
import org.qortal.block.BlockChain;
import org.qortal.data.group.GroupAdminData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.utils.Amounts;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.*;

/** Admins that get a part of the block reward. */
public class RewardAdminsTests extends Common {

	private static final int DEV_GROUP_ID = 1;

	private Map<String, Long> featureTriggers;
	private Long adminsReplaceFoundersHeight;

	@Before
	@SuppressWarnings("unchecked")
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();
		this.featureTriggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		this.adminsReplaceFoundersHeight = this.featureTriggers.put("adminsReplaceFoundersHeight", 0L);
	}

	@After
	public void afterTest() {
		this.featureTriggers.put("adminsReplaceFoundersHeight", this.adminsReplaceFoundersHeight);
	}

	/** Several blocks can be processed before the changes are committed */
	@Test
	public void testUncommittedAdminIsRewarded() throws Exception {
		try (final Repository repository = RepositoryManager.getRepository()) {
			Block block = BlockUtils.mintBlock(repository);
			String newAdmin = Common.generateRandomSeedAccount(repository).getAddress();
			assertFalse(getRewardedDevAdmins(block).containsKey(newAdmin));

			repository.getGroupRepository().save(new GroupAdminData(DEV_GROUP_ID, newAdmin, new byte[64]));
			assertTrue(getRewardedDevAdmins(block).containsKey(newAdmin));

			repository.discardChanges();
			assertFalse(getRewardedDevAdmins(block).containsKey(newAdmin));
		}
	}

	private static Map<String, Long> getRewardedDevAdmins(Block block) throws Exception {
		List<?> candidates = (List<?>) MethodUtils.invokeMethod(block, true, "determineBlockRewardCandidates", true);
		Object candidate = candidates.get(candidates.size() - 1);
		Field description = candidate.getClass().getDeclaredField("description");
		description.setAccessible(true);
		assertEquals("Dev Admins", description.get(candidate));

		Map<String, Long> balanceChanges = new HashMap<>();
		Method distribute = candidate.getClass().getDeclaredMethod("distribute", long.class, Map.class);
		distribute.setAccessible(true);
		distribute.invoke(candidate, 100L * Amounts.MULTIPLIER, balanceChanges);
		return balanceChanges;
	}

}
