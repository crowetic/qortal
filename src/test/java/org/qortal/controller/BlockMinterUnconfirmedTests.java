package org.qortal.controller;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.BlockChain;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.AccountUtils;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.transaction.RewardShareTransaction;
import org.qortal.utils.NTP;

import java.util.Map;

import static org.junit.Assert.*;

public class BlockMinterUnconfirmedTests extends Common {

    @Before
    @SuppressWarnings("unchecked")
    public void beforeTest() throws DataException, IllegalAccessException {
        Common.useDefaultSettings();
        NTP.setFixedOffset(0L);

        // Reward-shares can't be confirmed in the last blocks of each batch of 10
        FieldUtils.writeField(BlockChain.getInstance(), "blockRewardBatchStartHeight", 0, true);
        FieldUtils.writeField(BlockChain.getInstance(), "blockRewardBatchSize", 10, true);
        FieldUtils.writeField(BlockChain.getInstance(), "blockRewardBatchAccountsBlockCount", 3, true);
        ((Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true))
                .put("unconfirmableRewardSharesHeight", 0L);
    }

    @Test
    public void testFutureRewardShareInUnconfirmableBlock() throws DataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            // Mint up to a height where reward-shares can't be confirmed
            RewardShareTransaction probe = new RewardShareTransaction(repository, AccountUtils.createRewardShare(repository, "alice", "bob", 0));
            while (probe.isConfirmableAtHeight(repository.getBlockRepository().getBlockchainHeight() + 1)) {
                BlockUtils.mintBlock(repository);
            }

            // Not valid yet for the next block, and not confirmable at its height either
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            TransactionData rewardShare = AccountUtils.createRewardShare(repository, "alice", "bob", 0);
            rewardShare.setTimestamp(NTP.getTime() + 20 * 60 * 1000L);
            TransactionUtils.signAndImportValid(repository, rewardShare, alice);

            int height = repository.getBlockRepository().getBlockchainHeight();
            BlockUtils.mintBlock(repository);
            assertEquals(height + 1, repository.getBlockRepository().getBlockchainHeight());
        }
    }

}
