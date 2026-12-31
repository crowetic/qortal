package org.qortal.test.arbitrary;

import org.junit.Test;
import org.qortal.controller.arbitrary.ArbitraryTransactionDataHashWrapper;
import org.qortal.data.arbitrary.ArbitraryResourceData;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.ArbitraryTransaction;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class ArbitraryCacheCommitTests extends Common {
	@Test
	public void cacheUpdatesOnlyFollowCommittedProcessing() throws Exception {
		Common.useDefaultSettings();
		try (Repository outer = RepositoryManager.getRepository()) {
			ArbitraryTransactionData data = new ArbitraryTransactionData(
					TestTransaction.generateBase(Common.getTestAccount(outer, "alice")), 5, 100, 0, 1,
					null, null, ArbitraryTransactionData.Method.PUT, null, ArbitraryTransactionData.Compression.NONE,
					new byte[] { 1 }, ArbitraryTransactionData.DataType.RAW_DATA, null, List.of());
			data.setSignature(new byte[64]);
			AtomicInteger updates = new AtomicInteger();
			ArbitraryTransaction transaction = new ArbitraryTransaction(outer, data) {
				@Override
				public void updateArbitraryResourceCacheIncludingMetadata(Repository cache,
						Set<ArbitraryTransactionDataHashWrapper> latest, Map<ArbitraryTransactionDataHashWrapper, ArbitraryResourceData> resources) {
					assertNotSame(outer, cache);
					updates.incrementAndGet();
				}
			};
			outer.setSavepoint();
			transaction.process();
			outer.rollbackToSavepoint();
			outer.saveChanges();
			assertEquals(0, updates.get());

			transaction.process();
			outer.discardChanges();
			outer.saveChanges();
			assertEquals(0, updates.get());

			transaction.process();
			assertEquals(0, updates.get());
			outer.saveChanges();
			assertEquals(1, updates.get());
		}
	}
}
