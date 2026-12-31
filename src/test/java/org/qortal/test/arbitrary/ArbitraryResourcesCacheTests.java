package org.qortal.test.arbitrary;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.metadata.ArbitraryDataTransactionMetadata;
import org.qortal.arbitrary.misc.Service;
import org.qortal.controller.arbitrary.ArbitraryDataCacheManager;
import org.qortal.controller.arbitrary.ArbitraryDataManager;
import org.qortal.data.arbitrary.ArbitraryResourceData;
import org.qortal.data.transaction.ArbitraryTransactionData.Method;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.ArbitraryUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.RegisterNameTransaction;
import org.qortal.utils.Base58;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

public class ArbitraryResourcesCacheTests extends Common {

    private static final String NAME = "TEST";
    private static final Service SERVICE = Service.ARBITRARY_DATA;

    @Before
    public void beforeTest() throws DataException, IllegalAccessException {
        Common.useDefaultSettings();

        // Set difficulty to 1 to speed up the tests
        FieldUtils.writeField(ArbitraryDataManager.getInstance(), "powDifficulty", 1, true);
    }

    @Test
    public void testLimitTagsAfterRemovingInvalidTags() {
        String tooLong = "a tag that is over the 20 character limit";

        assertEquals(Arrays.asList("1", "2", "3", "4"),
                ArbitraryDataTransactionMetadata.limitTags(Arrays.asList("1", tooLong, "2", "", "3", "4")));
        assertEquals(Arrays.asList("1", "2", "3", "4", "5"),
                ArbitraryDataTransactionMetadata.limitTags(Arrays.asList("1", tooLong, "2", "3", "4", "5", "6")));
        assertTrue(ArbitraryDataTransactionMetadata.limitTags(Arrays.asList("", "", "", "", "", "")).isEmpty());
    }

    @Test
    public void testCacheBuildWithInvalidTags() throws Exception {
        this.assertCacheBuildSurvives("{\"title\": \"test\", \"tags\": [\"1\", \"\", \"\", \"\", \"\", \"\"]}");
    }

    @Test
    public void testCacheBuildWithUnreadableMetadata() throws Exception {
        this.assertCacheBuildSurvives("not JSON");
    }

    @Test
    public void testCacheBuildWithInvalidChunkHash() throws Exception {
        this.assertCacheBuildSurvives("{\"title\": \"test\", \"chunks\": [\"0OIl\"]}");
    }

    @Test
    public void testInvalidChunkHashesAreRefused() throws Exception {
        Path path = Files.createTempFile("ArbitraryResourcesCacheTests", null);

        for (String chunkHash : Arrays.asList("0OIl", "")) {
            Files.writeString(path, "{\"chunks\": [\"" + chunkHash + "\"]}");
            try {
                new ArbitraryDataTransactionMetadata(path).read();
                fail("Shouldn't accept chunk hash: " + chunkHash);
            } catch (DataException e) {
                // Expected
            }
        }
    }

    /** Publishes a resource with this metadata, and ensures that the other resources still end up in the cache. */
    private void assertCacheBuildSurvives(String metadata) throws Exception {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), NAME, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            for (String identifier : Arrays.asList("first", "second", "third")) {
                Path path = ArbitraryUtils.generateRandomDataPath(1000);
                ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, Base58.encode(alice.getPublicKey()),
                        path, NAME, identifier, Method.PUT, SERVICE, alice, 100);
                if (identifier.equals("second")) {
                    Files.writeString(arbitraryDataFile.getMetadataFile().getFilePath(), metadata);
                }
            }

            for (ArbitraryResourceData resource : repository.getArbitraryRepository().getArbitraryResources(null, null, true)) {
                repository.getArbitraryRepository().delete(resource);
            }
            repository.saveChanges();

            assertTrue(ArbitraryDataCacheManager.getInstance().buildArbitraryResourcesCache(repository, true));

            List<ArbitraryResourceData> resources = repository.getArbitraryRepository().getArbitraryResources(null, null, true);
            assertEquals(3, resources.size());
        }
    }

}
