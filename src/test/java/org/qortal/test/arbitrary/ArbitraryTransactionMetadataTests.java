package org.qortal.test.arbitrary;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.arbitrary.ArbitraryDataDigest;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.ArbitraryDataFile.ResourceIdType;
import org.qortal.arbitrary.ArbitraryDataReader;
import org.qortal.arbitrary.ArbitraryDataResource;
import org.qortal.arbitrary.exception.MissingDataException;
import org.qortal.arbitrary.misc.Category;
import org.qortal.arbitrary.misc.Service;
import org.qortal.block.BlockChain;
import org.qortal.controller.arbitrary.ArbitraryDataCacheManager;
import org.qortal.controller.arbitrary.ArbitraryDataManager;
import org.qortal.controller.arbitrary.ArbitraryMetadataManager;
import org.qortal.controller.arbitrary.ArbitraryTransactionDataHashWrapper;
import org.qortal.data.arbitrary.ArbitraryResourceCursor;
import org.qortal.data.arbitrary.ArbitraryResourceData;
import org.qortal.data.arbitrary.ArbitraryResourceMetadata;
import org.qortal.data.arbitrary.ArbitraryResourceRepairCandidate;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.ArbitraryUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.ArbitraryTransaction;
import org.qortal.transaction.RegisterNameTransaction;
import org.qortal.utils.Base58;
import org.qortal.utils.NTP;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.Assert.*;

public class ArbitraryTransactionMetadataTests extends Common {

    @Before
    public void beforeTest() throws DataException, IllegalAccessException {
        Common.useDefaultSettings();

        // Set difficulty to 1 to speed up the tests
        FieldUtils.writeField(ArbitraryDataManager.getInstance(), "powDifficulty", 1, true);
    }

    @Test
    public void testMultipleChunks() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 100;
            int dataLength = 900; // Actual data length will be longer due to encryption

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Create PUT transaction
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name, identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize);

            // Check the chunk count is correct
            assertEquals(10, arbitraryDataFile.chunkCount());

            // Now build the latest data state for this name
            ArbitraryDataReader arbitraryDataReader = new ArbitraryDataReader(name, ResourceIdType.NAME, service, identifier);
            arbitraryDataReader.loadSynchronously(true);
            Path initialLayerPath = arbitraryDataReader.getFilePath();
            ArbitraryDataDigest initialLayerDigest = new ArbitraryDataDigest(initialLayerPath);
            initialLayerDigest.compute();

            // The payload must survive the round trip. Its *name* legitimately changes (a single
            // uploaded file is served as "data"), so a whole-tree digest comparison cannot hold.
            assertTrue("payload must round-trip unchanged",
                    payloadRoundTripped(path1, initialLayerPath));
        }
    }

    @Test
    public void testSingleChunkWithMetadata() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 1000; // Actual data length will be longer due to encryption

            String title = "Test title";
            String description = "Test description";
            List<String> tags = Arrays.asList("Test", "tag", "another tag");
            Category category = Category.QORTAL;

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Create PUT transaction
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name,
                    identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    title, description, tags, category);

            // Check the chunk count is correct
            assertEquals(0, arbitraryDataFile.chunkCount());

            // Check the metadata is correct
            assertEquals(title, arbitraryDataFile.getMetadata().getTitle());
            assertEquals(description, arbitraryDataFile.getMetadata().getDescription());
            assertEquals(tags, arbitraryDataFile.getMetadata().getTags());
            assertEquals(category, arbitraryDataFile.getMetadata().getCategory());
            assertEquals("text/plain", arbitraryDataFile.getMetadata().getMimeType());

            // Now build the latest data state for this name
            ArbitraryDataReader arbitraryDataReader = new ArbitraryDataReader(name, ResourceIdType.NAME, service, identifier);
            arbitraryDataReader.loadSynchronously(true);
            Path initialLayerPath = arbitraryDataReader.getFilePath();
            ArbitraryDataDigest initialLayerDigest = new ArbitraryDataDigest(initialLayerPath);
            initialLayerDigest.compute();

            assertTrue("payload must round-trip unchanged",
                    payloadRoundTripped(path1, initialLayerPath));
        }
    }

    @Test
    public void testSingleNonLocalChunkWithMetadata() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 1000; // Actual data length will be longer due to encryption

            String title = "Test title";
            String description = "Test description";
            List<String> tags = Arrays.asList("Test", "tag", "another tag");
            Category category = Category.QORTAL;

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Create PUT transaction
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name,
                    identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    title, description, tags, category);

            // Check the chunk count is correct
            assertEquals(0, arbitraryDataFile.chunkCount());

            // Check the metadata is correct
            assertEquals(title, arbitraryDataFile.getMetadata().getTitle());
            assertEquals(description, arbitraryDataFile.getMetadata().getDescription());
            assertEquals(tags, arbitraryDataFile.getMetadata().getTags());
            assertEquals(category, arbitraryDataFile.getMetadata().getCategory());
            assertEquals("text/plain", arbitraryDataFile.getMetadata().getMimeType());

            // Delete the file, to simulate that it hasn't been fetched from the network yet
            arbitraryDataFile.delete();

            boolean missingDataExceptionCaught = false;
            boolean ioExceptionCaught = false;

            // Now build the latest data state for this name
            ArbitraryDataReader arbitraryDataReader = new ArbitraryDataReader(name, ResourceIdType.NAME, service, identifier);
            try {
                arbitraryDataReader.loadSynchronously(true);
            }
            catch (MissingDataException e) {
                missingDataExceptionCaught = true;
            }
            catch (IOException e) {
                ioExceptionCaught = true;
            }

            // We expect a MissingDataException, not an IOException.
            // This is because MissingDataException means that the core has correctly identified a file is missing,
            // whereas an IOException would be due to trying to build without first having everything that is needed.
            assertTrue(missingDataExceptionCaught);
            assertFalse(ioExceptionCaught);
        }
    }

    @Test
    public void testDescriptiveMetadata() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 100;
            int dataLength = 900; // Actual data length will be longer due to encryption

            String title = "Test title";
            String description = "Test description";
            List<String> tags = Arrays.asList("Test", "tag", "another tag");
            Category category = Category.QORTAL;

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Create PUT transaction
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name,
                    identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    title, description, tags, category);

            // Check the chunk count is correct
            assertEquals(10, arbitraryDataFile.chunkCount());

            // Check the metadata is correct
            assertEquals(title, arbitraryDataFile.getMetadata().getTitle());
            assertEquals(description, arbitraryDataFile.getMetadata().getDescription());
            assertEquals(tags, arbitraryDataFile.getMetadata().getTags());
            assertEquals(category, arbitraryDataFile.getMetadata().getCategory());
            assertEquals("text/plain", arbitraryDataFile.getMetadata().getMimeType());

            // Now build the latest data state for this name
            ArbitraryDataReader arbitraryDataReader = new ArbitraryDataReader(name, ResourceIdType.NAME, service, identifier);
            arbitraryDataReader.loadSynchronously(true);
            Path initialLayerPath = arbitraryDataReader.getFilePath();
            ArbitraryDataDigest initialLayerDigest = new ArbitraryDataDigest(initialLayerPath);
            initialLayerDigest.compute();

            assertTrue("payload must round-trip unchanged",
                    payloadRoundTripped(path1, initialLayerPath));
        }
    }

    @Test
    public void testUTF8Metadata() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 100;
            int dataLength = 900; // Actual data length will be longer due to encryption

            // Example (modified) strings from real world content
            String title = "Доля юаня в трансграничных Доля юаня в трансграничных";
            String description = "Когда рыночек порешал";
            List<String> tags = Arrays.asList("Доля", "юаня", "трансграничных");
            Category category = Category.OTHER;

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Create PUT transaction
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name,
                    identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    title, description, tags, category);

            // Check the chunk count is correct
            assertEquals(10, arbitraryDataFile.chunkCount());

            // Check the metadata is correct
            String expectedTrimmedTitle = "Доля юаня в трансграничных Доля юаня в тран";
            assertEquals(expectedTrimmedTitle, arbitraryDataFile.getMetadata().getTitle());
            assertEquals(description, arbitraryDataFile.getMetadata().getDescription());
            assertEquals(tags, arbitraryDataFile.getMetadata().getTags());
            assertEquals(category, arbitraryDataFile.getMetadata().getCategory());
            assertEquals("text/plain", arbitraryDataFile.getMetadata().getMimeType());
        }
    }

    @Test
    public void testMetadataLengths() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 100;
            int dataLength = 900; // Actual data length will be longer due to encryption

            String title = "title Lorem ipsum dolor sit amet, consectetur adipiscing elit. Praesent feugiat pretium";
            String description = "description Lorem ipsum dolor sit amet, consectetur adipiscing elit. Praesent feugiat pretium massa, non pulvinar mi pretium id. Ut gravida sapien vitae dui posuere tincidunt. Quisque in nibh est. Curabitur at blandit nunc, id aliquet neque. Nulla condimentum eget dolor a egestas. Vestibulum vel tincidunt ex. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia curae; Cras congue lacus in risus mattis suscipit. Quisque nisl eros, facilisis a lorem quis, vehicula bibendum.";
            List<String> tags = Arrays.asList("tag 1", "tag 2", "tag 3 that is longer than the 20 character limit", "tag 4", "tag 5", "tag 6", "tag 7");
            Category category = Category.CRYPTOCURRENCY;

            String expectedTitle = "title Lorem ipsum dolor sit amet, consectetur adipiscing elit. Praesent feugiat "; // 80 chars
            String expectedDescription = "description Lorem ipsum dolor sit amet, consectetur adipiscing elit. Praesent feugiat pretium massa, non pulvinar mi pretium id. Ut gravida sapien vitae dui posuere tincidunt. Quisque in nibh est. Curabitur at blandit nunc, id aliquet neque"; // 240 chars
            List<String> expectedTags = Arrays.asList("tag 1", "tag 2", "tag 4", "tag 5", "tag 6");

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Create PUT transaction
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name,
                    identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    title, description, tags, category);

            // Check the metadata is correct
            assertEquals(expectedTitle, arbitraryDataFile.getMetadata().getTitle());
            assertEquals(expectedDescription, arbitraryDataFile.getMetadata().getDescription());
            assertEquals(expectedTags, arbitraryDataFile.getMetadata().getTags());
            assertEquals(category, arbitraryDataFile.getMetadata().getCategory());
        }
    }

    @Test
    public void testSingleFileList() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 100;
            int dataLength = 900; // Actual data length will be longer due to encryption

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Add a few files at multiple levels
            byte[] data = new byte[1024];
            new Random().nextBytes(data);
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            Path file1 = Paths.get(path1.toString(), "file.txt");

            // Create PUT transaction
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, file1, name, identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize);

            // Check the file list metadata is correct
            assertEquals(1, arbitraryDataFile.getMetadata().getFiles().size());
            assertTrue(arbitraryDataFile.getMetadata().getFiles().contains("file.txt"));

            // Ensure the file list can be read back out again, when specified to be included
            ArbitraryResourceMetadata resourceMetadata = ArbitraryResourceMetadata.fromTransactionMetadata(arbitraryDataFile.getMetadata(), true);
            assertTrue(resourceMetadata.getFiles().contains("file.txt"));

            // Ensure it's not returned when specified to be excluded
            ArbitraryResourceMetadata resourceMetadataSimple = ArbitraryResourceMetadata.fromTransactionMetadata(arbitraryDataFile.getMetadata(), false);
            assertNull(resourceMetadataSimple.getFiles());

            // Single-file resources should have a MIME type
            assertEquals("text/plain", arbitraryDataFile.getMetadata().getMimeType());
        }
    }

    @Test
    public void testMultipleFileList() throws DataException, IOException, MissingDataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST"; // Can be anything for this test
            String identifier = null; // Not used for this test
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 100;
            int dataLength = 900; // Actual data length will be longer due to encryption

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Add a few files at multiple levels
            byte[] data = new byte[1024];
            new Random().nextBytes(data);
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            Files.write(Paths.get(path1.toString(), "image1.jpg"), data, StandardOpenOption.CREATE);

            Path subdirectory = Paths.get(path1.toString(), "subdirectory");
            Files.createDirectories(subdirectory);
            Files.write(Paths.get(subdirectory.toString(), "config.json"), data, StandardOpenOption.CREATE);

            // Create PUT transaction
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name, identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize);

            // Check the file list metadata is correct
            assertEquals(3, arbitraryDataFile.getMetadata().getFiles().size());
            assertTrue(arbitraryDataFile.getMetadata().getFiles().contains("file.txt"));
            assertTrue(arbitraryDataFile.getMetadata().getFiles().contains("image1.jpg"));
            assertTrue(arbitraryDataFile.getMetadata().getFiles().contains("subdirectory" + File.separator + "config.json"));

            // Ensure the file list can be read back out again, when specified to be included
            ArbitraryResourceMetadata resourceMetadata = ArbitraryResourceMetadata.fromTransactionMetadata(arbitraryDataFile.getMetadata(), true);
            assertTrue(resourceMetadata.getFiles().contains("file.txt"));
            assertTrue(resourceMetadata.getFiles().contains("image1.jpg"));
            assertTrue(resourceMetadata.getFiles().contains("subdirectory" + File.separator + "config.json"));

            // Ensure it's not returned when specified to be excluded
            // The entire object will be null because there is no metadata
            ArbitraryResourceMetadata resourceMetadataSimple = ArbitraryResourceMetadata.fromTransactionMetadata(arbitraryDataFile.getMetadata(), false);
            assertNull(resourceMetadataSimple);

            // Multi-file resources won't have a MIME type
            assertEquals(null, arbitraryDataFile.getMetadata().getMimeType());
        }
    }

    @Test
    public void testExistingCategories() {
        // Matching categories should be correctly located
        assertEquals(Category.QORTAL, Category.uncategorizedValueOf("QORTAL"));
        assertEquals(Category.TECHNOLOGY, Category.uncategorizedValueOf("TECHNOLOGY"));
    }

    @Test
    public void testMissingCategory() {
        // Missing or invalid categories should fall back to UNCATEGORIZED
        assertEquals(Category.UNCATEGORIZED, Category.uncategorizedValueOf("INVALID_CATEGORY"));
        assertEquals(Category.UNCATEGORIZED, Category.uncategorizedValueOf("Qortal")); // Case-sensitive match required
    }

    /**
     * Regression test for the "search results omit metadata" bug.
     * <p>
     * A resource can have its metadata file on disk yet no {@code ArbitraryMetadataCache} row, in
     * which case resource search omits the {@code metadata} object. The fix is that the metadata
     * reconciliation path must treat the missing row as "incomplete" and repair it from the local
     * file, rather than skipping the resource because the file exists.
     * <p>
     * This test reproduces the broken state (row deleted, file retained), proves the row-based check
     * reports it, then proves the repair path recreates the row so search exposes the metadata again.
     */
    @Test
    public void testMetadataCacheRowRepairedWhenFileExistsLocally() throws DataException, IOException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TEST";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 1000;

            String title = "Repair test title";
            String description = "Repair test description";
            List<String> tags = Arrays.asList("repair", "metadata", "cache");
            Category category = Category.QORTAL;

            // Register the name to Alice
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            // Publish the resource with metadata
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryDataFile arbitraryDataFile = ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name,
                    identifier, ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    title, description, tags, category);
            flushCacheUpdates();

            // Transaction processing should have created the metadata cache row
            assertTrue("Metadata cache row should exist after publishing",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            // Locate the latest transaction, which is what the repair path is given
            ArbitraryTransactionData latestTransactionData = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(latestTransactionData);
            assertNotNull(latestTransactionData.getMetadataHash());

            // The metadata file must be present locally - this is the precondition the old code checked
            ArbitraryDataFile metadataFile = ArbitraryDataFile.fromHash(
                    latestTransactionData.getMetadataHash(), latestTransactionData.getSignature());
            assertTrue("Metadata file should exist locally", metadataFile.exists());

            // Simulate the broken state: row missing, file still on disk
            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            // Identifiers are stored as "default" when null
            resourceData.identifier = "default";

            ArbitraryResourceMetadata metadataToDelete = new ArbitraryResourceMetadata();
            metadataToDelete.setArbitraryResourceData(resourceData);
            repository.getArbitraryRepository().delete(metadataToDelete);
            repository.saveChanges();

            // A file-existence check would wrongly report "nothing missing" here
            assertTrue("Metadata file should still exist after deleting the row", metadataFile.exists());
            // ...whereas the row-based check correctly reports the gap
            assertFalse("Metadata cache row should be missing after deletion",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            // Search must omit metadata while the row is absent
            ArbitraryResourceData beforeRepair = repository.getArbitraryRepository()
                    .getArbitraryResource(service, name, identifier);
            assertNotNull(beforeRepair);
            assertNull("Metadata should be omitted from search results while the row is missing", beforeRepair.metadata);

            // Run the repair path used by the metadata reconciliation loop
            ArbitraryTransaction repairTransaction = new ArbitraryTransaction(repository, latestTransactionData);
            repairTransaction.updateArbitraryResourceCacheIncludingMetadata(repository, new HashSet<>(0), new HashMap<>(0));
            repository.saveChanges();

            // The row must now be present again
            assertTrue("Metadata cache row should be repaired from the local file",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            // And search must expose the metadata again
            ArbitraryResourceData afterRepair = repository.getArbitraryRepository()
                    .getArbitraryResource(service, name, identifier);
            assertNotNull(afterRepair);
            assertNotNull("Metadata should be returned from search after repair", afterRepair.metadata);
            assertEquals(title, afterRepair.metadata.getTitle());
            assertEquals(description, afterRepair.metadata.getDescription());
            assertEquals(tags, afterRepair.metadata.getTags());
            assertEquals(category, afterRepair.metadata.getCategory());
        }
    }

    /**
     * The targeted repair must find a resource whose metadata row is missing, and must stop
     * reporting it once the row is restored.
     * <p>
     * This covers the gap that the sequential newest-first walk leaves behind: the anti-join is
     * keyed, so it reaches resources regardless of how old they are.
     */
    @Test
    public void testResourcesMissingMetadataCacheRowFindsAndClearsGap() throws DataException, IOException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "TARGETED";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 1000;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            Path path = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Targeted repair", "Targeted repair description",
                    Arrays.asList("targeted"), Category.QORTAL);
            flushCacheUpdates();

            // Healthy state: this resource must not be reported as missing
            assertFalse("Resource with a metadata row must not be reported as missing",
                    containsResource(repository, service, name, identifier));

            // Break it
            ArbitraryTransactionData latestTransactionData = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(latestTransactionData);

            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            resourceData.identifier = "default";

            ArbitraryResourceMetadata metadataToDelete = new ArbitraryResourceMetadata();
            metadataToDelete.setArbitraryResourceData(resourceData);
            repository.getArbitraryRepository().delete(metadataToDelete);
            repository.saveChanges();

            // The anti-join must now find it, regardless of its age
            assertTrue("Resource missing its metadata row must be reported by the targeted query",
                    containsResource(repository, service, name, identifier));

            // Repair it, then confirm it is no longer reported
            ArbitraryTransaction repairTransaction = new ArbitraryTransaction(repository, latestTransactionData);
            repairTransaction.updateArbitraryResourceCacheIncludingMetadata(repository, new HashSet<>(0), new HashMap<>(0));
            repository.saveChanges();

            assertFalse("Repaired resource must no longer be reported as missing",
                    containsResource(repository, service, name, identifier));
        }
    }

    /**
     * A metadata row that exists but holds no content must be reported as needing repair.
     * <p>
     * This is the distinction between "no row" and "a row the read path ignores". The resource
     * search attaches metadata only when {@code ArbitraryResourceMetadata.hasMetadata()} is true,
     * i.e. when at least one of title, description, tags or category is set. A row written from a
     * metadata file that parsed but carried nothing therefore looks exactly like a missing one to
     * every caller - but an anti-join that only tests for a NULL join column sees a healthy row and
     * never offers it for repair. The resource is then stuck: invisible in search and unreachable
     * by the sweep.
     */
    @Test
    public void testEmptyMetadataRowIsReportedForRepair() throws DataException, IOException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "HOLLOW";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 1000;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            Path path = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Hollow title", "Hollow description",
                    Arrays.asList("hollow"), Category.QORTAL);
            flushCacheUpdates();

            assertFalse("Resource with real metadata must not be reported as missing",
                    containsResource(repository, service, name, identifier));

            // Replace the populated row with an empty one, the shape a titleless metadata file
            // produces. Written directly so the test does not depend on the write-side guard.
            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            resourceData.identifier = "default";

            ArbitraryResourceMetadata emptyMetadata = new ArbitraryResourceMetadata();
            emptyMetadata.setArbitraryResourceData(resourceData);
            repository.getArbitraryRepository().save(emptyMetadata);
            repository.saveChanges();

            // The row exists, yet it renders as no metadata at all...
            final ArbitraryResourceRepairCandidate entry = findInPage(repository, service, name, identifier);
            assertNotNull("The search cache row must still be present", entry);
            assertNull("An empty metadata row carries no metadata to expose", entry.resource.metadata);

            // ...so it must be treated as repairable rather than as a healthy row.
            assertTrue("Metadata row with no content must be reported for repair",
                    containsResource(repository, service, name, identifier));
        }
    }

    /**
     * Paging must step over every resource exactly once, including rows that share a
     * {@code created_when} value.
     * <p>
     * This guards a specific regression class. {@code created_when} is the transaction timestamp
     * (not the block timestamp), so transactions sharing a timestamp form tie groups. Paging with
     * {@code created_when < cursor} silently
     * skips the rest of a tie group; paging with {@code <= cursor} and no tie-breaker re-reads one
     * forever. A previous version of the sweep also advanced its cursor by a single row per batch,
     * which was correct but quadratic, so it could never finish a real backlog.
     * <p>
     * The assertion is simply that repeated small pages, concatenated, cover the table without
     * duplicates - whatever the page size and however the timestamps cluster.
     */
    @Test
    public void testRepairPageWalkVisitsEveryResourceExactlyOnce() throws DataException, IOException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "PAGEWALK";
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 500;
            int resourceCount = 7;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            for (int i = 0; i < resourceCount; i++) {
                Path path = ArbitraryUtils.generateRandomDataPath(dataLength);
                ArbitraryUtils.createAndMintTxn(repository, publicKey58, path, name, "ident" + i,
                        ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                        "Page walk " + i, "description", Arrays.asList("walk"), Category.QORTAL);
            }
            flushCacheUpdates();

            // Walk with a page size that does not divide the resource count, so the final page is short.
            final int pageSize = 3;
            java.util.Set<String> seen = new java.util.HashSet<>();
            ArbitraryResourceCursor cursor = null;
            int pages = 0;

            while (true) {
                List<ArbitraryResourceRepairCandidate> page = repository.getArbitraryRepository()
                        .getResourcesMissingMetadataCacheRow(pageSize, cursor);
                assertNotNull(page);
                if (page.isEmpty()) {
                    break;
                }

                assertTrue("A page must never exceed the requested size", page.size() <= pageSize);

                for (ArbitraryResourceRepairCandidate candidate : page) {
                    ArbitraryResourceData row = candidate.resource;
                    if (service == row.service && name.equals(row.name) && row.identifier != null
                            && row.identifier.startsWith("ident")) {
                        assertTrue("Resource " + row.identifier + " was visited more than once",
                                seen.add(row.identifier));
                    }
                }

                ArbitraryResourceData last = page.get(page.size() - 1).resource;
                cursor = new ArbitraryResourceCursor(last.created, last.name, last.identifier, last.service.value);

                assertTrue("Page walk did not terminate", ++pages < 1000);
            }

            assertEquals("Every resource must be visited exactly once by the page walk",
                    resourceCount, seen.size());
        }
    }

    /**
     * Regression test for the metadata page-blocking bug.
     * <p>
     * Metadata JSON is parsed into a {@code chunks} list by Base58-decoding each entry. A corrupt
     * file containing invalid Base58 therefore raises a {@code NumberFormatException}, not a
     * checked exception. That runtime exception used to escape the fetch path and abort the whole
     * page/batch, blocking metadata fetching for every healthy resource behind it.
     * <p>
     * The fetch path must treat the file as invalid, delete it, and return {@code null} without
     * throwing. The read-only resource accessor must also return {@code null} rather than throw.
     */
    @Test
    public void testCorruptMetadataFileIsHandledWithoutAbortingPageFetch() throws DataException, IOException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "CORRUPTMETA";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 1000;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            Path path = ArbitraryUtils.generateRandomDataPath(dataLength);
            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Corrupt metadata", "Corrupt metadata description",
                    Arrays.asList("corrupt"), Category.QORTAL);
            flushCacheUpdates();

            ArbitraryTransactionData latestTransactionData = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(latestTransactionData);
            assertNotNull(latestTransactionData.getMetadataHash());

            ArbitraryDataFile metadataFile = ArbitraryDataFile.fromHash(
                    latestTransactionData.getMetadataHash(), latestTransactionData.getSignature());
            assertTrue("Metadata file should exist locally", metadataFile.exists());

            // Overwrite the metadata with valid JSON whose chunks contain invalid Base58.
            // "0OIl" contains characters excluded from the Base58 alphabet.
            String corruptJson = "{\"title\":\"Corrupt metadata\",\"chunks\":[\"0OIl\"]}";
            Files.write(metadataFile.getFilePath(), corruptJson.getBytes(StandardCharsets.UTF_8));

            ArbitraryDataResource resource = new ArbitraryDataResource(
                    name, ResourceIdType.NAME, service, identifier);

            // The read-only accessor must not propagate the runtime parse error.
            assertNull("Corrupt metadata must read as absent",
                    resource.getLatestTransactionMetadata());
            assertTrue("Read-only accessor must not delete the file", metadataFile.exists());

            // The metadata fetch path must delete the invalid file and return null.
            assertNull("Corrupt metadata fetch must return null",
                    ArbitraryMetadataManager.getInstance().fetchMetadata(resource, false));
            assertFalse("Corrupt metadata file must be deleted by the fetch path",
                    metadataFile.exists());
        }
    }

    /**
     * A row built from an older metadata hash must not count as up to date merely because a
     * non-empty row exists and the newer metadata file is already on disk.
     * <p>
     * This is the bootstrap case behind review point 9: the cache row still holds the previous
     * title, while the latest transaction points at a new hash whose file is local. The
     * hash-aware check and the repair sweep must both recognise the row as stale.
     */
    @Test
    public void testStaleMetadataHashWithNewerLocalFileIsRepaired() throws Exception {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "STALEHASH";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 100;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Old title", "Old description", Arrays.asList("old"), Category.QORTAL);
            flushCacheUpdates();

            ArbitraryTransactionData oldTransactionData = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(oldTransactionData);
            assertNotNull(oldTransactionData.getMetadataHash());

            // Ensure distinct transaction timestamps so "latest" is unambiguous.
            Thread.sleep(20L);
            Path path2 = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path2, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "New title", "New description", Arrays.asList("new"), Category.TECHNOLOGY);
            flushCacheUpdates();

            ArbitraryTransactionData latestTransactionData = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(latestTransactionData);
            assertNotNull(latestTransactionData.getMetadataHash());
            assertFalse("The two versions must have different metadata hashes",
                    Arrays.equals(oldTransactionData.getMetadataHash(), latestTransactionData.getMetadataHash()));

            // Leave a row that still records the older hash and title, while the newer metadata
            // file is already local - the stale state a bootstrap can produce.
            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            resourceData.identifier = "default";

            ArbitraryResourceMetadata staleMetadata = new ArbitraryResourceMetadata();
            staleMetadata.setArbitraryResourceData(resourceData);
            staleMetadata.setMetadataHash(oldTransactionData.getMetadataHash());
            staleMetadata.setTitle("Old title");
            staleMetadata.setDescription("Old description");
            staleMetadata.setTags(Arrays.asList("old"));
            staleMetadata.setCategory(Category.QORTAL);
            repository.getArbitraryRepository().save(staleMetadata);
            repository.saveChanges();

            // A non-empty row still exists, yet it does not match the latest metadata hash.
            assertTrue("Non-empty metadata row should still exist",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));
            assertFalse("Old row must not match the latest metadata hash",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier,
                            latestTransactionData.getMetadataHash()));

            ArbitraryResourceRepairCandidate candidate = findInPage(repository, service, name, identifier);
            assertNotNull(candidate);
            assertTrue("Stale metadata hash must be reported for repair", candidate.needsRepair);
            assertFalse(candidate.needsRemoval);
            assertArrayEquals(latestTransactionData.getMetadataHash(), candidate.latestMetadataHash);

            // Repair through the sweep's inline path, which reads the newer local metadata file.
            assertEquals(1, invokeRepairCandidatesInline(Collections.singletonList(candidate)));

            assertFalse("Repaired row must no longer be reported",
                    containsResource(repository, service, name, identifier));
            assertTrue("Repaired row must record the latest metadata hash",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier,
                            latestTransactionData.getMetadataHash()));

            ArbitraryResourceData repaired = repository.getArbitraryRepository()
                    .getArbitraryResource(service, name, identifier);
            assertNotNull(repaired);
            assertNotNull(repaired.metadata);
            assertEquals("New title", repaired.metadata.getTitle());
        }
    }

    /**
     * A node that already has a metadata row from an earlier version, where the latest version
     * withdrew metadata, must report and remove the stale row during the repair sweep.
     * <p>
     * New writes already delete the row when the latest transaction has no metadata hash; this
     * test covers the legacy rows that predate that fix.
     */
    @Test
    public void testWithdrawnMetadataLegacyRowIsRemovedBySweep() throws Exception {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "WITHDRAWN";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 100;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            Path path1 = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path1, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Withdraw me", "Withdrawn description", Arrays.asList("withdrawn"), Category.QORTAL);
            flushCacheUpdates();

            ArbitraryTransactionData versionWithMetadata = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(versionWithMetadata);
            assertNotNull(versionWithMetadata.getMetadataHash());
            assertTrue("Metadata row should exist before withdrawal",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            // Publish a single-chunk version with no title/description/tags/category, which
            // advertises a null metadata hash (metadata withdrawn).
            Thread.sleep(20L);
            Path path2 = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path2, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    null, null, null, null);
            flushCacheUpdates();

            ArbitraryTransactionData latestTransactionData = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(latestTransactionData);
            assertNull("Latest version should withdraw metadata", latestTransactionData.getMetadataHash());

            // Simulate a legacy database that still holds the old metadata row.
            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            resourceData.identifier = "default";

            ArbitraryResourceMetadata legacyStaleMetadata = new ArbitraryResourceMetadata();
            legacyStaleMetadata.setArbitraryResourceData(resourceData);
            legacyStaleMetadata.setMetadataHash(versionWithMetadata.getMetadataHash());
            legacyStaleMetadata.setTitle("Withdraw me");
            repository.getArbitraryRepository().save(legacyStaleMetadata);
            repository.saveChanges();

            assertTrue("Legacy stale metadata row exists",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            ArbitraryResourceRepairCandidate candidate = findInPage(repository, service, name, identifier);
            assertNotNull(candidate);
            assertTrue("Withdrawn metadata with an existing row must be flagged for removal",
                    candidate.needsRemoval);
            assertFalse(candidate.needsRepair);
            assertNull(candidate.latestMetadataHash);

            invokeRepairCandidatesInline(Collections.singletonList(candidate));

            assertFalse("Stale metadata row must be removed by the sweep",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            ArbitraryResourceData resource = repository.getArbitraryRepository()
                    .getArbitraryResource(service, name, identifier);
            assertNotNull(resource);
            assertNull("Resource search must no longer expose withdrawn metadata", resource.metadata);
        }
    }

    /**
     * Batch deletion must commit when a row was removed, and must leave the repository clean
     * when every requested row is already absent.
     * <p>
     * The existence check is what prevents a batch of already-clean rows from opening a
     * repository transaction that is then rolled back on close with the "CRITICAL BUG" warning.
     */
    @Test
    public void testDeleteArbitraryMetadataBatchCommitsAndSkipsMissingRows() throws Exception {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "BATCHDELETE";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 100;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            Path path = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Batch delete", "Batch delete description", Arrays.asList("batch"), Category.QORTAL);
            flushCacheUpdates();

            assertTrue("Metadata row should exist before deletion",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));

            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            resourceData.identifier = "default";

            ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
            metadata.setArbitraryResourceData(resourceData);

            int deleted = repository.getArbitraryRepository()
                    .deleteArbitraryMetadataBatch(Collections.singletonList(metadata));
            assertEquals("Existing row must be deleted", 1, deleted);
            assertFalse("Delete must be committed",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));
            assertFalse("Successful batch delete must not leave an open transaction",
                    (Boolean) FieldUtils.readField(repository, "inTransaction", true));

            int deletedAgain = repository.getArbitraryRepository()
                    .deleteArbitraryMetadataBatch(Collections.singletonList(metadata));
            assertEquals("Missing row must be ignored", 0, deletedAgain);
            assertFalse("Skipping a missing row must not open a transaction",
                    (Boolean) FieldUtils.readField(repository, "inTransaction", true));
        }
    }

    /**
     * A legacy metadata row with a NULL hash must be recognised as usable, and distinguished from
     * a row that is genuinely missing or empty so backfilling the hash can be logged quietly.
     */
    @Test
    public void testMetadataRowWithMissingHashIsDetected() throws Exception {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            String publicKey58 = Base58.encode(alice.getPublicKey());
            String name = "MISSINGHASH";
            String identifier = null;
            Service service = Service.ARBITRARY_DATA;
            int chunkSize = 10000;
            int dataLength = 100;

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), name, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            long fee = BlockChain.getInstance().getUnitFeeAtTimestamp(NTP.getTime());
            Path path = ArbitraryUtils.generateRandomDataPath(dataLength);
            ArbitraryUtils.createAndMintTxn(repository, publicKey58, path, name, identifier,
                    ArbitraryTransactionData.Method.PUT, service, alice, chunkSize, fee, false,
                    "Legacy title", "Legacy description", Arrays.asList("legacy"), Category.QORTAL);
            flushCacheUpdates();

            ArbitraryResourceData resourceData = new ArbitraryResourceData();
            resourceData.service = service;
            resourceData.name = name;
            resourceData.identifier = "default";

            // A usable row written before metadata hashes were stored.
            ArbitraryResourceMetadata legacyMetadata = new ArbitraryResourceMetadata();
            legacyMetadata.setArbitraryResourceData(resourceData);
            legacyMetadata.setTitle("Legacy title");
            legacyMetadata.setDescription("Legacy description");
            repository.getArbitraryRepository().save(legacyMetadata);
            repository.saveChanges();

            assertTrue("Legacy row should still be usable",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier));
            assertTrue("Legacy row should be identified as missing only its hash",
                    repository.getArbitraryRepository().hasArbitraryMetadataWithMissingHash(service, name, identifier));

            ArbitraryTransactionData latest = repository.getArbitraryRepository()
                    .getLatestTransaction(name, service, null, identifier);
            assertNotNull(latest);
            ArbitraryTransactionDataHashWrapper wrapper = new ArbitraryTransactionDataHashWrapper(latest);
            ArbitraryDataManager manager = ArbitraryDataManager.getInstance();
            Method heal = ArbitraryDataManager.class.getDeclaredMethod("healMetadataCacheRow", Repository.class,
                    ArbitraryTransactionDataHashWrapper.class);
            heal.setAccessible(true);
            assertTrue("Backfill should rewrite the legacy row",
                    (Boolean) heal.invoke(manager, repository, wrapper));
            assertTrue("Backfilled row should record the latest metadata hash",
                    repository.getArbitraryRepository().hasArbitraryMetadata(service, name, identifier,
                            latest.getMetadataHash()));
            assertFalse("Backfilled row should no longer be reported as missing its hash",
                    repository.getArbitraryRepository().hasArbitraryMetadataWithMissingHash(service, name, identifier));

            // A genuinely empty row must not be mistaken for a usable row with a missing hash.
            repository.getArbitraryRepository().delete(legacyMetadata);
            repository.saveChanges();
            assertFalse("Deleted row must not be reported as missing only its hash",
                    repository.getArbitraryRepository().hasArbitraryMetadataWithMissingHash(service, name, identifier));
        }
    }

    /**
     * Compare the payload a resource serves against the payload that was uploaded.
     * <p>
     * The two are not byte-identical, and cannot be: {@link ArbitraryDataReader} serves a single
     * uploaded file under a fixed name ({@code data}), whereas the uploaded directory holds it as
     * {@code file.txt}. {@link ArbitraryDataDigest} hashes relative file names as well as contents,
     * so hashing the download root and the upload root can never match - which is why these three
     * tests failed long before this work began. They were asserting a property the codebase does
     * not have, not detecting a regression.
     * <p>
     * What the tests are actually for is "the bytes survived the round trip". That is what this
     * compares, by locating the payload file on each side instead of assuming its name is stable.
     *
     * @return true if both payloads exist and their contents are equal
     */
    private static boolean payloadRoundTripped(Path uploaded, Path served) throws IOException {
        Path uploadedPayload = findPayload(uploaded);
        Path servedPayload = findPayload(served);
        if (uploadedPayload == null || servedPayload == null) {
            return false;
        }
        return Arrays.equals(Files.readAllBytes(uploadedPayload), Files.readAllBytes(servedPayload));
    }

    /** The single payload file inside a resource directory, ignoring the reader's own cache dir. */
    private static Path findPayload(Path root) throws IOException {
        if (!Files.isDirectory(root)) {
            return Files.isRegularFile(root) ? root : null;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            List<Path> candidates = paths
                    .filter(Files::isRegularFile)
                    // .qortal/ holds the reader's metadata cache, not user data; the digest skips it
                    // too, so excluding it here keeps the two notions of "payload" aligned.
                    .filter(path -> !root.relativize(path).startsWith(".qortal"))
                    .collect(Collectors.toList());
            return candidates.size() == 1 ? candidates.get(0) : null;
        }
    }

    /**
     * Drain the QDN cache update queue.
     * <p>
     * Arbitrary transaction processing marks a resource dirty and defers the cache and metadata
     * writes to the cache-manager worker, so a test that mints a transaction cannot observe the
     * rows until the queue is drained. Flushing here keeps the assertions about the write path
     * itself rather than about worker timing.
     */
    private static void flushCacheUpdates() {
        ArbitraryDataCacheManager.getInstance().flushDirtyResources();
    }

    /**
     * Whether the targeted query reports this resource as needing repair.
     * <p>
     * The query deliberately returns a whole page of resources with each row flagged, rather than
     * filtering to the repairable ones: the sweeper needs an unfiltered page to advance its cursor.
     * So the flag, not mere presence in the page, is what decides candidacy here.
     */
    private static boolean containsResource(Repository repository, Service service, String name, String identifier)
            throws DataException {
        ArbitraryResourceRepairCandidate entry = findInPage(repository, service, name, identifier);
        // The page includes healthy resources too, so the flag is what marks this one as repairable.
        return entry != null && entry.needsRepair;
    }

    /** The page entry for this resource, or {@code null} if the page does not include it. */
    private static ArbitraryResourceRepairCandidate findInPage(Repository repository, Service service, String name,
                                                               String identifier) throws DataException {
        List<ArbitraryResourceRepairCandidate> page
                = repository.getArbitraryRepository().getResourcesMissingMetadataCacheRow(null, null);
        // The page is unfiltered, so candidacy is the flag on the row, not presence in the list.
        if (page == null) {
            return null;
        }
        // ArbitraryResourceData normalises a null identifier to "default", so compare on that basis
        String expectedIdentifier = identifier != null ? identifier : "default";
        for (ArbitraryResourceRepairCandidate candidate : page) {
            ArbitraryResourceData row = candidate.resource;
            if (row.service == service && name.equals(row.name)
                    && expectedIdentifier.equals(row.identifier)) {
                return candidate;
            }
        }
        return null;
    }

    /** Invoke the sweep's private inline repair path directly against a prepared candidate list. */
    private static int invokeRepairCandidatesInline(List<ArbitraryResourceRepairCandidate> candidates) throws Exception {
        Method method = ArbitraryDataManager.class.getDeclaredMethod("repairCandidatesInline", List.class);
        method.setAccessible(true);
        return (Integer) method.invoke(ArbitraryDataManager.getInstance(), candidates);
    }

}
