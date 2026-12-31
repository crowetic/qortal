package org.qortal.test.arbitrary;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.api.ApiError;
import org.qortal.api.ApiException;
import org.qortal.api.resource.ArbitraryResource;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.test.common.ApiCommon;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.RegisterNameTransaction;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;

import static org.junit.Assert.*;

/** Names that are supplied with an upload, and the files that are made from them. */
public class ArbitraryUploadTests extends Common {

    private static final String NAME = "upload-test";
    private static final String SERVICE = Service.ARBITRARY_DATA.name();
    private static final String TEXT = "some text";
    private static final String BASE64 = Base64.getEncoder().encodeToString(TEXT.getBytes());

    private static final Path UPLOADS_PATH = Paths.get("uploads-temp");
    /** Beside the temporary folder of an upload */
    private static final Path OUTSIDE = Paths.get(System.getProperty("java.io.tmpdir"), "ArbitraryUploadTests.txt");

    private ArbitraryResource resource;

    @Before
    public void beforeTest() throws Exception {
        Common.useDefaultSettings();
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");
            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), NAME, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);
        }

        // Accept calls without an API key, and publish without peers
        FieldUtils.writeField(Settings.getInstance(), "localAuthBypassEnabled", true, true);
        FieldUtils.writeField(Settings.getInstance(), "lite", true, true);

        resource = (ArbitraryResource) ApiCommon.buildResource(ArbitraryResource.class);
    }

    @After
    public void afterTest() throws Exception {
        Files.deleteIfExists(OUTSIDE);
        FileUtils.deleteDirectory(UPLOADS_PATH.toFile());
        Common.useDefaultSettings();
    }

    @Test
    public void testFilenames() {
        for (String filename : new String[] {null, "", "file.txt", "..file", "folder/file.txt", "C:\\folder\\file.txt"}) {
            assertUploaded(uploadString(filename));
            assertUploaded(uploadBase64(filename));
        }
    }

    @Test
    public void testFileStaysInTemporaryFolder() {
        for (String filename : new String[] {"../" + OUTSIDE.getFileName(), OUTSIDE.toAbsolutePath().toString()}) {
            assertUploaded(uploadString(filename));
            assertFalse("The text was written to another folder", Files.exists(OUTSIDE));
            assertUploaded(uploadBase64(filename));
            assertFalse("The data was written to another folder", Files.exists(OUTSIDE));
        }
    }

    @Test
    public void testInvalidFilenamesAreRefused() {
        for (String filename : new String[] {".", "..", "/", "folder/..", "file\0"}) {
            assertRefused(() -> uploadString(filename));
            assertRefused(() -> uploadBase64(filename));
        }
    }

    @Test
    public void testChunks() throws IOException {
        InputStream chunk = new ByteArrayInputStream(TEXT.getBytes());
        assertEquals(200, resource.uploadChunkNoIdentifier(null, SERVICE, NAME, chunk, 0).getStatus());
        assertEquals(TEXT, Files.readString(UPLOADS_PATH.resolve(SERVICE).resolve(NAME).resolve("chunk_0")));

        assertUploaded(resource.finalizeUploadNoIdentifier(null, SERVICE, NAME, null, null, null, null, "file.txt", null, true, false));
        assertFalse(Files.exists(UPLOADS_PATH.resolve(SERVICE).resolve(NAME)));

        chunk = new ByteArrayInputStream(TEXT.getBytes());
        assertEquals(200, resource.uploadChunk(null, SERVICE, NAME, "id", chunk, 0).getStatus());
        assertEquals(TEXT, Files.readString(UPLOADS_PATH.resolve(SERVICE).resolve(NAME).resolve("id").resolve("chunk_0")));

        assertUploaded(resource.finalizeUpload(null, SERVICE, NAME, "id", null, null, null, null, "file.txt", null, true, false));
        assertFalse(Files.exists(UPLOADS_PATH.resolve(SERVICE).resolve(NAME).resolve("id")));
    }

    @Test
    public void testInvalidChunkFoldersAreRefused() throws IOException {
        // An upload that is still in progress
        Path otherChunk = Files.createDirectories(UPLOADS_PATH.resolve(SERVICE).resolve("other")).resolve("chunk_0");
        Files.writeString(otherChunk, TEXT);

        for (String part : new String[] {".", "..", "/"}) {
            assertRefused(() -> resource.uploadChunkNoIdentifier(null, SERVICE, part, new ByteArrayInputStream(new byte[1]), 0));
            assertRefused(() -> resource.uploadChunkNoIdentifier(null, part, NAME, new ByteArrayInputStream(new byte[1]), 0));
            assertRefused(() -> resource.uploadChunk(null, SERVICE, NAME, part, new ByteArrayInputStream(new byte[1]), 0));
            assertRefused(() -> resource.finalizeUploadNoIdentifier(null, SERVICE, part, null, null, null, null, null, null, true, false));
            assertRefused(() -> resource.finalizeUpload(null, SERVICE, NAME, part, null, null, null, null, null, null, true, false));
            assertRefused(() -> resource.finalizeUploadNoIdentifier(null, SERVICE, "other", null, null, null, null, part, null, true, false));
            assertTrue("The other upload is gone", Files.exists(otherChunk));
        }
    }

    private String uploadString(String filename) {
        return resource.postString(null, SERVICE, NAME, null, null, null, null, filename, null, true, TEXT);
    }

    private String uploadBase64(String filename) {
        return resource.postBase64EncodedData(null, SERVICE, NAME, null, null, null, null, filename, null, true, BASE64);
    }

    private static void assertUploaded(String previewUrl) {
        assertTrue(previewUrl, previewUrl.startsWith("/render/hash/"));
    }

    private static void assertRefused(Runnable call) {
        try {
            call.run();
            fail("The call should be refused");
        } catch (ApiException e) {
            assertEquals(ApiError.INVALID_CRITERIA, ApiError.fromCode(e.error));
        }
    }

}
