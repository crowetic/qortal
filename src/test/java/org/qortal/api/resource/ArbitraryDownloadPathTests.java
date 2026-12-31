package org.qortal.api.resource;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.api.ApiException;
import org.qortal.arbitrary.ArbitraryDataFile.ResourceIdType;
import org.qortal.arbitrary.ArbitraryDataReader;
import org.qortal.arbitrary.misc.Service;
import org.qortal.controller.arbitrary.ArbitraryDataManager;
import org.qortal.data.transaction.ArbitraryTransactionData.Method;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.test.common.ArbitraryUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.RegisterNameTransaction;
import org.qortal.utils.Base58;

import javax.servlet.ServletContext;
import javax.servlet.ServletOutputStream;
import javax.servlet.WriteListener;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class ArbitraryDownloadPathTests extends Common {

    private static final String NAME = "TEST";
    private static final String IDENTIFIER = "test_identifier";
    private static final Service SERVICE = Service.ARBITRARY_DATA;

    private Path dataPath;

    @Before
    public void beforeTest() throws Exception {
        Common.useDefaultSettings();
        FieldUtils.writeField(Settings.getInstance(), "qdnAuthBypassEnabled", true, true);

        // Set difficulty to 1 to speed up the tests
        FieldUtils.writeField(ArbitraryDataManager.getInstance(), "powDifficulty", 1, true);

        Path sourcePath = Files.createTempDirectory("ArbitraryDownloadPathTests");
        Files.createDirectory(sourcePath.resolve("folder"));
        Files.writeString(sourcePath.resolve("first.txt"), "first");
        Files.writeString(sourcePath.resolve("folder").resolve("second.txt"), "second");

        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

            RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), NAME, "");
            transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
            TransactionUtils.signAndMint(repository, transactionData, alice);

            ArbitraryUtils.createAndMintTxn(repository, Base58.encode(alice.getPublicKey()), sourcePath, NAME, IDENTIFIER,
                    Method.PUT, SERVICE, alice);
        }

        ArbitraryDataReader reader = new ArbitraryDataReader(NAME, ResourceIdType.NAME, SERVICE, IDENTIFIER);
        reader.loadSynchronously(true);
        this.dataPath = reader.getFilePath();
    }

    @Test
    public void testFilesInsideResource() throws Exception {
        assertEquals("first", this.download("first.txt"));
        assertEquals("first", this.download("/first.txt"));
        assertEquals("first", this.download("folder/../first.txt"));
        assertEquals("second", this.download("folder/second.txt"));
    }

    @Test
    public void testFilesOutsideResource() throws Exception {
        String folderName = this.dataPath.getFileName().toString();
        Path outside = this.dataPath.resolveSibling("outside.txt");
        Path similarFolder = Files.createDirectories(this.dataPath.resolveSibling(folderName + "-other"));
        Files.writeString(outside, "outside");
        Files.writeString(similarFolder.resolve("outside.txt"), "outside");

        for (String filepath : new String[] {
                "../outside.txt",
                "/../outside.txt",
                "folder/../../outside.txt",
                "../" + folderName + "-other/outside.txt",
        }) {
            try {
                this.download(filepath);
                fail("Shouldn't be able to download " + filepath);
            } catch (ApiException e) {
                // Same message as for a missing file, so that it can't be used to look for files
                assertEquals("No file exists at filepath: " + filepath, e.message);
            }
        }
    }

    private String download(String filepath) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        ArbitraryResource resource = new ArbitraryResource();
        resource.request = mock(HttpServletRequest.class);
        resource.response = mock(HttpServletResponse.class);
        resource.context = mock(ServletContext.class);
        when(resource.response.getOutputStream()).thenReturn(new ServletOutputStream() {
            @Override
            public boolean isReady() {
                return true;
            }

            @Override
            public void setWriteListener(WriteListener writeListener) {
                // Not used
            }

            @Override
            public void write(int b) {
                output.write(b);
            }
        });

        when(resource.response.isCommitted()).thenAnswer(invocation -> output.size() > 0);

        resource.get(SERVICE, NAME, IDENTIFIER, filepath, null, false, false, null, false, null);
        return output.toString(StandardCharsets.UTF_8);
    }

}
