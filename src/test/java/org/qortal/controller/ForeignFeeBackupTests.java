package org.qortal.controller;

import org.bitcoinj.core.Coin;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;
import org.qortal.crosschain.ACCT;
import org.qortal.crosschain.Bitcoiny;
import org.qortal.crosschain.SupportedBlockchain;
import org.qortal.event.EventBus;
import org.qortal.event.LockingFeeUpdateEvent;
import org.qortal.settings.Settings;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;
import static org.qortal.controller.ForeignFeesManager.*;

public class ForeignFeeBackupTests {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private ForeignFeesManager manager;
    private MockedStatic<Settings> settings;
    private MockedStatic<SupportedBlockchain> chains;
    private Bitcoiny chain;
    private Path locking;
    private Path required;
    private Path signed;

    @Before
    public void setUp() throws Exception {
        Path directory = folder.getRoot().toPath();
        locking = directory.resolve(LOCKING_FOREIGN_FEES_FILE_NAME);
        required = directory.resolve(REQUIRED_FOREIGN_FEES_FILE_NAME);
        signed = directory.resolve(SIGNED_FOREIGN_FEES_FILE_NAME);

        Settings config = mock(Settings.class);
        when(config.getExportPath()).thenReturn(directory.toString());
        settings = mockStatic(Settings.class);
        settings.when(Settings::getInstance).thenReturn(config);

        chain = mock(Bitcoiny.class);
        when(chain.getFeePerKb()).thenReturn(Coin.valueOf(123));
        when(chain.getFeeRequired()).thenReturn(456L);
        ACCT acct = mock(ACCT.class);
        when(acct.getBlockchain()).thenReturn(chain);
        chains = mockStatic(SupportedBlockchain.class);
        chains.when(SupportedBlockchain::values).thenReturn(new SupportedBlockchain[]{SupportedBlockchain.BITCOIN});
        chains.when(() -> SupportedBlockchain.getAcctByName("BitcoinACCTv3")).thenReturn(acct);

        var constructor = ForeignFeesManager.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        manager = constructor.newInstance();
    }

    @After
    public void tearDown() {
        if (manager != null) {
            EventBus.INSTANCE.removeListener(manager);
            manager.shutdown();
        }
        if (chains != null)
            chains.close();
        if (settings != null)
            settings.close();
    }

    private JSONObject readFee(Path path, String type) throws Exception {
        JSONObject json = new JSONObject(Files.readString(path));
        assertEquals(type, json.getString("type"));
        assertEquals("current", json.getString("dataset"));
        JSONArray data = json.getJSONArray("data");
        assertEquals(1, data.length());
        return data.getJSONObject(0);
    }

    @Test
    public void existingFormatsRoundTripThroughManager() throws Exception {
        String original = "{\"type\":\"signedForeignFees\",\"dataset\":\"current\",\"data\":["
                + "{\"timestamp\":42,\"data\":\"1234\",\"atAddress\":\"fixture\",\"fee\":789}]}";
        Files.writeString(signed, original);
        manager.importDataFromFile(signed.toString());
        manager.backup();

        assertEquals(123, readFee(locking, "lockingForeignFees").getLong("fee"));
        assertEquals(456, readFee(required, "requiredForeignFees").getLong("fee"));
        assertTrue(new JSONObject(original).getJSONArray("data").getJSONObject(0)
                .similar(readFee(signed, "signedForeignFees")));
        manager.importDataFromFile(locking.toString());
        manager.importDataFromFile(required.toString());
        verify(chain).setFeePerKb(Coin.valueOf(123));
        verify(chain).setFeeRequired(456L);
    }

    @Test
    public void changeDuringSaveRemainsPending() throws Exception {
        when(chain.getFeePerKb()).thenAnswer(invocation -> {
            manager.listen(new LockingFeeUpdateEvent());
            return Coin.valueOf(123);
        }).thenReturn(Coin.valueOf(321));

        manager.backup();
        assertEquals(123, readFee(locking, "lockingForeignFees").getLong("fee"));
        manager.backup();
        assertEquals(321, readFee(locking, "lockingForeignFees").getLong("fee"));
    }

    @Test
    public void failedReplacementRetriesOnlyPendingFile() throws Exception {
        Files.createDirectory(locking);
        Path marker = Files.writeString(locking.resolve("existing"), "original");
        manager.backup();
        assertEquals("original", Files.readString(marker));
        assertTrue(Files.isRegularFile(signed));
        assertTrue(Files.isRegularFile(required));
        Files.delete(marker);
        Files.delete(locking);
        Files.delete(signed);
        Files.delete(required);

        manager.backup();
        assertEquals(123, readFee(locking, "lockingForeignFees").getLong("fee"));
        assertFalse(Files.exists(signed));
        assertFalse(Files.exists(required));
    }
}
