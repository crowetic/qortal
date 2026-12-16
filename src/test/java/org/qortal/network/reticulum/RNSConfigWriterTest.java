package org.qortal.network.reticulum;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.qortal.settings.Settings;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static io.reticulum.constant.ReticulumConstant.CONFIG_FILE_NAME;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RNSConfigWriterTest {
    @TempDir Path dir;

    @Test
    void testnetWithEmptyGatewayListsOnlyUsesTheSelectedNetwork() throws Exception {
        Settings settings = mock(Settings.class);
        when(settings.isTestNet()).thenReturn(true);
        when(settings.getReticulumTcpGatewayServers()).thenReturn(new String[]{""});
        when(settings.getReticulumBackboneGatewayServers()).thenReturn(null);
        when(settings.getReticulumDesiredClientInterfaces()).thenReturn(2);
        when(settings.getReticulumNetworkName()).thenReturn("isolated-test");
        when(settings.getReticulumPassphrase()).thenReturn("");
        try (var singleton = mockStatic(Settings.class)) {
            singleton.when(Settings::getInstance).thenReturn(settings);
            RNSConfigWriter.ensureConfig(dir.toString(), "qortaltest", 4240);
            String config = Files.readString(dir.resolve(CONFIG_FILE_NAME));
            assertTrue(config.contains("network_name: isolated-test"));
            assertFalse(config.contains("target_host:"));
            assertFalse(config.contains("mobilefabrik"));
        }
    }

    @Test
    void failedTestnetRenderingNeverSubstitutesPublicGateways() throws Exception {
        Settings settings = mock(Settings.class);
        when(settings.isTestNet()).thenReturn(true);
        when(settings.getReticulumNetworkName()).thenThrow(new IllegalStateException("fixture"));
        Path target = dir.resolve(CONFIG_FILE_NAME);
        try (var singleton = mockStatic(Settings.class)) {
            singleton.when(Settings::getInstance).thenReturn(settings);
            assertThrows(IOException.class, () -> RNSConfigWriter.ensureConfig(dir.toString(), "qortaltest", 4240));
            assertFalse(Files.exists(target));
            Files.writeString(target, "operator settings");
            RNSConfigWriter.ensureConfig(dir.toString(), "qortaltest", 4240);
            when(settings.isReticulumRegenerateConfigOnRestart()).thenReturn(true);
            assertThrows(IOException.class, () -> RNSConfigWriter.ensureConfig(dir.toString(), "qortaltest", 4240));
            assertEquals("operator settings", Files.readString(target));
        }
    }
}
