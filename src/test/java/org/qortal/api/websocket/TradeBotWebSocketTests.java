package org.qortal.api.websocket;

import org.eclipse.jetty.websocket.api.RemoteEndpoint;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.UpgradeRequest;
import org.eclipse.jetty.websocket.api.WriteCallback;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;

import java.util.Collections;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class TradeBotWebSocketTests extends Common {

    @Before
    public void beforeTest() throws DataException {
        Common.useDefaultSettings();
    }

    @Test
    public void testSecretsAreNotSent() throws Exception {
        byte[] tradePrivateKey = new byte[32];
        byte[] secret = new byte[32];
        byte[] hashOfSecret = new byte[20];

        try (final Repository repository = RepositoryManager.getRepository()) {
            repository.getCrossChainRepository().save(new TradeBotData(tradePrivateKey, "TestACCT", "BOB_WAITING_FOR_MESSAGE", 15,
                    "creatorAddress", "atAddress", 1L, 100000000L, new byte[32], new byte[20], "nativeAddress",
                    secret, hashOfSecret, "LITECOIN", new byte[33], new byte[20], 1000L, "foreignKey", null, 5, new byte[20]));
            repository.saveChanges();
        }

        UpgradeRequest upgradeRequest = mock(UpgradeRequest.class);
        when(upgradeRequest.getParameterMap()).thenReturn(Collections.emptyMap());
        RemoteEndpoint remote = mock(RemoteEndpoint.class);
        Session session = mock(Session.class);
        when(session.getUpgradeRequest()).thenReturn(upgradeRequest);
        when(session.getRemote()).thenReturn(remote);
        when(session.isOpen()).thenReturn(true);

        TradeBotWebSocket webSocket = new TradeBotWebSocket();
        webSocket.onWebSocketConnect(session);
        webSocket.onWebSocketClose(session, 1000, null);

        ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
        verify(remote).sendString(message.capture(), any(WriteCallback.class));

        assertFalse(message.getValue().contains("tradePrivateKey"));
        assertFalse(message.getValue().contains("\"secret\""));

        // Everything else is still there
        assertTrue(message.getValue().contains("\"atAddress\":\"atAddress\""));
        assertTrue(message.getValue().contains("\"tradeState\":\"BOB_WAITING_FOR_MESSAGE\""));
        assertTrue(message.getValue().contains("hashOfSecret"));
        assertTrue(message.getValue().contains("\"lockTimeA\":5"));
    }

}
