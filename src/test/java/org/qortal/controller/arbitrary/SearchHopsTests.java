package org.qortal.controller.arbitrary;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.qortal.data.network.PeerData;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.network.NetworkData;
import org.qortal.network.Peer;
import org.qortal.network.PeerAddress;
import org.qortal.network.message.GetArbitraryDataFileListMessage;
import org.qortal.network.message.GetArbitraryMetadataMessage;
import org.qortal.network.message.Message;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.TransactionRepository;
import org.qortal.settings.Settings;
import org.qortal.test.common.Common;
import org.qortal.utils.NTP;

import java.lang.reflect.Constructor;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/** Peers forward searches to each other, up to a maximum number of hops. */
public class SearchHopsTests extends Common {

    private final byte[] signature = new byte[64];
    private final Peer requester = mockPeer("127.0.0.1:12394");
    private final Peer otherPeer = mockPeer("127.0.0.2:12394");
    private final List<Message> forwarded = new ArrayList<>();

    private ArbitraryDataFileListManager fileListManager;
    private ArbitraryMetadataManager metadataManager;
    private MockedStatic<RepositoryManager> repositories;
    private MockedStatic<NetworkData> networks;
    private MockedStatic<ArbitraryDataStorageManager> storageManagers;

    @Before
    public void beforeTest() throws Exception {
        Common.useDefaultSettings();
        FieldUtils.writeField(Settings.getInstance(), "relayModeEnabled", true, true);

        // New ones, as their timers only start after a minute
        this.fileListManager = newInstance(ArbitraryDataFileListManager.class);
        this.metadataManager = newInstance(ArbitraryMetadataManager.class);

        // The transaction is known, but we don't have its data
        ArbitraryTransactionData transactionData = mock(ArbitraryTransactionData.class);
        when(transactionData.getSignature()).thenReturn(this.signature);
        when(transactionData.getName()).thenReturn("name");
        TransactionRepository transactionRepository = mock(TransactionRepository.class);
        when(transactionRepository.fromSignatures(any())).thenReturn(Collections.singletonList(transactionData));
        Repository repository = mock(Repository.class);
        when(repository.getTransactionRepository()).thenReturn(transactionRepository);
        this.repositories = mockStatic(RepositoryManager.class);
        this.repositories.when(RepositoryManager::getRepository).thenReturn(repository);
        this.storageManagers = mockStatic(ArbitraryDataStorageManager.class);
        this.storageManagers.when(ArbitraryDataStorageManager::getInstance).thenReturn(mock(ArbitraryDataStorageManager.class));

        NetworkData network = mock(NetworkData.class);
        doAnswer(invocation -> {
            Function<Peer, Message> messageBuilder = invocation.getArgument(0);
            assertNull(messageBuilder.apply(this.requester));
            this.forwarded.add(messageBuilder.apply(this.otherPeer));
            return null;
        }).when(network).broadcast(any());
        this.networks = mockStatic(NetworkData.class);
        this.networks.when(NetworkData::getInstance).thenReturn(network);
    }

    @After
    public void afterTest() {
        this.networks.close();
        this.storageManagers.close();
        this.repositories.close();
        this.fileListManager.shutdown();
        this.metadataManager.shutdown();
    }

    @Test
    public void testFileListSearches() throws Exception {
        int maxHops = ArbitraryDataFileListManager.SEARCH_DEPTH_MAX_HOPS;
        for (int hops = 0; hops < maxHops - 1; ++hops)
            assertEquals(Integer.valueOf(hops + 1), this.forwardFileListSearch(hops));

        for (int hops : new int[] {maxHops - 1, maxHops, Integer.MAX_VALUE, -1, -2, Integer.MIN_VALUE})
            assertNull("Forwarded with hop count " + hops, this.forwardFileListSearch(hops));
    }

    @Test
    public void testMetadataSearches() throws Exception {
        int maxHops = ArbitraryDataFileListManager.RELAY_REQUEST_MAX_HOPS;
        for (int hops = 0; hops < maxHops - 1; ++hops)
            assertEquals(Integer.valueOf(hops + 1), this.forwardMetadataSearch(hops));

        for (int hops : new int[] {maxHops - 1, maxHops, Integer.MAX_VALUE, -1, -2, Integer.MIN_VALUE})
            assertNull("Forwarded with hop count " + hops, this.forwardMetadataSearch(hops));
    }

    /** Returns the hop count that another peer gets when we receive this one, or null if we don't forward the search. */
    private Integer forwardFileListSearch(int hops) throws Exception {
        Message message = new GetArbitraryDataFileListMessage(this.signature, null, NTP.getTime(), hops, "127.0.0.1:12394");
        Message received = GetArbitraryDataFileListMessage.fromByteBuffer(hops, contentsOf(message));
        this.fileListManager.onNetworkGetArbitraryDataFileListMessage(this.requester, received);

        Message sent = this.process(this.fileListManager, "processNetworkGetArbitraryDataFileListMessage");
        return sent == null ? null : ((GetArbitraryDataFileListMessage) GetArbitraryDataFileListMessage.fromByteBuffer(1, contentsOf(sent))).getRequestHops();
    }

    private Integer forwardMetadataSearch(int hops) throws Exception {
        Message message = new GetArbitraryMetadataMessage(this.signature, NTP.getTime(), hops);
        Message received = GetArbitraryMetadataMessage.fromByteBuffer(hops, contentsOf(message));
        this.metadataManager.onNetworkGetArbitraryMetadataMessage(this.requester, received);

        Message sent = this.process(this.metadataManager, "processNetworkGetArbitraryMetadataMessage");
        return sent == null ? null : ((GetArbitraryMetadataMessage) GetArbitraryMetadataMessage.fromByteBuffer(1, contentsOf(sent))).getRequestHops();
    }

    /** Messages are handled together, once a second. */
    private Message process(Object manager, String method) throws Exception {
        this.forwarded.clear();
        MethodUtils.invokeMethod(manager, true, method);
        assertTrue(this.forwarded.size() <= 1);
        return this.forwarded.isEmpty() ? null : this.forwarded.get(0);
    }

    private static ByteBuffer contentsOf(Message message) throws Exception {
        return ByteBuffer.wrap((byte[]) FieldUtils.readField(message, "dataBytes", true));
    }

    private static <T> T newInstance(Class<T> type) throws Exception {
        Constructor<T> constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        return constructor.newInstance();
    }

    private static Peer mockPeer(String address) {
        Peer peer = mock(Peer.class);
        when(peer.getPeerData()).thenReturn(new PeerData(PeerAddress.fromString(address)));
        when(peer.isAtLeastVersion(anyString())).thenReturn(true);
        return peer;
    }

}
