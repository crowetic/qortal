package org.qortal.test.network;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.data.network.PeerData;
import org.qortal.network.Handshake;
import org.qortal.network.NetworkData;
import org.qortal.network.Peer;
import org.qortal.network.PeerAddress;
import org.qortal.network.task.ChannelAcceptTask;
import org.qortal.settings.Settings;
import org.qortal.test.common.Common;
import org.qortal.utils.NTP;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

public class InboundDataPeersTests extends Common {

    private final NetworkData network = NetworkData.getInstance();
    private final List<Peer> peers = new ArrayList<>();

    @Before
    public void beforeTest() throws Exception {
        Common.useDefaultSettings();
        assertEquals(0, this.network.getImmutableConnectedPeers().size());
    }

    @After
    public void afterTest() {
        List.copyOf(this.peers).forEach(this.network::removeConnectedPeer);
        this.peers.clear();
    }

    @Test
    public void testDefaults() throws Exception {
        assertEquals(64, Settings.getInstance().getMaxDataPeers());
        assertEquals(128, Settings.getInstance().getMaxInboundDataPeers());
        assertEquals(16, Settings.getInstance().getMaxInboundDataPeersPerAddress());

        // A node that allows more data peers gets more room too
        FieldUtils.writeField(Settings.getInstance(), "maxDataPeers", 200, true);
        assertEquals(400, Settings.getInstance().getMaxInboundDataPeers());
        FieldUtils.writeField(Settings.getInstance(), "maxDataPeers", Integer.MAX_VALUE, true);
        assertEquals(Integer.MAX_VALUE, Settings.getInstance().getMaxInboundDataPeers());

        FieldUtils.writeField(Settings.getInstance(), "maxInboundDataPeers", 100, true);
        assertEquals(100, Settings.getInstance().getMaxInboundDataPeers());
    }

    /** All peers that complete their handshake get in, for as long as they are the ones that were used last. */
    @Test
    public void testBusyNode() throws Exception {
        for (int i = 0; i < 500; ++i) {
            String address = "198.51." + i / 250 + "." + i % 250;
            assertTrue(address, this.makeRoom(address));
            this.addPeer(address, false, Handshake.COMPLETED, 1000L - i);
            assertEquals(Math.min(i + 1, 128), this.peers.size());
        }

        // The peers that are gone are those that were used the longest time ago
        for (Peer peer : this.peers)
            assertFalse(peer.getPeerData().getAddress().getHost().startsWith("198.51.0."));
    }

    @Test
    public void testStuckHandshakesMakeRoom() throws Exception {
        for (int i = 0; i < 64; ++i)
            this.addPeer("198.51.100." + i, false, Handshake.COMPLETED, 60_000L);
        for (int i = 64; i < 128; ++i)
            this.addPeer("198.51.100." + i, false, Handshake.STARTED, i == 100 ? 50_000L : 30_000L);

        // The one that is waiting for the longest time, and just that one
        Peer stuckPeer = this.peers.get(100);
        assertTrue(this.makeRoom("203.0.113.1"));
        assertEquals(127, this.peers.size());
        assertFalse(this.peers.contains(stuckPeer));

        // There's room for one now
        assertTrue(this.makeRoom("203.0.113.1"));
        assertEquals(127, this.peers.size());
    }

    @Test
    public void testNewConnectionsDontReplaceThePeersThatWeKeep() throws Exception {
        for (int i = 0; i < 64; ++i)
            this.addPeer("198.51.100." + i, false, Handshake.COMPLETED, 60_000L);
        for (int i = 64; i < 128; ++i)
            this.addPeer("198.51.100." + i, false, Handshake.STARTED, 5_000L);

        assertFalse(this.makeRoom("203.0.113.1"));
        assertFalse(this.makeRoom("127.0.0.1"));
        assertEquals(128, this.peers.size());

        // One more than what we keep
        this.addPeer("203.0.113.1", true, Handshake.COMPLETED, 90_000L);
        assertTrue(this.makeRoom("203.0.113.2"));
        assertEquals(128, this.peers.size());
        assertTrue(this.peers.get(this.peers.size() - 1).isOutbound());
    }

    @Test
    public void testSameAddress() throws Exception {
        for (int i = 0; i < 16; ++i) {
            assertTrue(this.makeRoom("203.0.113.1"));
            this.addPeer("203.0.113.1", false, i == 5 ? Handshake.STARTED : Handshake.COMPLETED, 10_000L);
        }
        assertFalse(this.makeRoom("203.0.113.1"));
        assertTrue(this.makeRoom("203.0.113.2"));
        assertTrue(this.makeRoom("2001:db8::1"));
        assertEquals(16, this.peers.size());

        // One of them doesn't get any further
        Peer stuckPeer = this.peers.get(5);
        when(stuckPeer.getConnectionTimestamp()).thenReturn(NTP.getTime() - 30_000L);
        assertTrue(this.makeRoom("203.0.113.1"));
        assertEquals(15, this.peers.size());
        assertFalse(this.peers.contains(stuckPeer));
    }

    @Test
    public void testSameIPv6Network() throws Exception {
        for (int i = 0; i < 16; ++i)
            this.addPeer("2001:db8:0:1" + String.format("%02x", i) + ":" + i + "::1", false, Handshake.COMPLETED, 0L);

        assertFalse(this.makeRoom("2001:db8:0:1ff:ffff::1"));
        assertTrue(this.makeRoom("2001:db8:0:200::1"));
        assertTrue(this.makeRoom("203.0.113.1"));
    }

    @Test
    public void testOutboundPeersDontCount() throws Exception {
        for (int i = 0; i < 200; ++i)
            this.addPeer("203.0.113.1", true, Handshake.COMPLETED, 60_000L);

        assertTrue(this.makeRoom("203.0.113.1"));
        assertEquals(200, this.peers.size());
    }

    @Test
    public void testPrivateAddressesCanBeShared() throws Exception {
        for (String address : new String[] {"127.0.0.1", "172.17.0.1", "192.168.1.1", "10.0.0.1", "169.254.1.1", "100.64.0.1", "100.127.255.1", "::1", "fe80::1", "fd12::1"}) {
            for (int i = 0; i < 100; ++i)
                this.addPeer(address, false, Handshake.COMPLETED, 0L);
            assertTrue(address, this.makeRoom(address));
            assertEquals(100, this.peers.size());
            this.afterTest();
        }

        for (String address : new String[] {"100.63.0.1", "100.128.0.1", "172.32.0.1", "fe00::1"}) {
            for (int i = 0; i < 16; ++i)
                this.addPeer(address, false, Handshake.COMPLETED, 0L);
            assertFalse(address, this.makeRoom(address));
            this.afterTest();
        }
    }

    @Test
    public void testPeersWithoutResolvedAddress() throws Exception {
        this.addPeer("203.0.113.1", false, Handshake.STARTED, 0L);
        when(this.peers.get(0).getResolvedAddress()).thenReturn(null);
        when(this.peers.get(0).getConnectionTimestamp()).thenReturn(null);
        assertTrue(this.makeRoom("203.0.113.1"));

        FieldUtils.writeField(Settings.getInstance(), "maxInboundDataPeers", 1, true);
        assertFalse(this.makeRoom("203.0.113.1"));
    }

    @Test
    public void testConnectionsAreClosedWhenFull() throws Exception {
        FieldUtils.writeField(Settings.getInstance(), "maxInboundDataPeers", 2, true);
        Object oldSelector = FieldUtils.readField(this.network, "channelSelector", true);
        List<SocketChannel> remoteChannels = new ArrayList<>();

        try (Selector selector = Selector.open(); ServerSocketChannel serverChannel = ServerSocketChannel.open()) {
            FieldUtils.writeField(this.network, "channelSelector", selector, true);
            serverChannel.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            serverChannel.configureBlocking(false);
            serverChannel.register(selector, SelectionKey.OP_ACCEPT);

            for (int i = 0; i < 3; ++i) {
                remoteChannels.add(SocketChannel.open(serverChannel.getLocalAddress()));
                selector.select(1000L);
                new ChannelAcceptTask(serverChannel, Peer.NETWORKDATA).perform();
            }

            this.network.getImmutableConnectedPeers().forEach(this.peers::add);
            assertEquals(2, this.peers.size());

            // The third one was closed, and the first two are still open
            assertEquals(-1, remoteChannels.get(2).read(ByteBuffer.allocate(1)));
            for (SocketChannel remoteChannel : remoteChannels.subList(0, 2)) {
                remoteChannel.configureBlocking(false);
                assertEquals(0, remoteChannel.read(ByteBuffer.allocate(1)));
            }

            // We still look for new connections, and the next one gets the place of a peer that didn't say anything
            assertEquals(SelectionKey.OP_ACCEPT, serverChannel.keyFor(selector).interestOps());
            FieldUtils.writeField(this.peers.get(0), "connectionTimestamp", NTP.getTime() - 30_000L, true);
            remoteChannels.add(SocketChannel.open(serverChannel.getLocalAddress()));
            selector.select(1000L);
            new ChannelAcceptTask(serverChannel, Peer.NETWORKDATA).perform();
            this.network.getImmutableConnectedPeers().forEach(this.peers::add);
            assertEquals(2, this.network.getImmutableConnectedPeers().size());
            assertFalse(this.peers.get(0).getSocketChannel().isOpen());
            assertTrue(this.peers.get(1).getSocketChannel().isOpen());
        } finally {
            for (Peer peer : this.peers) {
                peer.getSocketChannel().close();
            }
            for (SocketChannel remoteChannel : remoteChannels) {
                remoteChannel.close();
            }
            FieldUtils.writeField(this.network, "channelSelector", oldSelector, true);
        }
    }

    private boolean makeRoom(String address) throws Exception {
        return this.network.makeRoomForInboundPeer(InetAddress.getByName(address));
    }

    /** Adds a peer that connected this long ago, and was used for the last time then. */
    private void addPeer(String address, boolean isOutbound, Handshake handshakeStatus, long age) throws Exception {
        long timestamp = NTP.getTime() - age;
        Peer peer = mock(Peer.class);
        when(peer.isOutbound()).thenReturn(isOutbound);
        when(peer.getHandshakeStatus()).thenReturn(handshakeStatus);
        when(peer.getConnectionTimestamp()).thenReturn(timestamp);
        when(peer.getLastQDNUse()).thenReturn(timestamp);
        when(peer.getPeerData()).thenReturn(new PeerData(PeerAddress.fromString(address.contains(":") ? "[" + address + "]:12394" : address + ":12394")));
        when(peer.getResolvedAddress()).thenReturn(new InetSocketAddress(InetAddress.getByName(address), 12394));
        doAnswer(invocation -> {
            this.peers.remove(peer);
            this.network.removeConnectedPeer(peer);
            return null;
        }).when(peer).disconnect(anyString());

        this.peers.add(peer);
        this.network.addConnectedPeer(peer);
        if (handshakeStatus == Handshake.COMPLETED)
            this.network.addHandshakedPeer(peer);
    }

}
