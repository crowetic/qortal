package org.qortal.test.network;

import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.crypto.Crypto;
import org.qortal.network.Network;
import org.qortal.network.Peer;
import org.qortal.network.message.MessageType;
import org.qortal.repository.DataException;
import org.qortal.test.common.Common;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Arrays;

import static org.junit.Assert.*;

public class PeerReadTests extends Common {

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private SocketChannel remoteChannel;
    private Peer peer;

    @Before
    public void beforeTest() throws DataException, IOException, IllegalAccessException {
        Common.useDefaultSettings();

        // Peers register their channel with the network's selector
        this.selector = Selector.open();
        FieldUtils.writeField(Network.getInstance(), "channelSelector", this.selector, true);

        this.serverChannel = ServerSocketChannel.open();
        this.serverChannel.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        this.remoteChannel = SocketChannel.open(this.serverChannel.getLocalAddress());
        this.peer = new Peer(this.serverChannel.accept(), Peer.NETWORK);
    }

    @After
    public void afterTest() throws IOException, IllegalAccessException {
        FieldUtils.writeField(Network.getInstance(), "channelSelector", null, true);
        this.remoteChannel.close();
        this.serverChannel.close();
        this.selector.close();
    }

    @Test
    public void testTransactionWithUnusedTypeDisconnectsPeer() throws IOException {
        // Transaction types that exist, but that can't be sent over the network
        this.assertDisconnects(MessageType.TRANSACTION, Ints.toByteArray(20));
    }

    @Test
    public void testTruncatedHelloDisconnectsPeer() throws IOException {
        this.assertHelloDisconnects(new byte[] { 0 });
    }

    @Test
    public void testHelloWithHugeStringDisconnectsPeer() throws IOException {
        // One capability, with a name of 2 GB
        this.assertHelloDisconnects(Bytes.concat(Ints.toByteArray(1), Ints.toByteArray(Integer.MAX_VALUE)));
    }

    @Test
    public void testHelloWithHugeMapDisconnectsPeer() throws IOException {
        // A billion capabilities, but just one of them is included: "a", of type "a", with value "a"
        byte[] a = Bytes.concat(Ints.toByteArray(1), new byte[] { 'a' });
        this.assertHelloDisconnects(Bytes.concat(Ints.toByteArray(1 << 30), a, a, a));
    }

    @Test
    public void testTruncatedMessageDisconnectsPeer() throws IOException {
        // A block signature is 64 bytes
        this.assertDisconnects(MessageType.GET_BLOCK, new byte[4]);
    }

    /** Sends a HELLO_V2 message with a timestamp, version, address and peer type, followed by these capabilities. */
    private void assertHelloDisconnects(byte[] capabilities) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.write(Longs.toByteArray(System.currentTimeMillis()));
        bytes.write(Ints.toByteArray(1));
        bytes.write('1');
        bytes.write(Ints.toByteArray(1));
        bytes.write('1');
        bytes.write(Ints.toByteArray(Peer.NETWORK));
        bytes.write(capabilities);
        this.assertDisconnects(MessageType.HELLO_V2, bytes.toByteArray());
    }

    /** Peers are read by a single thread, so it mustn't throw anything when a message can't be read. */
    private void assertDisconnects(MessageType messageType, byte[] data) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.write(Network.getInstance().getMessageMagic());
        bytes.write(Ints.toByteArray(messageType.value));
        bytes.write(0); // No message ID
        bytes.write(Ints.toByteArray(data.length));
        bytes.write(Arrays.copyOf(Crypto.digest(data), 4));
        bytes.write(data);
        this.remoteChannel.write(ByteBuffer.wrap(bytes.toByteArray()));

        this.peer.readChannel();

        assertTrue(this.peer.isStopping());
    }

}
