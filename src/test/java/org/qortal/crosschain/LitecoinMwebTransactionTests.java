package org.qortal.crosschain;

import com.google.common.hash.HashCode;
import org.bitcoinj.core.Coin;
import org.bitcoinj.core.Context;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.Transaction;
import org.junit.Before;
import org.junit.Test;
import org.qortal.test.common.Common;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class LitecoinMwebTransactionTests extends Common {
    private static final String PEG_IN_TXID = "8b8343978dbef95d54da796977e9a254565c0dc9ce54917d9111267547fcde03";
    private static final String HOGEX_TXID = "de22f4de7116b8482a691cc5e552c4212f0ae77e3c8d92c9cb85c29f4dc1f47c";

    @Before
    public void loadSettings() throws Exception {
        useDefaultSettings();
    }

    @Test
    public void pegInProjectionMatchesTheMinedTransparentTransaction() throws Exception {
        BitcoinyBlockchainProvider provider = mock(BitcoinyBlockchainProvider.class);
        Bitcoiny litecoin = coin(provider, Litecoin.LitecoinNet.MAIN.getParams(), "LTC");
        byte[] wire = fixture("mweb-pegin");
        byte[] mined = fixture("transparent-pegin");
        Transaction projected = litecoin.deserializeTransparentTransaction(wire);
        assertArrayEquals(mined, projected.bitcoinSerialize());
        assertEquals(PEG_IN_TXID, projected.getTxId().toString());
        assertEquals(0x22a31aL, projected.getLockTime());
        assertEquals(1_999_998_370L, projected.getOutput(0).getValue().value);

        when(provider.getRawTransaction(any(byte[].class))).thenReturn(wire);
        assertEquals(projected.getOutput(0).getValue(), litecoin.getOutputs(HashCode.fromString(PEG_IN_TXID).asBytes()).get(0).getValue());
        try {
            litecoin.getOutputs(new byte[32]);
            fail("A different txid must not resolve the output");
        } catch (ForeignBlockchainException expected) { }
    }

    @Test
    public void hogExProjectionPreservesTransparentOutputs() throws Exception {
        Bitcoiny litecoin = coin(mock(BitcoinyBlockchainProvider.class), Litecoin.LitecoinNet.MAIN.getParams(), "LTC");
        Transaction projected = litecoin.deserializeTransparentTransaction(fixture("mweb-hogex"));
        assertEquals(HOGEX_TXID, projected.getTxId().toString());
        assertEquals(2, projected.getInputs().size());
        assertEquals(2, projected.getOutputs().size());
        assertEquals(80_600_443_222L, projected.getOutput(0).getValue().value);
        assertEquals(1_600_000L, projected.getOutput(1).getValue().value);
        assertEquals(0L, projected.getLockTime());
    }

    @Test
    public void rejectsUnsupportedFlagsAndTruncatedHogEx() throws Exception {
        Bitcoiny litecoin = coin(mock(BitcoinyBlockchainProvider.class), Litecoin.LitecoinNet.MAIN.getParams(), "LTC");
        byte[] data = fixture("mweb-hogex");
        assertRejected(litecoin, Arrays.copyOf(data, data.length - 1));
        data[5] |= 2;
        assertRejected(litecoin, data);
        Bitcoiny bitcoin = coin(mock(BitcoinyBlockchainProvider.class), Bitcoin.BitcoinNet.MAIN.getParams(), "BTC");
        assertRejected(bitcoin, fixture("mweb-pegin"));
    }

    private static void assertRejected(Bitcoiny coin, byte[] bytes) throws Exception {
        try {
            coin.deserializeTransparentTransaction(bytes);
            fail("Invalid or unsupported transaction was accepted");
        } catch (ForeignBlockchainException | org.bitcoinj.core.ProtocolException expected) { }
    }

    static byte[] fixture(String name) throws Exception {
        try (InputStream stream = LitecoinMwebTransactionTests.class.getResourceAsStream("/foreign/litecoin/" + name + ".hex")) {
            assertNotNull(stream);
            return HashCode.fromString(new String(stream.readAllBytes(), StandardCharsets.US_ASCII).replaceAll("\\s", "")).asBytes();
        }
    }

    private static Bitcoiny coin(BitcoinyBlockchainProvider provider, NetworkParameters params, String currency) {
        return new Bitcoiny(provider, new Context(params), currency, Coin.valueOf(10_000)) {
            @Override public long getP2shFee(Long timestamp) { return 1000; }
            @Override public long getFeeRequired() { return 1000; }
            @Override public void setFeeRequired(long fee) { }
        };
    }
}
