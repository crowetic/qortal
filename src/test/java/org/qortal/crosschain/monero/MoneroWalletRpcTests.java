package org.qortal.crosschain.monero;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;
import org.qortal.crosschain.monero.MoneroWalletRpc.Operation;

import com.sun.net.httpserver.HttpServer;

import static org.junit.Assert.*;

public class MoneroWalletRpcTests {
	private static byte[] bytes(String text) {
		return text.getBytes(StandardCharsets.UTF_8);
	}

	private static Operation post(String target, String body) {
		return MoneroWalletRpc.classify("POST", target, bytes(body));
	}

	private static String rpc(String method, String params) {
		return """
				{"jsonrpc":"2.0","id":"0","method":"%s","params":%s}
				""".formatted(method, params);
	}

	private static void reject(String target, String body) {
		var failure = assertThrows(IllegalArgumentException.class, () -> post(target, body));
		assertEquals("Unsupported Monero wallet request", failure.getMessage());
	}

	@Test
	public void supportsServiceProbeAndObservedQueries() {
		assertEquals(Operation.INFO, MoneroWalletRpc.classify("GET", "/get_info", new byte[0]));
		assertEquals(Operation.INFO, post("/json_rpc", rpc("get_info", "{}")));
		assertEquals(Operation.VERSION, post("/json_rpc", rpc("get_version", "{}")));
		assertEquals(Operation.FORK, post("/json_rpc", rpc("hard_fork_info", "{\"version\":1}")));
		assertEquals(Operation.FEES, post("/json_rpc", rpc("get_fee_estimate", "{\"grace_blocks\":10}")));
		assertEquals(Operation.BACKLOG, post("/json_rpc", rpc("get_txpool_backlog", "{}")));
		assertEquals(Operation.HEADERS, post("/json_rpc",
				rpc("getblockheadersrange", "{\"start_height\":1,\"end_height\":1000}")));
		assertEquals(Operation.POOL, post("/get_transaction_pool_hashes.bin", "{\"client\":\"\"}"));
	}

	@Test
	public void distinguishesRelayFromBothLookupSpellings() {
		for (String path : new String[] { "/gettransactions", "/get_transactions" })
			assertEquals(Operation.TRANSACTIONS, post(path, "{\"txs_hashes\":[\"" + "a".repeat(64) + "\"]}"));
		assertEquals(Operation.RELAY, post("/sendrawtransaction", "{\"tx_as_hex\":\"ab01\"}"));
		for (Operation op : Operation.values())
			assertEquals(op != Operation.RELAY, op.isReadOnly());
	}

	@Test
	public void limitsBinaryRoutesAndPreservesBytes() {
		byte[] payload = HexFormat.of().parseHex("01110101010102010100ff8081");
		byte[] original = payload.clone();
		assertEquals(Operation.HASHES, MoneroWalletRpc.classify("POST", "/gethashes.bin", payload));
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("GET", "/gethashes.bin", payload));
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("POST", "/gethashes", payload));
		reject("/gethashes.bin", "{}");
		assertEquals(Operation.BLOCKS, MoneroWalletRpc.classify("POST", "/getblocks.bin", payload));
		assertEquals(Operation.OUTPUTS, MoneroWalletRpc.classify("POST", "/get_outs.bin", payload));
		assertEquals(Operation.DISTRIBUTION, MoneroWalletRpc.classify("POST", "/get_output_distribution.bin", payload));
		assertArrayEquals(original, payload);
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("POST", "/json_rpc", payload));
		reject("/getblocks.bin", "{}");
		byte[] huge = new byte[MoneroWalletRpc.MAX_REQUEST + 1];
		System.arraycopy(payload, 0, huge, 0, payload.length);
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("POST", "/gethashes.bin", huge));
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("POST", "/getblocks.bin", huge));
	}

	@Test
	public void rejectsUnknownTargetsAndControlMethods() {
		for (String path : new String[] { "http://127.0.0.1/json_rpc", "//json_rpc", "/json_rpc?test",
				"/json_rpc#test", "/json%5frpc", "/get_info", "/stop_daemon" })
			reject(path, rpc("get_info", "{}"));
		for (String method : new String[] { "generateblocks", "transfer", "get_seed", "send_raw_transaction" })
			reject("/json_rpc", rpc(method, "{}"));
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("GET", "/get_info", bytes("{}")));
		assertThrows(IllegalArgumentException.class, () -> MoneroWalletRpc.classify("PUT", "/json_rpc", bytes("{}")));
	}

	@Test
	public void rejectsAmbiguousJsonAndUnexpectedWalletFields() {
		String valid = rpc("get_info", "{}").trim();
		reject("/json_rpc", valid + valid);
		reject("/json_rpc", "[" + valid + "]");
		reject("/json_rpc", valid.replace("\"method\"", "\"method\":\"transfer\",\"method\""));
		reject("/json_rpc", rpc("get_info", "{\"privateSpendKey\":\"fixture\"}"));
		reject("/json_rpc", rpc("get_info", "{\"client\":{}}"));
		reject("/json_rpc", rpc("get_info", "null"));
		reject("/json_rpc", "{\"wallet\":\"fixture");
		reject("/json_rpc", valid.replace("\"2.0\"", "\"1.0\""));
		reject("/json_rpc", rpc("get_fee_estimate", "{\"grace_blocks\":-1}"));
		reject("/json_rpc", rpc("getblockheadersrange", "{\"start_height\":0,\"end_height\":1000}"));
		reject("/json_rpc", rpc("getblockheadersrange", "{\"start_height\":1,\"end_height\":0}"));
		reject("/json_rpc", rpc("getblockheadersrange", "{\"start_height\":0,\"end_height\":18446744073709551615}"));
	}

	@Test
	public void rejectsInvalidRelayAndLookupInputs() {
		for (String hex : new String[] { "", "aa0", "0g" })
			reject("/sendrawtransaction", "{\"tx_as_hex\":\"" + hex + "\"}");
		reject("/sendrawtransaction", "{\"tx_as_hex\":\"aa\",\"do_not_relay\":true}");
		reject("/get_transactions", "{\"txs_hashes\":[]}");
		reject("/gettransactions", "{\"txs_hashes\":[\"bad\"]}");
		reject("/gettransactions", "{\"txs_hashes\":[\"" + "a".repeat(64) + "\"],\"prune\":1}");
	}

	@Test
	public void requiresOfflineFakechainAndExpectedGenesis() throws IOException {
		String validHeader = """
				{"result":{"status":"OK","block_header":{"hash":"%s","height":0}}}
				""".formatted(MoneroRegtestBridge.GENESIS);
		rejectDaemon("mainnet", "true", validHeader, 1);
		rejectDaemon("stagenet", "true", validHeader, 1);
		rejectDaemon("fakechain", "false", validHeader, 1);
		rejectDaemon("fakechain", "\"true\"", validHeader, 1);
		rejectDaemon("fakechain", "true", validHeader.replace(MoneroRegtestBridge.GENESIS, "wrong"), 2);
		rejectDaemon("fakechain", "true", validHeader.replace("OK", "BUSY"), 2);
		rejectDaemon("fakechain", "true", validHeader.replace("height\":0", "height\":1"), 2);
		rejectDaemon("fakechain", "true", "{\"error\":{}," + validHeader.substring(1), 2);
	}

	private static void rejectDaemon(String nettype, String offline, String response, int expectedProbes) throws IOException {
		AtomicInteger requests = new AtomicInteger();
		var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 1);
		server.createContext("/", exchange -> {
			try (exchange) {
				byte[] data = bytes(requests.incrementAndGet() == 1
						? "{\"nettype\":\"" + nettype + "\",\"status\":\"OK\",\"offline\":" + offline + "}"
						: response);
				exchange.sendResponseHeaders(200, data.length);
				exchange.getResponseBody().write(data);
			}
		});
		server.start();
		try {
			var bridge = new MoneroRegtestBridge(server.getAddress().getPort());
			assertThrows(IOException.class, bridge::verifyChain);
			assertEquals(expectedProbes, requests.get());
		} finally {
			server.stop(0);
		}
	}
}
