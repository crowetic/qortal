package org.qortal.crosschain.monero;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.concurrent.Executors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.qortal.crosschain.monero.MoneroWalletRpc.Operation;
import org.qortal.crypto.Crypto;

/**
 * Test-only loopback adapter. Run inside the verifier's isolated network namespace.
 * The test controller owns daemon administration. Wallet traffic gets only the observed routes.
 */
public final class MoneroRegtestBridge {
	private static final String PREFIX = "/crosschain/xmr/v1";
	static final String GENESIS = "418015bb9ae982a1975da7d79277c2705727a56894ba0fb246adaabb1f4632e3";
	private static final ObjectMapper JSON = new ObjectMapper();

	private final int port;
	private String token;
	private boolean loseReply = true;
	private String sweepDigest;
	private boolean retried;
	private String firstRelay;

	MoneroRegtestBridge(int port) {
		if (port < 1 || port > 65535)
			throw new IllegalArgumentException("Invalid daemon port");
		this.port = port;
	}

	private record Reply(String type, byte[] bytes) {}

	private Reply call(String path, byte[] body) throws IOException {
		var reply = MoneroDaemonEndpoint.local(port).call(path, body, MoneroDaemonPool.MAX_RESPONSE,
				System.nanoTime() + 20_000_000_000L);
		return new Reply(reply.binary() ? "application/octet-stream" : "application/json", reply.bytes());
	}

	void verifyChain() throws IOException {
		JsonNode info = JSON.readTree(call("/get_info", new byte[0]).bytes());
		// Regtest shares mainnet address formats and genesis. Never infer the network from those alone.
		if (!"fakechain".equals(info.path("nettype").asText()) || !"OK".equals(info.path("status").asText())
				|| !info.path("offline").isBoolean() || !info.path("offline").booleanValue())
			throw new IOException("Expected an offline Monero regtest daemon");

		byte[] query = """
				{"jsonrpc":"2.0","id":"0","method":"get_block_header_by_height","params":{"height":0}}
				""".getBytes(StandardCharsets.UTF_8);
		JsonNode response = JSON.readTree(call("/json_rpc", query).bytes());
		JsonNode result = response.path("result");
		JsonNode header = result.path("block_header");
		if (response.has("error") || !"OK".equals(result.path("status").asText())
				|| !header.path("height").isIntegralNumber() || !"0".equals(header.get("height").asText())
				|| !GENESIS.equals(header.path("hash").asText()))
			throw new IOException("Wrong regtest genesis");
	}

	private void handle(HttpExchange exchange) throws IOException {
		try (exchange) {
			try {
				URI target = exchange.getRequestURI();
				if (target.isAbsolute() || target.getRawAuthority() != null)
					throw new IllegalArgumentException();
				String route = target.toString();
				if (token != null) {
					String session = exchange.getRequestHeaders().getFirst("X-Qortal-XMR-Session");
					if (!route.startsWith(PREFIX + "/") || session == null || !session.matches("[0-9a-f]{32}")
							|| !token.equals(exchange.getRequestHeaders().getFirst("X-Qortal-XMR-Key")))
						throw new IllegalArgumentException();
					route = route.substring(PREFIX.length());
				}
				byte[] body = exchange.getRequestBody().readNBytes(MoneroWalletRpc.MAX_REQUEST + 1);
				Operation op = MoneroWalletRpc.classify(exchange.getRequestMethod(), route, body);
				System.out.println("REQUEST " + op);
				if (op == Operation.TRANSACTIONS && firstRelay != null && loseReply) {
					System.out.println("LOOKUP_WITHHELD");
					// The wallet cannot immediately resolve the ambiguous submission by hash.
					exchange.sendResponseHeaders(503, -1);
					return;
				}
				boolean sweep = false;
				if (!op.isReadOnly()) {
					verifyChain();
					String signed = JSON.readTree(body).get("tx_as_hex").textValue();
					if (firstRelay == null)
						firstRelay = signed;
					else if (retried && sweepDigest != null && sweepDigest.equals(
							HexFormat.of().formatHex(Crypto.digest(HexFormat.of().parseHex(signed))))) {
						sweep = true;
						sweepDigest = null;
						System.out.println("MATCHED_SWEEP");
					} else if (loseReply || !signed.equals(firstRelay)) {
						System.out.println("REJECTED_REPLAY");
						exchange.sendResponseHeaders(409, -1);
						return;
					} else {
						retried = true;
						System.out.println("IDENTICAL_RETRY");
					}
				}
				Reply result = call(route, body);
				MoneroDaemonPool.validateRead(route, result.bytes(), "fakechain");
				if (!op.isReadOnly() && (loseReply || sweep)) {
					if (!"OK".equals(JSON.readTree(result.bytes()).path("status").asText()))
						throw new IOException("Relay was not accepted");
					System.out.println(sweep ? "SWEEP_REPLY_WITHHELD" : "ACCEPTED_REPLY_WITHHELD");
					exchange.sendResponseHeaders(503, -1);
					return;
				}
				exchange.getResponseHeaders().set("Content-Type", result.type());
				exchange.sendResponseHeaders(200, result.bytes().length);
				exchange.getResponseBody().write(result.bytes());
			} catch (IllegalArgumentException e) {
				System.out.println("UNSUPPORTED");
				exchange.sendResponseHeaders(400, -1);
			} catch (IOException e) {
				System.out.println("DAEMON_ERROR");
				if (exchange.getResponseCode() == -1)
					exchange.sendResponseHeaders(502, -1);
			}
		}
	}

	public static void main(String[] args) throws IOException {
		var bridge = new MoneroRegtestBridge(Integer.parseInt(args[0]));
		bridge.verifyChain();
		var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
		server.createContext("/", bridge::handle);
		try (var executor = Executors.newSingleThreadExecutor();
				var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
			if (args.length > 1 && "--authenticated".equals(args[1])) {
				bridge.token = input.readLine();
				if (bridge.token == null || !bridge.token.matches("[0-9a-f]{64}"))
					throw new IOException("Missing test credential");
			}
			server.setExecutor(executor);
			server.start();
			System.out.println("READY " + server.getAddress().getPort());
			if ("recover".equals(input.readLine())) {
				executor.execute(() -> {
					bridge.loseReply = false;
					System.out.println("RECOVERED");
				});
				// The driver may authorize one exact signed sweep after recovery.
				String sweep = input.readLine();
				if (sweep != null && sweep.matches("sweep [0-9a-f]{64}")) {
					executor.execute(() -> {
						bridge.sweepDigest = sweep.substring(6);
						System.out.println("SWEEP_PINNED");
					});
					input.readLine();
				}
			}
		} finally {
			server.stop(0);
		}
	}
}
