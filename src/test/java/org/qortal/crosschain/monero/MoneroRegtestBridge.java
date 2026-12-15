package org.qortal.crosschain.monero;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.qortal.crosschain.monero.MoneroWalletRpc.Operation;

/**
 * Test-only loopback adapter. Run inside the verifier's isolated network namespace.
 * The test controller owns daemon administration. Wallet traffic gets only the observed routes.
 */
public final class MoneroRegtestBridge {
	private static final int MAX_RESPONSE = 16 << 20;
	static final String GENESIS = "418015bb9ae982a1975da7d79277c2705727a56894ba0fb246adaabb1f4632e3";
	private static final ObjectMapper JSON = new ObjectMapper();

	private final URI daemon;
	private boolean loseReply = true;
	private String firstRelay;

	MoneroRegtestBridge(int port) {
		if (port < 1 || port > 65535)
			throw new IllegalArgumentException("Invalid daemon port");
		this.daemon = URI.create("http://127.0.0.1:" + port);
	}

	private record Reply(String type, byte[] bytes) {}

	private Reply call(String path, byte[] body) throws IOException {
		HttpURLConnection connection = (HttpURLConnection) daemon.resolve(path).toURL().openConnection(Proxy.NO_PROXY);
		connection.setConnectTimeout(2000);
		connection.setReadTimeout(15000);
		connection.setInstanceFollowRedirects(false);
		try {
			if (body.length > 0) {
				connection.setRequestProperty("Content-Type", "application/json");
				connection.setDoOutput(true);
				// Streaming mode prevents HttpURLConnection from transparently replaying a POST.
				connection.setFixedLengthStreamingMode(body.length);
				try (var output = connection.getOutputStream()) {
					output.write(body);
				}
			}
			if (connection.getResponseCode() != 200 || connection.getContentLengthLong() > MAX_RESPONSE)
				throw new IOException("Unexpected daemon response");
			try (InputStream input = connection.getInputStream()) {
				byte[] bytes = input.readNBytes(MAX_RESPONSE + 1);
				if (bytes.length > MAX_RESPONSE ||
						(connection.getContentLengthLong() >= 0 && connection.getContentLengthLong() != bytes.length))
					throw new IOException("Invalid response length");
				return new Reply(connection.getContentType(), bytes);
			}
		} finally {
			connection.disconnect();
		}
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
				byte[] body = exchange.getRequestBody().readNBytes(MoneroWalletRpc.MAX_REQUEST + 1);
				Operation op = MoneroWalletRpc.classify(exchange.getRequestMethod(), target.toString(), body);
				System.out.println("REQUEST " + op);
				if (op == Operation.TRANSACTIONS && firstRelay != null && loseReply) {
					System.out.println("LOOKUP_WITHHELD");
					// The wallet cannot immediately resolve the ambiguous submission by hash.
					exchange.sendResponseHeaders(503, -1);
					return;
				}
				if (!op.isReadOnly()) {
					verifyChain();
					String signed = JSON.readTree(body).get("tx_as_hex").textValue();
					if (firstRelay == null)
						firstRelay = signed;
					else if (loseReply || !signed.equals(firstRelay)) {
						System.out.println("REJECTED_REPLAY");
						exchange.sendResponseHeaders(409, -1);
						return;
					} else {
						System.out.println("IDENTICAL_RETRY");
					}
				}
				Reply result = call(target.getRawPath(), body);
				if (!op.isReadOnly() && loseReply) {
					if (!"OK".equals(JSON.readTree(result.bytes()).path("status").asText()))
						throw new IOException("Relay was not accepted");
					System.out.println("ACCEPTED_REPLY_WITHHELD");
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
			server.setExecutor(executor);
			server.start();
			System.out.println("READY " + server.getAddress().getPort());
			if ("recover".equals(input.readLine())) {
				executor.execute(() -> {
					bridge.loseReply = false;
					System.out.println("RECOVERED");
				});
				input.readLine();
			}
		} finally {
			server.stop(0);
		}
	}
}
