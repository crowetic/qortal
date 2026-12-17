package org.qortal.crosschain.monero;

import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Set;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Classify the pinned Hub wallet2 request shapes before selecting a daemon.
 * This is a route filter, not authentication or a complete portable-storage decoder.
 * Forward original bytes only. In particular, wallet2 sends binary data with a JSON media type.
 */
final class MoneroWalletRpc {
	static final int MAX_REQUEST = 1 << 20;
	private static final byte[] BINARY_HEADER = HexFormat.of().parseHex("011101010101020101");
	private static final Pattern HASH = Pattern.compile("[0-9a-fA-F]{64}");
	private static final Pattern HEX = Pattern.compile("[0-9a-fA-F]++");
	private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
			.enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
			.streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(8).maxNumberLength(20).build())
			.build()).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

	enum Operation {
		INFO, VERSION, FORK, FEES, BACKLOG, HEADERS, BLOCKS, HASHES, DISTRIBUTION, OUTPUTS, POOL, TRANSACTIONS, RELAY;

		boolean isReadOnly() {
			return this != RELAY;
		}
	}

	private MoneroWalletRpc() {}

	static Operation classify(String method, String target, byte[] body) {
		if ("GET".equals(method) && "/get_info".equals(target) && body.length == 0)
			return Operation.INFO;

		require("POST".equals(method) && body.length > 0 && body.length <= MAX_REQUEST);
		return switch (target) {
			// wallet2 fast-forwards through hashes before a nonzero restore height.
			case "/gethashes.bin" -> binary(body, Operation.HASHES);
			case "/getblocks.bin" -> binary(body, Operation.BLOCKS);
			case "/get_output_distribution.bin" -> binary(body, Operation.DISTRIBUTION);
			case "/get_outs.bin" -> binary(body, Operation.OUTPUTS);
			case "/json_rpc" -> rpc(object(body));
			// Despite its suffix, this request uses a JSON object.
			case "/get_transaction_pool_hashes.bin" -> {
				fields(object(body), "client");
				yield Operation.POOL;
			}
			case "/gettransactions", "/get_transactions" -> {
				JsonNode request = object(body);
				fields(request, "client", "decode_as_json", "prune", "txs_hashes");
				for (String key : Set.of("decode_as_json", "prune"))
					require(!request.has(key) || request.get(key).isBoolean());
				JsonNode hashes = request.path("txs_hashes");
				require(hashes.isArray() && !hashes.isEmpty() && hashes.size() <= 100);
				for (JsonNode hash : hashes)
					require(hash.isTextual() && HASH.matcher(hash.textValue()).matches());
				yield Operation.TRANSACTIONS;
			}
			case "/sendrawtransaction" -> {
				JsonNode request = object(body);
				fields(request, "client", "tx_as_hex");
				String hex = request.path("tx_as_hex").textValue();
				require(hex != null && hex.length() % 2 == 0 && HEX.matcher(hex).matches());
				yield Operation.RELAY;
			}
			default -> throw unsupported();
		};
	}

	static boolean hasBinaryHeader(byte[] body) {
		return body.length > BINARY_HEADER.length
				&& Arrays.equals(body, 0, BINARY_HEADER.length, BINARY_HEADER, 0, BINARY_HEADER.length);
	}

	private static Operation binary(byte[] body, Operation operation) {
		require(hasBinaryHeader(body));
		return operation;
	}

	private static JsonNode object(byte[] body) {
		try {
			require(body[0] == '{');
			JsonNode node = JSON.readTree(body);
			require(node.isObject());
			return node;
		} catch (IOException e) {
			// Parser exceptions can contain raw request data.
			throw unsupported();
		}
	}

	private static Operation rpc(JsonNode request) {
		fields(request, "id", "jsonrpc", "method", "params");
		require("2.0".equals(request.path("jsonrpc").textValue()));
		JsonNode id = request.path("id");
		require(id.isTextual() && id.textValue().length() <= 64);
		JsonNode params = request.has("params") ? request.get("params") : JSON.createObjectNode();
		String method = request.path("method").textValue();
		require(method != null);
		return switch (method) {
			case "get_info" -> simple(params, Operation.INFO);
			case "get_version" -> simple(params, Operation.VERSION);
			case "get_txpool_backlog" -> simple(params, Operation.BACKLOG);
			case "hard_fork_info" -> {
				fields(params, "client", "version");
				require(number(params, "version") <= 255);
				yield Operation.FORK;
			}
			case "get_fee_estimate" -> {
				fields(params, "client", "grace_blocks");
				require(number(params, "grace_blocks") <= 100);
				yield Operation.FEES;
			}
			case "getblockheadersrange" -> {
				fields(params, "client", "start_height", "end_height");
				long start = number(params, "start_height");
				long end = number(params, "end_height");
				require(end >= start && end - start < 1000);
				yield Operation.HEADERS;
			}
			default -> throw unsupported();
		};
	}

	private static long number(JsonNode params, String name) {
		JsonNode n = params.path(name);
		require(n.isIntegralNumber() && n.canConvertToLong() && n.longValue() >= 0);
		return n.longValue();
	}

	private static Operation simple(JsonNode params, Operation operation) {
		fields(params, "client");
		return operation;
	}

	private static void fields(JsonNode node, String... names) {
		require(node.isObject());
		Set<String> allowed = Set.of(names);
		node.fieldNames().forEachRemaining(name -> require(allowed.contains(name)));
		if (node.has("client")) {
			JsonNode client = node.get("client");
			require(client.isTextual() && client.textValue().length() <= 512);
		}
	}

	private static void require(boolean valid) {
		if (!valid)
			throw unsupported();
	}

	private static IllegalArgumentException unsupported() {
		return new IllegalArgumentException("Unsupported Monero wallet request");
	}
}
