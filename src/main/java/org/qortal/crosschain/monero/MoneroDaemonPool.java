package org.qortal.crosschain.monero;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Operator-provisioned local stagenet daemons only. A port can also point to
 * an operator-controlled tunnel. Neither the request nor a peer supplies a URL.
 */
public final class MoneroDaemonPool {
	public static final int MAX_REQUEST = MoneroWalletRpc.MAX_REQUEST;
	static final int MAX_RESPONSE = 16 << 20;
	static final String GENESIS = "76ee3cc98646292206cd3e86f74d88b4dcc1d937088645e9b0cbca84b7ce74eb";
	private static final ObjectMapper JSON = new ObjectMapper()
			.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
	private static final int MAX_LAG = 3;
	private static final int REFRESH_MS = 15_000;
	private static final int BUDGET_MS = 20_000;

	public enum Failure { BUSY, UNAVAILABLE, CONFLICT, SUBMISSION_UNKNOWN }

	public static final class Unavailable extends Exception {
		public final Failure reason;

		Unavailable(Failure reason) {
			super(reason.name());
			this.reason = reason;
		}
	}

	public record Reply(byte[] bytes, boolean binary) {}
	private record Tip(long height, String hash) {}
	private final class Candidate {
		final int port;
		Tip tip;
		long refreshAt;

		Candidate(int port) {
			this.port = port;
		}

		void suspend() {
			tip = null;
			refreshAt = clock.millis() + REFRESH_MS;
		}

		void refresh(long deadline) throws IOException {
			// Require a fresh local identity check before every submission.
			JsonNode info = probe(port, "/get_info", "", deadline);
			long height = natural(info, "height");
			String hash = info.path("top_block_hash").asText();
			if (!"stagenet".equals(info.path("nettype").asText()) || height < 2
					|| !info.path("version").asText().startsWith("0.18.")
					|| !hash.matches("[a-f0-9]{64}") || natural(info, "target_height") - height > MAX_LAG
					|| !info.path("synchronized").isBoolean() || !info.path("synchronized").booleanValue()
					|| !isFalse(info, "busy_syncing") || !isFalse(info, "offline"))
				throw new IOException("Daemon not ready");

			JsonNode genesis = header(port, "get_block_header_by_height", "{\"height\":0}", deadline);
			if (natural(genesis, "height") != 0 || !GENESIS.equals(genesis.path("hash").asText()))
				throw new IOException("Wrong chain");
			JsonNode last = header(port, "get_last_block_header", "{}", deadline);
			long age = clock.instant().getEpochSecond() - natural(last, "timestamp");
			if (age < -120 || age > 1800 || natural(last, "height") != height - 1
					|| !hash.equals(last.path("hash").asText()))
				throw new IOException("Stale or inconsistent tip");
			this.tip = new Tip(height, hash);
			refreshAt = clock.millis() + REFRESH_MS;
		}
	}

	private final Clock clock;
	private final int budgetMillis;
	private final ReentrantLock selection = new ReentrantLock();
	private final List<Candidate> candidates = new ArrayList<>();
	private final Semaphore slots = new Semaphore(4);

	public MoneroDaemonPool(List<Integer> ports) {
		this(ports, Clock.systemUTC(), BUDGET_MS);
	}

	MoneroDaemonPool(List<Integer> ports, Clock clock, int budgetMillis) {
		this.budgetMillis = budgetMillis;
		this.clock = clock;
		if (ports.isEmpty() || ports.size() > 4 || ports.stream().distinct().count() != ports.size())
			throw new IllegalArgumentException("Expected one to four distinct stagenet daemon ports");
		for (Integer port : ports) {
			if (port == null || port < 1024 || port > 65535)
				throw new IllegalArgumentException("Invalid daemon port");
			candidates.add(new Candidate(port));
		}
	}

	private static boolean isFalse(JsonNode node, String key) {
		return node.path(key).isBoolean() && !node.path(key).booleanValue();
	}

	private static long natural(JsonNode node, String field) throws IOException {
		JsonNode value = node.path(field);
		if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0)
			throw new IOException("Invalid daemon height or time");
		return value.longValue();
	}

	private static JsonNode header(int port, String method, String params, long deadline) throws IOException {
		String query = "{\"jsonrpc\":\"2.0\",\"id\":\"0\",\"method\":\"" + method + "\",\"params\":" + params + "}";
		return probe(port, "/json_rpc", query, deadline).path("block_header");
	}

	private static JsonNode probe(int port, String path, String query, long deadline) throws IOException {
		JsonNode response = JSON.readTree(call(port, path, query.getBytes(StandardCharsets.UTF_8), 65536, deadline).bytes());
		JsonNode result = query.isEmpty() ? response : response.path("result");
		if (response.has("error") || !"OK".equals(result.path("status").asText()) || !isFalse(result, "untrusted"))
			throw new IOException("Unusable daemon response");
		return result;
	}

	private List<Candidate> select(String session, boolean relay, long deadline) throws Unavailable {
		long best = 0;
		Map<Long, String> hashes = new HashMap<>();
		for (Candidate candidate : candidates) {
			checkBudget(deadline);
			if (candidate.refreshAt <= clock.millis() || (relay && candidate.tip != null)) {
				try {
					candidate.refresh(deadline);
				} catch (IOException failed) {
					candidate.suspend();
				}
			}
			if (candidate.tip == null)
				continue;
			Tip tip = candidate.tip;
			String seen = hashes.put(tip.height, tip.hash);
			if (seen != null && !seen.equals(tip.hash))
				throw new Unavailable(Failure.CONFLICT);
			best = Math.max(best, tip.height);
		}
		// Stable distribution across sessions without retaining arbitrary client identifiers.
		List<Candidate> healthy = new ArrayList<>();
		int start = Math.floorMod(session.hashCode(), candidates.size());
		for (int i = 0; i < candidates.size(); ++i) {
			Candidate candidate = candidates.get((start + i) % candidates.size());
			if (candidate.tip != null && best - candidate.tip.height <= MAX_LAG)
				healthy.add(candidate);
		}
		return healthy;
	}

	public Reply request(String session, String method, String path, byte[] bytes) throws Unavailable {
		MoneroWalletRpc.Operation operation = MoneroWalletRpc.classify(method, path, bytes);
		if (!slots.tryAcquire())
			throw new Unavailable(Failure.BUSY);
		long deadline = System.nanoTime() + budgetMillis * 1_000_000L;
		// Bound slow streaming responses as well as idle sockets. Keep the slot
		// until the actual I/O has stopped, even when the caller has timed out.
		FutureTask<Reply> task = new FutureTask<>(() -> {
			try {
				return dispatch(session, operation, path, bytes, deadline);
			} finally {
				slots.release();
			}
		});
		Thread worker = Thread.startVirtualThread(task);
		try {
			return task.get(budgetMillis, TimeUnit.MILLISECONDS);
		} catch (ExecutionException e) {
			if (e.getCause() instanceof Unavailable problem)
				throw problem;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (TimeoutException e) {
			// A late reply must never trigger a second submission.
		}
		worker.interrupt();
		throw new Unavailable(operation.isReadOnly() ? Failure.UNAVAILABLE : Failure.SUBMISSION_UNKNOWN);
	}

	private Reply dispatch(String session, MoneroWalletRpc.Operation operation, String path, byte[] bytes,
			long deadline) throws Unavailable {
		List<Candidate> healthy;
		selection.lock();
		try {
			healthy = select(session, !operation.isReadOnly(), deadline);
		} finally {
			selection.unlock();
		}
		for (Candidate candidate : healthy) {
			checkBudget(deadline);
			try {
				Reply reply = call(candidate.port, path, bytes, MAX_RESPONSE, deadline);
				validateRead(path, reply.bytes(), "stagenet");
				return reply;
			} catch (IOException failed) {
				selection.lock();
				try {
					candidate.suspend();
				} finally {
					selection.unlock();
				}
				if (!operation.isReadOnly())
					throw new Unavailable(Failure.SUBMISSION_UNKNOWN);
			}
		}
		throw new Unavailable(Failure.UNAVAILABLE);
	}

	// Parse just the status fields. Large transaction and header arrays stay
	// in their original encoding and never become a second in-memory tree.
	@JsonIgnoreProperties(ignoreUnknown = true)
	private record Status(String status, Boolean untrusted, String nettype) {}
	@JsonIgnoreProperties(ignoreUnknown = true)
	private record Envelope(Status result, Boolean error) {}

	static void validateRead(String path, byte[] bytes, String network) throws IOException {
		if (path.endsWith(".bin") || path.equals("/sendrawtransaction"))
			return;
		Status status;
		if (path.equals("/json_rpc")) {
			Envelope envelope = JSON.readValue(bytes, Envelope.class);
			if (envelope == null || envelope.error != null)
				throw new IOException("Daemon RPC error");
			status = envelope.result;
		} else {
			status = JSON.readValue(bytes, Status.class);
		}
		if (status == null || !"OK".equals(status.status) || Boolean.TRUE.equals(status.untrusted)
				|| ((path.equals("/get_info") || status.nettype != null) && !network.equals(status.nettype)))
			throw new IOException("Invalid daemon response");
	}

	private static void checkBudget(long deadline) throws Unavailable {
		if (deadline - System.nanoTime() < 1_000_000L || Thread.currentThread().isInterrupted())
			throw new Unavailable(Failure.UNAVAILABLE);
	}

	private static int remaining(long deadline) throws IOException {
		long millis = (deadline - System.nanoTime()) / 1_000_000L;
		if (millis <= 0 || Thread.currentThread().isInterrupted())
			throw new IOException("Daemon deadline");
		return (int) millis;
	}

	static Reply call(int port, String path, byte[] body, int limit, long deadline) throws IOException {
		if (!path.matches("/[a-z_]+(\\.bin)?"))
			throw new IOException("Invalid RPC path");
		URI uri = URI.create("http://127.0.0.1:" + port + path);
		HttpURLConnection connection = (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
		connection.setInstanceFollowRedirects(false);
		connection.setConnectTimeout(Math.min(1500, remaining(deadline)));
		connection.setReadTimeout(Math.min(10000, remaining(deadline)));
		try {
			if (body.length != 0) {
				connection.setRequestProperty("Content-Type", "application/json");
				connection.setDoOutput(true);
				// Streaming disables HttpURLConnection's automatic POST retry.
				connection.setFixedLengthStreamingMode(body.length);
				try (var output = connection.getOutputStream()) {
					output.write(body);
				}
			}
			long length = connection.getContentLengthLong();
			if (connection.getResponseCode() != 200 || length > limit)
				throw new IOException("Daemon HTTP failure");
			try (InputStream input = connection.getInputStream()) {
				byte[] bytes = input.readNBytes(limit + 1);
				remaining(deadline);
				if (bytes.length == 0 || bytes.length > limit || (length >= 0 && length != bytes.length))
					throw new IOException("Invalid daemon response size");
				return new Reply(bytes, "application/octet-stream".equals(connection.getContentType()));
			}
		} finally {
			connection.disconnect();
		}
	}
}
