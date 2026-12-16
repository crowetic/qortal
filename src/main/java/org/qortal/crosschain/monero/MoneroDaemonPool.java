package org.qortal.crosschain.monero;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.qortal.crosschain.ServerConfigurationInfo;
import org.qortal.crosschain.ServerInfo;

import java.io.IOException;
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
 * Wallet sessions use only configured local ports and approved HTTPS stagenet servers.
 * Public nodes are opt-in. Neither the wallet nor a peer supplies a URL.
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
		final MoneroDaemonEndpoint endpoint;
		long averageMillis;
		int samples;
		Tip tip;
		long refreshAt;

		Candidate(MoneroDaemonEndpoint endpoint) {
			this.endpoint = endpoint;
		}

		ServerInfo info(boolean current) {
			var origin = endpoint.origin;
			return new ServerInfo(averageMillis, origin.host(), origin.port(), origin.isHttps() ? "SSL" : "TCP", current);
		}

		void suspend() {
			tip = null;
			refreshAt = clock.millis() + REFRESH_MS;
		}

		void refresh(long deadline) throws IOException {
			long start = System.nanoTime();
			Tip verified = verify(endpoint, clock, deadline);
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
			averageMillis += (elapsed - averageMillis) / Math.min(++samples, 10);
			tip = verified;
			refreshAt = clock.millis() + REFRESH_MS;
		}
	}

	private static Tip verify(MoneroDaemonEndpoint endpoint, Clock clock, long deadline) throws IOException {
		JsonNode info = probe(endpoint, "/get_info", "", deadline);
		long height = natural(info, "height");
		String hash = info.path("top_block_hash").asText();
		if (!"stagenet".equals(info.path("nettype").asText()) || height < 2
				|| !hash.matches("[a-f0-9]{64}") || natural(info, "target_height") - height > MAX_LAG
				|| !info.path("synchronized").isBoolean() || !info.path("synchronized").booleanValue()
				|| !isFalse(info, "busy_syncing") || !isFalse(info, "offline"))
			throw new IOException("Daemon not ready");

		// Restricted daemons deliberately mask their software release in get_info.
		// get_version encodes the RPC major and minor in the high/low 16 bits.
		long version = natural(rpc(endpoint, "get_version", "{}", deadline), "version");
		if (version >>> 16 != 3 || (version & 0xffff) < 16)
			throw new IOException("Unsupported daemon RPC version");

		JsonNode genesis = rpc(endpoint, "get_block_header_by_height", "{\"height\":0}", deadline).path("block_header");
		if (natural(genesis, "height") != 0 || !GENESIS.equals(genesis.path("hash").asText()))
			throw new IOException("Wrong chain");
		JsonNode last = rpc(endpoint, "get_last_block_header", "{}", deadline).path("block_header");
		long age = clock.instant().getEpochSecond() - natural(last, "timestamp");
		if (age < -120 || age > 1800 || natural(last, "height") != height - 1
				|| !hash.equals(last.path("hash").asText()))
			throw new IOException("Stale or inconsistent tip");
		return new Tip(height, hash);
	}

	private volatile Candidate current;
	private final Clock clock;
	private final int budgetMillis;
	private final ReentrantLock selection = new ReentrantLock();
	private final List<Candidate> candidates = new ArrayList<>();
	private final Semaphore slots = new Semaphore(4);

	public MoneroDaemonPool(List<Integer> ports) {
		this(ports, List.of());
	}

	public MoneroDaemonPool(List<Integer> ports, List<String> urls) {
		this(ports, urls, Clock.systemUTC(), BUDGET_MS);
	}

	MoneroDaemonPool(List<Integer> ports, Clock clock, int budgetMillis) {
		this(ports, List.of(), clock, budgetMillis);
	}

	private MoneroDaemonPool(List<Integer> ports, List<String> urls, Clock clock, int budgetMillis) {
		this.budgetMillis = budgetMillis;
		this.clock = clock;
		int count = ports.size() + urls.size();
		if (count < 1 || count > 4)
			throw new IllegalArgumentException("Expected one to four stagenet daemons");
		for (Integer port : ports)
			candidates.add(new Candidate(MoneroDaemonEndpoint.local(port)));
		for (String url : urls)
			candidates.add(new Candidate(MoneroDaemonEndpoint.remote(url)));
		if (candidates.stream().map(c -> c.endpoint.origin).distinct().count() != count)
			throw new IllegalArgumentException("Duplicate stagenet daemon");
	}

	/** Snapshot only. Reading the list never contacts a daemon or changes session selection. */
	public ServerConfigurationInfo serverInfos() throws Unavailable {
		if (!selection.tryLock())
			throw new Unavailable(Failure.BUSY);
		try {
			var all = new ArrayList<ServerInfo>();
			var available = new ArrayList<ServerInfo>();
			var cooling = new ArrayList<ServerInfo>();
			long best = candidates.stream().filter(c -> c.tip != null).mapToLong(c -> c.tip.height).max().orElse(0);
			for (Candidate candidate : candidates) {
				boolean conflict = candidate.tip != null && candidates.stream().anyMatch(other ->
						other.tip != null && other.tip.height == candidate.tip.height && !other.tip.equals(candidate.tip));
				boolean unavailable = candidate.tip == null ? candidate.refreshAt > clock.millis()
						: conflict || best - candidate.tip.height > MAX_LAG;
				ServerInfo info = candidate.info(candidate == current && !unavailable);
				all.add(info);
				(unavailable ? cooling : available).add(info);
			}
			return new ServerConfigurationInfo(all, available, cooling);
		} finally {
			selection.unlock();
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

	private static JsonNode rpc(MoneroDaemonEndpoint endpoint, String method, String params, long deadline) throws IOException {
		String query = "{\"jsonrpc\":\"2.0\",\"id\":\"0\",\"method\":\"" + method + "\",\"params\":" + params + "}";
		return probe(endpoint, "/json_rpc", query, deadline);
	}

	private static JsonNode probe(MoneroDaemonEndpoint endpoint, String path, String query, long deadline) throws IOException {
		JsonNode response = JSON.readTree(endpoint.call(path, query.getBytes(StandardCharsets.UTF_8), 65536, deadline).bytes());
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
					// Reserve time for the remaining candidates even if this server stalls.
					long probeBudget = TimeUnit.MILLISECONDS.toNanos(12000 / candidates.size());
					candidate.refresh(System.nanoTime() + Math.min(deadline - System.nanoTime(), probeBudget));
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
				Reply reply = candidate.endpoint.call(path, bytes, MAX_RESPONSE, deadline);
				validateRead(path, reply.bytes(), "stagenet");
				current = candidate;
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
		if (path.endsWith(".bin") && !path.equals("/get_transaction_pool_hashes.bin")) {
			if (!MoneroWalletRpc.hasBinaryHeader(bytes))
				throw new IOException("Invalid daemon binary response");
			return;
		}
		if (path.equals("/sendrawtransaction"))
			return;
		Status status;
		if (path.equals("/json_rpc")) {
			Envelope envelope = JSON.readValue(bytes, Envelope.class);
			if (envelope == null || envelope.error != null)
				throw new IOException("Daemon RPC error");
			status = envelope.result;
		} else if (path.equals("/get_transaction_pool_hashes.bin")) {
			// monerod embeds raw hash octets (including controls and non-UTF-8 bytes)
			// inside tx_hashes. Parse only the status and forward the original bytes.
			var reader = new java.io.InputStreamReader(new java.io.ByteArrayInputStream(bytes),
					java.nio.charset.StandardCharsets.ISO_8859_1);
			status = JSON.readerFor(Status.class)
					.with(com.fasterxml.jackson.core.json.JsonReadFeature.ALLOW_UNESCAPED_CONTROL_CHARS.mappedFeature())
					.readValue(reader);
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
}
