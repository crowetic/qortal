package org.qortal.crosschain.monero;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Test;
import org.qortal.crosschain.monero.MoneroDaemonPool.Failure;
import org.qortal.crosschain.monero.MoneroDaemonPool.Unavailable;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.*;

public class MoneroDaemonPoolTests {
	private static final byte[] BLOCKS = HexFormat.of().parseHex("01110101010102010100ff8081");
	private static final byte[] RELAY = "{\"tx_as_hex\":\"12ab\"}".getBytes(UTF_8);
	private final List<HttpServer> servers = new ArrayList<>();
	private final java.util.concurrent.ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
	private volatile long now = 1_800_000_000L;
	private final Clock clock = new Clock() {
		public ZoneId getZone() { return ZoneOffset.UTC; }
		public Clock withZone(ZoneId zone) { return Clock.fixed(instant(), zone); }
		public Instant instant() { return Instant.ofEpochSecond(now); }
	};

	@After
	public void stop() {
		servers.forEach(server -> server.stop(0));
		executor.shutdownNow();
	}

	private final class Daemon {
		final int port;
		final AtomicInteger probes = new AtomicInteger();
		final AtomicInteger calls = new AtomicInteger();
		volatile String network = "stagenet";
		volatile long rpcVersion = 196624;
		volatile String softwareVersion = "";
		volatile String genesis = MoneroDaemonPool.GENESIS;
		volatile String hash = "a".repeat(64);
		volatile long height = 100;
		volatile long timestamp = now;
		volatile boolean busy;
		volatile boolean oversized;
		volatile boolean html;
		volatile int code = 200;
		volatile String transactionResponse = "{\"status\":\"OK\",\"txs\":[]}";
		volatile CountDownLatch entered;
		volatile CountDownLatch release;

		Daemon() throws IOException {
			HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
			servers.add(server);
			port = server.getAddress().getPort();
			server.createContext("/", this::handle);
			server.setExecutor(executor);
			server.start();
		}

		void handle(HttpExchange exchange) throws IOException {
			try (exchange) {
				byte[] body = exchange.getRequestBody().readAllBytes();
				byte[] reply;
				switch (exchange.getRequestURI().getPath()) {
					case "/get_info" -> {
						probes.incrementAndGet();
						reply = """
								{"nettype":"%s","height":%d,"target_height":0,"version":"%s",
								"top_block_hash":"%s","busy_syncing":%s,"offline":false,"synchronized":true,
								"status":"OK","untrusted":false}
								""".formatted(network, height, softwareVersion, hash, busy).getBytes(UTF_8);
					}
					case "/json_rpc" -> {
						String method = new String(body, UTF_8);
						if (method.contains("get_version")) {
							reply = """
									{"result":{"status":"OK","untrusted":false,"version":%d}}
									""".formatted(rpcVersion).getBytes(UTF_8);
							break;
						}
						boolean tip = method.contains("get_last_block_header");
						reply = """
								{"result":{"status":"OK","untrusted":false,"block_header":{
								"height":%d,"hash":"%s","timestamp":%d}}}
								""".formatted(tip ? height - 1 : 0, tip ? hash : genesis, timestamp).getBytes(UTF_8);
					}
					default -> {
						calls.incrementAndGet();
						if (entered != null) {
							entered.countDown();
							try {
								release.await(6, TimeUnit.SECONDS);
							} catch (InterruptedException e) {
								Thread.currentThread().interrupt();
								return;
							}
						}
						if (oversized || code != 200) {
							exchange.getResponseHeaders().set("Retry-After", "0");
							exchange.sendResponseHeaders(code, oversized ? MoneroDaemonPool.MAX_RESPONSE + 1L : -1);
							return;
						}
						exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
						reply = exchange.getRequestURI().getPath().equals("/gettransactions")
								? transactionResponse.getBytes(UTF_8) : html ? "<html>error</html>".getBytes(UTF_8) : body;
					}
				}
				exchange.sendResponseHeaders(200, reply.length);
				exchange.getResponseBody().write(reply);
			}
		}
	}

	private MoneroDaemonPool pool(Daemon... daemons) {
		return new MoneroDaemonPool(java.util.Arrays.stream(daemons).map(d -> d.port).toList(), clock, 5000);
	}

	private byte[] read(MoneroDaemonPool pool, String session) throws Unavailable {
		return pool.request(session, "POST", "/getblocks.bin", BLOCKS).bytes();
	}

	@Test
	public void restoreHashesAreBinaryReadsThatCanFailOver() throws Exception {
		Daemon first = new Daemon(), second = new Daemon();
		first.html = true;
		var result = pool(first, second).request("0", "POST", "/gethashes.bin", BLOCKS);
		assertTrue(result.binary());
		assertArrayEquals(BLOCKS, result.bytes());
		assertEquals(1, first.calls.get());
		assertEquals(1, second.calls.get());
	}

	@Test
	public void rejectsInvalidOperatorConfiguration() {
		for (List<Integer> ports : List.of(List.<Integer>of(), List.of(80), List.of(65536), List.of(38081, 38081),
				List.of(38081, 38082, 38083, 38084, 38085)))
			assertThrows(IllegalArgumentException.class, () -> new MoneroDaemonPool(ports));
	}

	@Test
	public void rejectsWrongChainBusyOrStaleCandidatesAndRecoversAfterCooldown() throws Exception {
		Daemon one = new Daemon(), two = new Daemon(), three = new Daemon(), four = new Daemon();
		one.network = "mainnet";
		two.genesis = MoneroRegtestBridge.GENESIS;
		three.busy = true;
		four.timestamp -= 1801;
		var pool = pool(one, two, three, four);
		assertEquals(Failure.UNAVAILABLE, assertThrows(Unavailable.class, () -> read(pool, "0")).reason);
		one.network = "stagenet";
		assertThrows(Unavailable.class, () -> read(pool, "0"));
		assertEquals(1, one.probes.get());
		now += 16;
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertEquals(0, two.calls.get() + three.calls.get() + four.calls.get());
	}

	@Test
	public void retainsSessionDistributionAndFailsOverOnlyOnReads() throws Exception {
		Daemon first = new Daemon(), second = new Daemon();
		var pool = pool(first, second);
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertArrayEquals(BLOCKS, read(pool, "1"));
		assertEquals(2, first.calls.get());
		assertEquals(1, second.calls.get());
		first.oversized = true;
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertEquals(2, second.calls.get());
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertEquals(3, first.calls.get());
	}

	@Test
	public void failsOverOnBusyAndMalformedJsonWithoutChangingSuccessfulBytes() throws Exception {
		Daemon first = new Daemon(), second = new Daemon(), third = new Daemon();
		first.transactionResponse = "{\"status\":\"BUSY\"}";
		second.transactionResponse = "{";
		byte[] request = ("{\"txs_hashes\":[\"" + "a".repeat(64) + "\"]}").getBytes(UTF_8);
		var result = pool(first, second, third).request("0", "POST", "/gettransactions", request);
		assertArrayEquals(third.transactionResponse.getBytes(UTF_8), result.bytes());
		assertEquals(3, first.calls.get() + second.calls.get() + third.calls.get());
	}

	@Test
	public void acceptsMaskedReleaseAndRejectsIncompatibleRpcEvenWithPlausibleRelease() throws Exception {
		Daemon obsolete = new Daemon(), wrongMajor = new Daemon(), restricted = new Daemon();
		obsolete.softwareVersion = "0.18.5.5-release";
		obsolete.rpcVersion = (3 << 16) | 15;
		wrongMajor.rpcVersion = (4 << 16) | 16;
		var pool = pool(obsolete, wrongMajor, restricted);
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertEquals(0, obsolete.calls.get() + wrongMajor.calls.get());
		assertEquals(1, restricted.calls.get());
		var snapshot = pool.serverInfos();
		assertEquals(3, snapshot.getServers().size());
		assertEquals(2, snapshot.getUselessServers().size());
		assertEquals(restricted.port, snapshot.getRemainingServers().getFirst().getPort());
		assertTrue(snapshot.getRemainingServers().getFirst().isCurrent());
	}

	@Test
	public void excludesLaggingAndConflictingTips() throws Exception {
		Daemon first = new Daemon(), second = new Daemon();
		var pool = pool(first, second);
		first.height -= 4;
		assertArrayEquals(BLOCKS, read(pool, "0"));
		assertEquals(0, first.calls.get());
		first.height = second.height;
		first.hash = "b".repeat(64);
		now += 16;
		assertEquals(Failure.CONFLICT, assertThrows(Unavailable.class, () -> read(pool, "0")).reason);
		assertTrue(pool.serverInfos().getRemainingServers().isEmpty());
	}

	@Test
	public void rejectsHtmlForBinaryReadsAndChecksJsonPoolStatus() throws Exception {
		Daemon first = new Daemon(), second = new Daemon();
		first.html = true;
		assertArrayEquals(BLOCKS, read(pool(first, second), "0"));
		assertEquals(1, second.calls.get());
		String path = "/get_transaction_pool_hashes.bin";
		MoneroDaemonPool.validateRead(path, second.transactionResponse.getBytes(UTF_8), "stagenet");
		var pending = "{\"status\":\"OK\",\"tx_hashes\":\"xx\"}".getBytes(UTF_8);
		pending[pending.length - 4] = (byte) 0xff;
		pending[pending.length - 3] = 3;
		MoneroDaemonPool.validateRead(path, pending, "stagenet");
		assertThrows(IOException.class, () -> MoneroDaemonPool.validateRead("/gettransactions", pending, "stagenet"));
		assertThrows(IOException.class, () -> MoneroDaemonPool.validateRead(path, BLOCKS, "stagenet"));
	}

	@Test
	public void refreshesBeforeRelayAndNeverReplaysAmbiguousSubmission() throws Exception {
		Daemon first = new Daemon(), second = new Daemon();
		var pool = pool(first, second);
		read(pool, "0");
		first.code = 503;
		Unavailable outcome = assertThrows(Unavailable.class,
				() -> pool.request("0", "POST", "/sendrawtransaction", RELAY));
		assertEquals(Failure.SUBMISSION_UNKNOWN, outcome.reason);
		assertEquals(2, first.probes.get());
		assertEquals(2, first.calls.get());
		assertEquals(0, second.calls.get());
	}

	@Test
	public void boundsConcurrencyAndTimesOutBlockedCalls() throws Exception {
		Daemon daemon = new Daemon();
		Daemon spare = new Daemon();
		var pool = new MoneroDaemonPool(List.of(daemon.port, spare.port), clock, 1500);
		daemon.release = new CountDownLatch(1);
		daemon.entered = new CountDownLatch(4);
		var calls = new ArrayList<java.util.concurrent.Future<Failure>>();
		for (int i = 0; i < 4; ++i)
			calls.add(executor.submit(() -> assertThrows(Unavailable.class, () -> read(pool, "0")).reason));
		assertTrue(daemon.entered.await(4, TimeUnit.SECONDS));
		assertEquals(Failure.BUSY, assertThrows(Unavailable.class, () -> read(pool, "0")).reason);
		for (var call : calls)
			assertEquals(Failure.UNAVAILABLE, call.get(3, TimeUnit.SECONDS));
		daemon.release.countDown();
		assertEquals(0, spare.calls.get());
		// Cancellation releases a slot only when the corresponding I/O worker exits.
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		while (true) {
			try {
				assertArrayEquals(BLOCKS, read(pool, "1"));
				break;
			} catch (Unavailable e) {
				if (e.reason != Failure.BUSY || System.nanoTime() >= deadline)
					throw e;
				Thread.sleep(10);
			}
		}
		assertEquals(1, spare.probes.get());
	}
}
