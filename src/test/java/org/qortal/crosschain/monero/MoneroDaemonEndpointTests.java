package org.qortal.crosschain.monero;

import org.junit.Test;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import static org.junit.Assert.*;

public class MoneroDaemonEndpointTests {
	@Test
	public void rejectsNonHttpsAndAmbiguousOrigins() {
		for (String url : List.of("http://daemon.example.org", "https://localhost:38089",
				"https://127.0.0.1", "https://[::1]", "https://user@node.example",
				"https://node.example:0", "https://node.example:65536", "https://node.example:",
				"https://node.example/a", "https://node.example?key=1", "https://node.example#fragment",
				"https://abc.local", "https://1.2.3.4", "https://foo.internal"))
			assertThrows(url, IllegalArgumentException.class, () -> MoneroDaemonEndpoint.remote(url));
		assertThrows(IllegalArgumentException.class, () -> new MoneroDaemonPool(List.of(),
				List.of("https://node.example", "https://NODE.example:443/")));
	}

	@Test
	public void filtersAllResolvedSocketAddresses() throws Exception {
		var global = InetAddress.getByName("8.8.8.8");
		assertEquals(List.of(global), MoneroDaemonEndpoint.publicAddresses(List.of(global)));
		for (String ip : List.of("0.0.0.0", "127.0.0.1", "10.0.0.1", "172.16.1.1", "192.168.0.1",
				"169.254.169.254", "224.0.0.1", "100.64.0.1", "192.0.2.1", "::", "::1", "fe80::1",
				"fc00::1", "::ffff:127.0.0.1", "2001:db8::1", "2002:7f00:1::1")) {
			var mixed = List.of(global, InetAddress.getByName(ip));
			assertThrows(ip, UnknownHostException.class, () -> MoneroDaemonEndpoint.publicAddresses(mixed));
		}
	}

	@Test
	public void networkListsAreSeparateAndInspectableWithoutConnecting() throws Exception {
		var seeds = MoneroNetwork.STAGENET.getDaemonSeeds();
		assertTrue(seeds.size() >= 2);
		assertTrue(MoneroNetwork.MAINNET.getDaemonSeeds().stream().noneMatch(seeds::contains));
		assertTrue(MoneroNetwork.TESTNET.getDaemonSeeds().isEmpty());
		var info = new MoneroDaemonPool(List.of(38081), seeds).serverInfos();
		assertEquals(seeds.size() + 1, info.getServers().size());
		assertEquals("TCP", info.getServers().getFirst().getConnectionType());
		assertEquals("SSL", info.getServers().getLast().getConnectionType());
		assertTrue(info.getServers().stream().noneMatch(s -> s.isCurrent()));
	}
}
