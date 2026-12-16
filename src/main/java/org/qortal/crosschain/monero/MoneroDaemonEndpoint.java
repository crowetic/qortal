package org.qortal.crosschain.monero;

import okhttp3.Dns;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okio.BufferedSink;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/** Origins come exclusively from operator settings or the selected network's seed list. */
final class MoneroDaemonEndpoint {
	private static final MediaType JSON = MediaType.get("application/json");
	private static final OkHttpClient CLIENT = new OkHttpClient.Builder()
			.proxy(Proxy.NO_PROXY).protocols(List.of(Protocol.HTTP_1_1))
			.followRedirects(false).followSslRedirects(false).retryOnConnectionFailure(false)
			.connectTimeout(2500, TimeUnit.MILLISECONDS)
			.readTimeout(10, TimeUnit.SECONDS).writeTimeout(5, TimeUnit.SECONDS)
			.dns(host -> {
				if (host.equals("127.0.0.1"))
					return List.of(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}));
				return publicAddresses(Dns.SYSTEM.lookup(host));
			}).build();

	final HttpUrl origin;

	private MoneroDaemonEndpoint(HttpUrl origin) {
		this.origin = origin;
	}

	static MoneroDaemonEndpoint local(Integer port) {
		if (port == null || port < 1024 || port > 65535)
			throw new IllegalArgumentException("Invalid daemon port");
		return new MoneroDaemonEndpoint(HttpUrl.get("http://127.0.0.1:" + port));
	}

	static MoneroDaemonEndpoint remote(String value) {
		if (value == null || value.length() > 300)
			throw new IllegalArgumentException("Invalid daemon URL");
		URI uri = URI.create(value);
		String host = uri.getHost();
		if (!"https".equalsIgnoreCase(uri.getScheme()) || host == null || uri.getRawUserInfo() != null
				|| uri.getRawQuery() != null || uri.getRawFragment() != null || uri.getRawAuthority().endsWith(":")
				|| !List.of("", "/").contains(uri.getRawPath()) || uri.getPort() == 0 || uri.getPort() > 65535
				|| !host.matches("[a-zA-Z0-9.-]+[.][a-zA-Z]{2,63}"))
			throw new IllegalArgumentException("Expected HTTPS daemon origin");
		String name = host.toLowerCase(Locale.ROOT);
		if (name.endsWith(".localhost") || name.endsWith(".local") || name.endsWith(".internal"))
			throw new IllegalArgumentException("Expected public daemon hostname");
		return new MoneroDaemonEndpoint(new HttpUrl.Builder().scheme("https").host(name)
				.port(uri.getPort() == -1 ? 443 : uri.getPort()).build());
	}

	// Filter the actual socket destinations, not an earlier, separate DNS lookup.
	static List<InetAddress> publicAddresses(List<InetAddress> addresses) throws UnknownHostException {
		if (addresses.isEmpty() || addresses.stream().anyMatch(a -> !isPublic(a)))
			throw new UnknownHostException("Expected only public Monero daemon addresses");
		return addresses;
	}

	private static boolean isPublic(InetAddress a) {
		if (a.isAnyLocalAddress() || a.isLoopbackAddress() || a.isLinkLocalAddress()
				|| a.isSiteLocalAddress() || a.isMulticastAddress())
			return false;
		byte[] ip = a.getAddress();
		int first = ip[0] & 255, second = ip[1] & 255, third = ip[2] & 255;
		if (ip.length == 16) {
			// Global unicast only, excluding transition and documentation prefixes.
			return (first & 0xe0) == 0x20 && !(first == 0x20 && (second == 2 ||
					(second == 1 && (third < 2 || (third == 13 && (ip[3] & 255) == 184)))));
		}
		return first != 0 && first < 224 && !(first == 100 && second >= 64 && second <= 127)
				&& !(first == 192 && ((second == 0 && (third == 0 || third == 2)) || (second == 88 && third == 99)))
				&& !(first == 198 && (second == 18 || second == 19 || (second == 51 && third == 100)))
				&& !(first == 203 && second == 0 && third == 113);
	}

	MoneroDaemonPool.Reply call(String path, byte[] body, int limit, long deadline) throws IOException {
		if (!path.matches("/[a-z_]+(\\.bin)?"))
			throw new IOException("Invalid RPC path");
		Request.Builder request = new Request.Builder().url(origin.newBuilder().encodedPath(path).build())
				.header("Accept-Encoding", "identity");
		if (body.length != 0) {
			// Even a 503 with Retry-After: 0 must never replay a submitted payment.
			request.post(new RequestBody() {
				@Override public MediaType contentType() { return JSON; }
				@Override public long contentLength() { return body.length; }
				@Override public boolean isOneShot() { return true; }
				@Override public void writeTo(BufferedSink sink) throws IOException { sink.write(body); }
			});
		}
		var call = CLIENT.newCall(request.build());
		long remaining = deadline - System.nanoTime();
		if (remaining <= 0 || Thread.currentThread().isInterrupted())
			throw new IOException("Daemon deadline");
		call.timeout().timeout(remaining, TimeUnit.NANOSECONDS);
		try (Response response = call.execute()) {
			if (response.code() != 200 || response.body() == null ||
					!"identity".equalsIgnoreCase(response.header("Content-Encoding", "identity")))
				throw new IOException("Daemon HTTP failure");
			long length = response.body().contentLength();
			if (length > limit)
				throw new IOException("Oversize daemon response");
			byte[] bytes = response.body().byteStream().readNBytes(limit + 1);
			if (bytes.length == 0 || bytes.length > limit || (length >= 0 && length != bytes.length)
					|| deadline - System.nanoTime() <= 0)
				throw new IOException("Invalid or late daemon response");
			return new MoneroDaemonPool.Reply(bytes, "application/octet-stream".equalsIgnoreCase(
					response.header("Content-Type", "").split(";", 2)[0].trim()));
		}
	}
}
