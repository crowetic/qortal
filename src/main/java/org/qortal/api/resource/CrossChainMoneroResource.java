package org.qortal.api.resource;

import org.qortal.block.BlockChain;
import org.qortal.crosschain.monero.MoneroDaemonPool;
import org.qortal.crosschain.monero.MoneroNetwork;
import org.qortal.settings.Settings;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.List;

/** Local trading-devnet transport. This capability never grants Core admin privileges. */
@Path("/crosschain/xmr/v1")
public class CrossChainMoneroResource {
	private static final String CAPABILITY = "{\"version\":1,\"network\":\"stagenet\",\"relay\":true}";
	private static MoneroDaemonPool shared;
	private static List<Integer> configuredPorts;
	private static List<String> configuredUrls;

	@Context
	HttpServletRequest request;

	private static synchronized MoneroDaemonPool pool(List<Integer> ports, List<String> urls) {
		if (!ports.equals(configuredPorts) || !urls.equals(configuredUrls)) {
			shared = new MoneroDaemonPool(ports, urls);
			configuredUrls = List.copyOf(urls);
			configuredPorts = List.copyOf(ports);
		}
		return shared;
	}

	private static Response error(int status, String reason) {
		return Response.status(status).type(MediaType.APPLICATION_JSON)
				.entity("{\"error\":\"" + reason + "\"}").header("Cache-Control", "no-store").build();
	}

	static boolean authenticated(HttpServletRequest request, java.nio.file.Path directory) {
		if (!"127.0.0.1".equals(request.getRemoteAddr()) && !"::1".equals(request.getRemoteAddr()))
			return false;
		String supplied = request.getHeader("X-Qortal-XMR-Key");
		if (supplied == null || !supplied.matches("[a-f0-9]{64}"))
			return false;
		// Dedicated random credential. Never accept a query parameter or local auth bypass.
		try (InputStream input = Files.newInputStream(directory.resolve("monero-stagenet.key"))) {
			byte[] key = input.readNBytes(67);
			if (key.length > 66)
				return false;
			String expected = new String(key, StandardCharsets.US_ASCII).stripTrailing();
			return MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),
					supplied.getBytes(StandardCharsets.US_ASCII));
		} catch (IOException e) {
			return false;
		}
	}

	@GET
	@Path("/{route}")
	public Response get(@PathParam("route") String route) {
		return handle("GET", route, InputStream.nullInputStream());
	}

	@POST
	@Path("/{route}")
	public Response post(@PathParam("route") String route, InputStream body) {
		return handle("POST", route, body);
	}

	private Response handle(String method, String route, InputStream body) {
		Settings settings = Settings.getInstance();
		List<Integer> ports = settings.getMoneroStagenetDaemonPorts();
		List<String> urls = settings.getMoneroStagenetDaemonUrls();
		if ((ports.isEmpty() && urls.isEmpty()) || !settings.isTestNet() || !BlockChain.getInstance().isTestChain()
				|| settings.getMoneroNetwork() != MoneroNetwork.STAGENET)
			return error(404, "DISABLED");
		if (!authenticated(request, java.nio.file.Path.of(settings.getApiKeyPath())))
			return error(403, "UNAUTHORIZED");
		if (request.getQueryString() != null || !route.matches("[a-z_]+(\\.bin)?"))
			return error(400, "INVALID");
		if (request.getContentLengthLong() > MoneroDaemonPool.MAX_REQUEST)
			return error(413, "TOO_LARGE");

		MoneroDaemonPool daemons;
		try {
			daemons = pool(ports, urls);
		} catch (IllegalArgumentException e) {
			return error(503, "MISCONFIGURED");
		}
		if (method.equals("GET") && route.equals("capabilities"))
			return Response.ok(CAPABILITY, MediaType.APPLICATION_JSON).header("Cache-Control", "no-store").build();

		String session = request.getHeader("X-Qortal-XMR-Session");
		if (session == null || !session.matches("[a-f0-9]{32}"))
			return error(400, "INVALID_SESSION");
		try {
			if (method.equals("GET") && route.equals("serverinfos"))
				return Response.ok(daemons.serverInfos(), MediaType.APPLICATION_JSON)
						.header("Cache-Control", "no-store").build();
			byte[] bytes = body.readNBytes(MoneroDaemonPool.MAX_REQUEST + 1);
			if (bytes.length > MoneroDaemonPool.MAX_REQUEST)
				return error(413, "TOO_LARGE");
			MoneroDaemonPool.Reply reply = daemons.request(session, method, "/" + route, bytes);
			return Response.ok(reply.bytes(), reply.binary() ? MediaType.APPLICATION_OCTET_STREAM : MediaType.APPLICATION_JSON)
					.header("Cache-Control", "no-store").build();
		} catch (MoneroDaemonPool.Unavailable e) {
			return error(e.reason == MoneroDaemonPool.Failure.BUSY ? 429 : 503, e.reason.name());
		} catch (IOException | IllegalArgumentException e) {
			return error(400, "INVALID");
		}
	}
}
