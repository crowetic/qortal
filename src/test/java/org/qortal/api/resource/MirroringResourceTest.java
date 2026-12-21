package org.qortal.api.resource;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.qortal.api.ApiException;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.repository.RepositoryManager;
import org.qortal.transaction.Transaction;
import org.qortal.utils.Base58;
import org.qortal.controller.arbitrary.ArbitraryDataStorageManager.StoragePolicy;
import org.qortal.controller.arbitrary.MirroringManager;
import org.qortal.controller.arbitrary.MirroringPolicy;
import org.qortal.list.ResourceListManager;
import org.qortal.settings.Settings;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.ClientErrorException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MirroringResourceTest extends org.qortal.test.common.Common {
    private static final String POLICY = """
            {"version":1,"revision":0,"defaults":{"sizeUnderBytes":100,"excludeServices":["VIDEO"]},
             "profiles":{"recent":{"maxAgeDays":2,"services":["IMAGE","VIDEO"],"sizeUnderBytes":80}},
             "names":{"Alice":{"profile":"RECENT","identifierPrefix":"art-","sizeUnderBytes":50},
                      "Bob":{"enabled":false}}}
            """;

    @TempDir Path root;
    private Path settings;
    private final MirroringResource resource = new MirroringResource();

    @BeforeEach
    void setup() throws Exception {
        settings = root.resolve("settings.json");
        Files.writeString(settings, new ObjectMapper().writeValueAsString(Map.of(
                "dataPath", root.resolve("data").toString(), "listsPath", root.resolve("lists").toString(), "localAuthBypassEnabled", true,
                "storagePolicy", "MIRRORED", "blockchainConfig", "src/test/resources/test-chain-v2.json",
                "followRules", List.of(Map.of("name", "Legacy", "sizeUnderBytes", 10)))));
        Settings.fileInstance(settings.toString());
        ResourceListManager.reset();
        resource.request = mock(HttpServletRequest.class);
        when(resource.request.getRemoteAddr()).thenReturn("127.0.0.1");
        when(resource.request.getLocale()).thenReturn(Locale.ENGLISH);
    }

    @AfterEach
    void restore() {
        ResourceListManager.reset();
        Settings.fileInstance("src/test/resources/test-settings-v2.json");
    }

    private MirroringPolicy.Rule rule(String name) throws Exception {
        return new ObjectMapper().readValue(resource.effective(name), MirroringPolicy.Rule.class);
    }

    private void seedPreview() throws Exception {
        try (var repository = RepositoryManager.getRepository()) {
            for (int i = 1; i <= 3; i++) {
                byte[] signature = new byte[64];
                signature[0] = (byte) i;
                var base = new BaseTransactionData(System.currentTimeMillis() - i * 1000L, 0,
                        new byte[64], new byte[32], 0L, Transaction.ApprovalStatus.NOT_REQUIRED,
                        null, null, signature);
                byte[] data = new byte[30];
                byte[] hash = org.qortal.crypto.Crypto.digest(data);
                var tx = new ArbitraryTransactionData(base, 5, Service.IMAGE.value, 0, data.length,
                        "Alice", "art-" + i, ArbitraryTransactionData.Method.PUT, null,
                        ArbitraryTransactionData.Compression.NONE, hash,
                        ArbitraryTransactionData.DataType.DATA_HASH, null, List.of());
                repository.getTransactionRepository().save(tx);
                if (i == 1)
                    Files.write(ArbitraryDataFile.getOutputFilePath(Base58.encode(hash), signature, true), data);
            }
            repository.saveChanges();
        }
    }

    @Test
    void httpRoundTrip() throws Exception {
        setRepository(true);
        Server server = new Server(new InetSocketAddress("127.0.0.1", 0));
        ServletContextHandler handler = new ServletContextHandler();
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(new ServletContainer(new ResourceConfig(MirroringResource.class))), "/*");
        server.setHandler(handler);
        try (HttpClient client = HttpClient.newHttpClient()) {
            seedPreview();
            server.start();
            int port = ((ServerConnector) server.getConnectors()[0]).getLocalPort();
            URI base = URI.create("http://127.0.0.1:" + port + "/mirroring");
            var response = HttpResponse.BodyHandlers.ofString();
            var preview = base.resolve("/mirroring/preview?name=Alice");
            String original = resource.policy();
            String candidate = POLICY.replace("\"maxAgeDays\":2", "\"maxAgeDays\":2,\"budgetBytes\":60");
            var proposed = HttpRequest.newBuilder(preview).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(candidate)).build();
            var previewResult = client.send(proposed, response);
            assertEquals(200, previewResult.statusCode(), previewResult.body());
            var estimate = new ObjectMapper().readTree(previewResult.body());
            assertEquals(50, estimate.get("effective").get("sizeUnderBytes").asInt());
            assertEquals(30, estimate.get("estimate").get("localBytes").asLong());
            assertEquals(30, estimate.get("estimate").get("additionalBytes").asLong());
            assertEquals(1, estimate.get("estimate").get("skipped").get("budget exhausted").asInt());
            assertFalse(estimate.get("member").asBoolean());
            assertEquals(original, resource.policy());
            assertEquals(200, client.send(HttpRequest.newBuilder(preview).build(), response).statusCode());
            var save = HttpRequest.newBuilder(base).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(POLICY)).build();
            var result = client.send(save, response);
            assertEquals(200, result.statusCode(), result.body());
            assertEquals(result.body(), client.send(HttpRequest.newBuilder(base).build(), response).body());
            assertEquals(409, client.send(save, response).statusCode());
            var effective = HttpRequest.newBuilder(base.resolve("/mirroring/effective/alice")).build();
            assertEquals(50, new ObjectMapper().readTree(client.send(effective, response).body()).get("sizeUnderBytes").asInt());
            var names = base.resolve("/mirroring/names");
            var alice = HttpRequest.newBuilder(base.resolve("/mirroring/names?name=Alice"));
            assertEquals("true", client.send(alice.POST(HttpRequest.BodyPublishers.noBody()).build(), response).body());
            assertEquals("[\"Alice\"]", client.send(HttpRequest.newBuilder(names).build(), response).body());
            assertEquals("false", client.send(alice.DELETE().build(), response).body());
        } finally {
            server.stop();
            RepositoryManager.closeRepositoryFactory();
        }
    }

    @Test
    void livePolicyAndLegacyFallback() throws Exception {
        assertEquals(StoragePolicy.FOLLOWED, Settings.getInstance().getStoragePolicy());
        assertEquals(10L, rule("legacy").sizeUnderBytes());
        String migrated = resource.replace(resource.policy());
        assertEquals(10L, rule("legacy").sizeUnderBytes());
        assertEquals(409, assertThrows(ClientErrorException.class, () -> resource.replace(POLICY)).getResponse().getStatus());
        assertEquals(migrated, resource.policy());
        String saved = resource.replace(POLICY.replace("\"revision\":0", "\"revision\":1"));
        assertTrue(resource.names().isEmpty());
        assertEquals(100L, rule("legacy").sizeUnderBytes());
        Settings.fileInstance(settings.toString());
        assertEquals(saved, resource.policy());
        assertEquals(50L, rule("ALICE").sizeUnderBytes());
    }

    @Test
    void inheritanceFiltersAndPause() throws Exception {
        resource.replace(POLICY);
        var manager = Settings.getInstance().getMirroringManager();
        assertFalse(manager.shouldScan("Bob", StoragePolicy.FOLLOWED));
        assertTrue(manager.shouldScan("Bob", StoragePolicy.ALL));
        assertTrue(manager.shouldScan("Alice", StoragePolicy.FOLLOWED_OR_VIEWED));
        assertFalse(manager.shouldScan("Alice", StoragePolicy.VIEWED));
        var rule = rule("alice");
        long now = TimeUnit.DAYS.toMillis(10);
        long cutoff = now - TimeUnit.DAYS.toMillis(2);
        assertNull(rule.rejection(Service.IMAGE, 49, "art-one", cutoff, now));
        assertNotNull(rule.rejection(Service.IMAGE, 50, "art-one", cutoff, now));
        assertNotNull(rule.rejection(Service.IMAGE, 49, "art-one", cutoff - 1, now));
        assertNotNull(rule.rejection(Service.IMAGE, 49, null, now, now));
        assertNotNull(rule.rejection(Service.IMAGE, 49, "other", now, now));
        assertNotNull(rule.rejection(Service.VIDEO, 49, "art-one", now, now));
        assertNotNull(rule.rejection(Service.WEBSITE, 49, "art-one", now, now));
        assertNotNull(rule("Bob").rejection(Service.IMAGE, 1, null, now, now));
    }

    @Test
    void membershipInteroperatesWithLegacyLists() {
        assertEquals("true", resource.add("Alice"));
        assertEquals("true", resource.add("alice"));
        ResourceListManager.reset();
        assertEquals(List.of("Alice"), resource.names());
        assertTrue(ResourceListManager.getInstance().addToList("followedNamesExtra", "Alice", true));
        assertEquals(List.of("Alice"), resource.names());
        assertEquals("true", resource.remove("ALICE"));
        assertEquals("[]", ResourceListManager.getInstance().getJSONStringForList("followedNames"));
        assertEquals("false", resource.remove("Bob"));
        assertThrows(ApiException.class, () -> resource.add(" "));
    }

    @Test
    void badEditsLeaveActivePolicyAlone() {
        String before = resource.policy();
        for (String bad : List.of("null", "{}", POLICY + " {}", POLICY.replace("RECENT", "missing"),
                POLICY.replace("maxAgeDays", "typo"), POLICY.replace("IMAGE", "XYZ"),
                POLICY.replace("100", "100.5"), POLICY.replace("100", "-1"), POLICY.replace("\"sizeUnderBytes\":100", "\"budgetBytes\":-1"),
                POLICY.replace("\"Bob\"", "\"ALICE\""), POLICY.replace("\"Bob\"", "\"Alice\""))) {
            assertThrows(ApiException.class, () -> resource.replace(bad), bad);
            assertEquals(before, resource.policy());
        }
    }

    @Test
    void diskFailuresDoNotRelaxRestrictions() throws Exception {
        String before = resource.policy();
        Path dir = root.resolve("lists/.mirroring");
        Files.createDirectories(dir);
        Files.createDirectory(dir.resolve("policy.json"));
        assertThrows(ApiException.class, () -> resource.replace(POLICY));
        assertEquals(before, resource.policy());
        assertThrows(IOException.class, () -> new MirroringManager(root.resolve("lists"), Map.of()));
    }
}
