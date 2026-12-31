package org.qortal.test.arbitrary;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.eclipse.jetty.server.LocalConnector;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.api.restricted.resource.RenderResource;
import org.qortal.arbitrary.ArbitraryDataFile.ResourceIdType;
import org.qortal.arbitrary.ArbitraryDataReader;
import org.qortal.arbitrary.misc.Service;
import org.qortal.controller.arbitrary.ArbitraryDataManager;
import org.qortal.data.transaction.ArbitraryTransactionData.Method;
import org.qortal.data.transaction.RegisterNameTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.test.common.ArbitraryUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.RegisterNameTransaction;
import org.qortal.utils.Base58;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.*;

public class ArbitraryDataRendererPathTests extends Common {

    private static final String NAME = "TEST";

    private Server server;
    private LocalConnector connector;

    @Before
    public void beforeTest() throws Exception {
        Common.useDefaultSettings();
        FieldUtils.writeField(Settings.getInstance(), "qdnAuthBypassEnabled", true, true);
        FieldUtils.writeField(Settings.getInstance(), "gatewayLoopbackEnabled", true, true);

        // Set difficulty to 1 to speed up the tests
        FieldUtils.writeField(ArbitraryDataManager.getInstance(), "powDifficulty", 1, true);

        this.publish(Service.WEBSITE);
        this.publish(Service.APP);
    }

    @After
    public void afterTest() throws Exception {
        if (this.server != null) {
            this.server.stop();
        }
    }

    @Test
    public void testRender() throws Exception {
        this.start(new ResourceConfig(RenderResource.class));

        this.checkPaths("/render/WEBSITE/TEST");
        this.checkPaths("/render/APP/TEST");
    }

    @Test
    public void testGateway() throws Exception {
        this.start(new ResourceConfig().packages("org.qortal.api.gateway.resource"));

        this.checkPaths("/WEBSITE/TEST");
        this.checkPaths("/APP/TEST");
    }

    private void checkPaths(String prefix) throws Exception {
        assertTrue(this.get(prefix + "/index.html").contains("INDEX"));
        assertTrue(this.get(prefix + "/").contains("INDEX"));
        assertTrue(this.get(prefix + "/folder/inside.txt").contains("INSIDE"));
        assertTrue(this.get(prefix + "/folder/").contains("FOLDER"));
        assertTrue(this.get(prefix + "/folder").contains("FOLDER"));

        for (String path : new String[] {
                "/../outside.txt",
                "/..%2foutside.txt",
                "/%2f%2f..%2foutside.txt",
                "/folder/%2f%2f%2f..%2f..%2foutside.txt",
                "/%2f%2f%2f..%2foutside",
        }) {
            String response = this.get(prefix + path);
            assertFalse("Shouldn't be served: " + prefix + path, response.contains("OUTSIDE"));
        }
    }

    private String get(String path) throws Exception {
        return this.connector.getResponse("GET " + path + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    }

    private void start(ResourceConfig config) throws Exception {
        this.server = new Server();
        this.connector = new LocalConnector(this.server);
        this.server.addConnector(this.connector);

        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        context.setContextPath("/");
        context.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
        this.server.setHandler(context);
        this.server.start();
    }

    /** Publishes and builds a small website, and adds some files next to its directory. */
    private void publish(Service service) throws Exception {
        Path sourcePath = Files.createTempDirectory("ArbitraryDataRendererPathTests");
        Files.createDirectory(sourcePath.resolve("folder"));
        Files.writeString(sourcePath.resolve("index.html"), "<html><head></head><body>INDEX</body></html>");
        Files.writeString(sourcePath.resolve("folder").resolve("index.html"), "<html><head></head><body>FOLDER</body></html>");
        Files.writeString(sourcePath.resolve("folder").resolve("inside.txt"), "INSIDE");

        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

            if (repository.getNameRepository().fromName(NAME) == null) {
                RegisterNameTransactionData transactionData = new RegisterNameTransactionData(TestTransaction.generateBase(alice), NAME, "");
                transactionData.setFee(new RegisterNameTransaction(null, null).getUnitFee(transactionData.getTimestamp()));
                TransactionUtils.signAndMint(repository, transactionData, alice);
            }

            ArbitraryUtils.createAndMintTxn(repository, Base58.encode(alice.getPublicKey()), sourcePath, NAME, null,
                    Method.PUT, service, alice);
        }

        ArbitraryDataReader reader = new ArbitraryDataReader(NAME, ResourceIdType.NAME, service, null);
        reader.loadSynchronously(true);

        Files.writeString(reader.getFilePath().resolveSibling("outside.txt"), "OUTSIDE");
        Path outsidePath = Files.createDirectories(reader.getFilePath().resolveSibling("outside"));
        Files.writeString(outsidePath.resolve("index.html"), "<html><head></head><body>OUTSIDE</body></html>");
    }

}
