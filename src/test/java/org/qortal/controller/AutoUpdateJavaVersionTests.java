package org.qortal.controller;

import com.sun.net.httpserver.HttpServer;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.qortal.ApplyUpdate;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.globalization.Translator;
import org.qortal.gui.SysTray;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.repository.TransactionRepository;
import org.qortal.settings.Settings;
import org.qortal.test.common.Common;
import org.qortal.transaction.ArbitraryTransaction;

import java.awt.TrayIcon.MessageType;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class AutoUpdateJavaVersionTests extends Common {

	private static final int OUR_JAVA_VERSION = Runtime.version().feature();
	private static final String MAIN_CLASS = "org.qortal.controller.Controller";
	private static final Path NEW_JAR = Paths.get(AutoUpdate.NEW_JAR_FILENAME);

	private Path jar;

	@Before
	public void beforeTest() throws Exception {
		Common.useDefaultSettings();
		this.jar = Files.createTempFile("AutoUpdateJavaVersionTests", ".jar");
		Files.deleteIfExists(NEW_JAR);

		// Forget the update that another test couldn't take
		FieldUtils.writeStaticField(AutoUpdate.class, "missingJavaVersion", 0, true);
		FieldUtils.writeStaticField(AutoUpdate.class, "missingJavaDownloadHash", null, true);
		FieldUtils.writeStaticField(AutoUpdate.class, "lastJavaReport", 0L, true);
	}

	@After
	public void afterTest() throws IOException {
		Files.deleteIfExists(this.jar);
		Files.deleteIfExists(NEW_JAR);
	}

	@Test
	public void testRequiredJavaVersion() throws IOException {
		// Version 55 is Java 11, version 65 is Java 21
		this.writeJar(MAIN_CLASS, 55, 55);
		assertEquals(11, AutoUpdate.getRequiredJavaVersion(this.jar));

		this.writeJar(MAIN_CLASS, 65, 65);
		assertEquals(21, AutoUpdate.getRequiredJavaVersion(this.jar));

		// It's enough if one of them needs it
		this.writeJar(MAIN_CLASS, 55, 65);
		assertEquals(21, AutoUpdate.getRequiredJavaVersion(this.jar));
		this.writeJar(MAIN_CLASS, 65, 55);
		assertEquals(21, AutoUpdate.getRequiredJavaVersion(this.jar));

		// The main class is taken from the manifest
		this.writeJar("org.qortal.Start", 55, 65);
		assertEquals(21, AutoUpdate.getRequiredJavaVersion(this.jar));

		// No manifest
		this.writeJar(null, 55, 65);
		assertEquals(21, AutoUpdate.getRequiredJavaVersion(this.jar));
	}

	@Test
	public void testUnknownJavaVersion() throws IOException {
		// Not a JAR
		Files.writeString(this.jar, "something else");
		assertEquals(0, AutoUpdate.getRequiredJavaVersion(this.jar));

		// No such file
		assertEquals(0, AutoUpdate.getRequiredJavaVersion(this.jar.resolveSibling("missing.jar")));

		// None of the classes, and a file that is too short
		try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(this.jar))) {
			out.putNextEntry(new JarEntry("something.txt"));
		}
		assertEquals(0, AutoUpdate.getRequiredJavaVersion(this.jar));

		try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(this.jar))) {
			out.putNextEntry(new JarEntry("org/qortal/ApplyUpdate.class"));
			out.write(new byte[] {1, 2});
		}
		assertEquals(0, AutoUpdate.getRequiredJavaVersion(this.jar));
	}

	/** Our own classes are the ones that run now, so they never need a newer Java than this one. */
	@Test
	public void testOwnClassesCanRun() throws IOException {
		try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(this.jar))) {
			for (Class<?> ownClass : new Class<?>[] {ApplyUpdate.class, Controller.class}) {
				String name = ownClass.getName().replace('.', '/') + ".class";
				out.putNextEntry(new JarEntry(name));
				out.write(ownClass.getClassLoader().getResourceAsStream(name).readAllBytes());
			}
		}

		int requiredJavaVersion = AutoUpdate.getRequiredJavaVersion(this.jar);
		assertTrue(requiredJavaVersion >= 11);
		assertTrue(requiredJavaVersion <= OUR_JAVA_VERSION);
	}

	@Test
	public void testUpdateThatNeedsNewerJavaIsNotTaken() throws Exception {
		int requiredJavaVersion = OUR_JAVA_VERSION + 1;
		// These classes have no contents, so nothing could be started from them
		this.writeJar(MAIN_CLASS, requiredJavaVersion + 44, requiredJavaVersion + 44);

		byte[] download = Files.readAllBytes(this.jar);
		for (int i = 0; i < download.length; ++i)
			download[i] ^= AutoUpdate.XOR_VALUE;

		HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/", exchange -> {
			exchange.sendResponseHeaders(200, download.length);
			exchange.getResponseBody().write(download);
			exchange.close();
		});
		server.start();

		SysTray sysTray = mock(SysTray.class);
		try (MockedStatic<SysTray> sysTrays = mockStatic(SysTray.class);
			 MockedStatic<Controller> controllers = mockStatic(Controller.class)) {
			sysTrays.when(SysTray::getInstance).thenReturn(sysTray);

			String repo = "http://127.0.0.1:" + server.getAddress().getPort() + "/%s/qortal.update";
			// Handled, so it doesn't get downloaded again from the other repos
			assertEquals(AutoUpdate.UpdateResult.INCOMPATIBLE,
					AutoUpdate.attemptUpdate(new byte[20], Crypto.digest(download), repo, NEW_JAR, null));

			// The node goes on without having prepared the update
			controllers.verifyNoInteractions();
			assertFalse(Files.exists(NEW_JAR));

			verify(sysTray, times(1)).showMessage(anyString(), contains("Java " + requiredJavaVersion), eq(MessageType.WARNING));
			verifyNoMoreInteractions(sysTray);
		} finally {
			server.stop(0);
		}
	}

	/** After an update that we can't take, there might be another one that we can. */
	@Test
	public void testOtherUpdatesAreStillLookedFor() throws Exception {
		int requiredJavaVersion = OUR_JAVA_VERSION + 1;
		this.writeJar(MAIN_CLASS, requiredJavaVersion + 44, requiredJavaVersion + 44);
		byte[] download = Files.readAllBytes(this.jar);
		for (int i = 0; i < download.length; ++i)
			download[i] ^= AutoUpdate.XOR_VALUE;

		// The other update is the older one of the two. It can't be downloaded, so that nothing is started.
		long now = System.currentTimeMillis();
		List<byte[]> updates = List.of(
				updateData(now - 1000L, (byte) 1, Crypto.digest(download)),
				updateData(now - 1000L, (byte) 1, Crypto.digest(download)),
				updateData(now - 2000L, (byte) 2, new byte[32]));

		List<String> requests = new CopyOnWriteArrayList<>();
		HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/", exchange -> {
			String path = exchange.getRequestURI().getPath();
			requests.add(path.substring(1, 3));
			if (path.startsWith("/01")) {
				exchange.sendResponseHeaders(200, download.length);
				exchange.getResponseBody().write(download);
			} else {
				exchange.sendResponseHeaders(404, -1);
			}
			exchange.close();
		});
		server.start();

		Constructor<AutoUpdate> constructor = AutoUpdate.class.getDeclaredConstructor();
		constructor.setAccessible(true);
		AutoUpdate autoUpdate = constructor.newInstance();
		FieldUtils.writeField(autoUpdate, "checkInterval", 1L, true);
		FieldUtils.writeField(Settings.getInstance(), "autoUpdateRepos", new String[] {
				"http://127.0.0.1:" + server.getAddress().getPort() + "/%s/first", "http://127.0.0.1:" + server.getAddress().getPort() + "/%s/second"}, true);

		Controller controller = mock(Controller.class);
		ArbitraryTransactionData transactionData = mock(ArbitraryTransactionData.class);
		TransactionRepository transactionRepository = mock(TransactionRepository.class);
		Repository repository = mock(Repository.class);
		when(repository.getTransactionRepository()).thenReturn(transactionRepository);
		when(transactionRepository.fromSignature(any())).thenReturn(transactionData);

		AtomicInteger checks = new AtomicInteger();
		when(transactionRepository.getLatestAutoUpdateTransaction(any(), anyInt(), anyInt())).thenAnswer(invocation -> {
			if (checks.incrementAndGet() > updates.size()) {
				autoUpdate.shutdown();
				return null;
			}
			return new byte[64];
		});
		when(transactionData.getTimestamp()).thenAnswer(invocation -> now - (checks.get() < 3 ? 1000L : 2000L));

		String threadName = Thread.currentThread().getName();
		try (MockedStatic<SysTray> sysTrays = mockStatic(SysTray.class);
			 MockedStatic<Controller> controllers = mockStatic(Controller.class);
			 MockedStatic<RepositoryManager> repositories = mockStatic(RepositoryManager.class);
			 MockedConstruction<ArbitraryTransaction> transactions = mockConstruction(ArbitraryTransaction.class, (transaction, context) -> {
				 when(transaction.isDataLocal()).thenReturn(true);
				 when(transaction.fetchData()).thenReturn(updates.get(checks.get() - 1));
			 })) {
			sysTrays.when(SysTray::getInstance).thenReturn(mock(SysTray.class));
			controllers.when(Controller::getInstance).thenReturn(controller);
			repositories.when(RepositoryManager::getRepository).thenReturn(repository);

			String previous = System.getProperty("qortal.dockerUpdateDir");
			Path dockerDir = Files.createTempDirectory("java-version");
			try {
				System.setProperty("qortal.dockerUpdateDir", dockerDir.toString());
				autoUpdate.run();
				verify(controller, never()).shutdownAndExit();
			} finally {
				if (previous == null)
					System.clearProperty("qortal.dockerUpdateDir");
				else
					System.setProperty("qortal.dockerUpdateDir", previous);
				Files.delete(dockerDir);
			}
		} finally {
			Thread.currentThread().setName(threadName);
			server.stop(0);
		}

		// The first one is downloaded once, the other one is tried from both repos
		assertEquals(List.of("01", "02", "02"), requests);
	}

	private static byte[] updateData(long timestamp, byte commitHash, byte[] downloadHash) {
		return ByteBuffer.allocate(60).putLong(timestamp).put(commitHash).position(28).put(downloadHash).array();
	}

	@Test
	public void testMessageInAllLanguages() throws Exception {
		List<String> languages;
		try (Stream<Path> files = Files.list(Paths.get("src/main/resources/i18n"))) {
			languages = files.map(file -> file.getFileName().toString())
					.filter(name -> name.startsWith("SysTray_"))
					.map(name -> name.substring("SysTray_".length(), name.indexOf('.')).replace('_', '-'))
					.collect(Collectors.toList());
		}
		assertFalse(languages.isEmpty());

		for (String language : languages) {
			String message = Translator.INSTANCE.translate("SysTray", language, "AUTO_UPDATE_NEEDS_NEWER_JAVA", 21, 17);
			assertFalse(language, message.startsWith("!!"));
			assertTrue(language, message.indexOf("21") >= 0 && message.indexOf("21") < message.indexOf("17"));
			assertTrue(language, message.length() < 256); // Windows shows no more than this
		}
	}

	private void writeJar(String mainClass, int applyUpdateVersion, int mainClassVersion) throws IOException {
		ByteArrayOutputStream manifestBytes = new ByteArrayOutputStream();
		Manifest manifest = new Manifest();
		manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
		if (mainClass != null)
			manifest.getMainAttributes().put(Attributes.Name.MAIN_CLASS, mainClass);
		manifest.write(manifestBytes);

		try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(this.jar))) {
			if (mainClass != null) {
				out.putNextEntry(new JarEntry("META-INF/MANIFEST.MF"));
				out.write(manifestBytes.toByteArray());
			}

			out.putNextEntry(new JarEntry("org/qortal/ApplyUpdate.class"));
			out.write(classHeader(applyUpdateVersion));

			// Some other class, which doesn't count
			out.putNextEntry(new JarEntry("META-INF/versions/99/org/qortal/ApplyUpdate.class"));
			out.write(classHeader(199));

			out.putNextEntry(new JarEntry((mainClass == null ? MAIN_CLASS : mainClass).replace('.', '/') + ".class"));
			out.write(classHeader(mainClassVersion));

			out.putNextEntry(new JarEntry("something.txt"));
			out.write("something".getBytes(StandardCharsets.UTF_8));
		}
	}

	private static byte[] classHeader(int majorVersion) {
		return ByteBuffer.allocate(10).putInt(0xCAFEBABE).putShort((short) 0).putShort((short) majorVersion).array();
	}

}
