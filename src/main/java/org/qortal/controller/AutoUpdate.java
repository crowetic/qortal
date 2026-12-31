package org.qortal.controller;

import com.google.common.hash.HashCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.qortal.ApplyUpdate;
import org.qortal.api.ApiRequest;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.globalization.Translator;
import org.qortal.gui.SysTray;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.transaction.ArbitraryTransaction;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transform.Transformer;

import java.awt.TrayIcon.MessageType;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeoutException;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.stream.Collectors;

/* NOTE: It is CRITICAL that we use OpenJDK and not Java SE because our uber jar repacks BouncyCastle which, in turn, unsigns BC causing it to be rejected as a security provider by Java SE. */

public class AutoUpdate extends Thread {

	public static final String JAR_FILENAME = "qortal.jar";
	public static final String NEW_JAR_FILENAME = "new-" + JAR_FILENAME;
	public static final String AGENTLIB_JVM_HOLDER_ARG = "-DQORTAL_agentlib=";

	private static final Logger LOGGER = LogManager.getLogger(AutoUpdate.class);
	private long checkInterval = 20 * 60 * 1000L; // ms
	private static final long JAVA_REMINDER_INTERVAL = 24 * 60 * 60 * 1000L; // ms

	private static final int DEV_GROUP_ID = 1;
	private static final int UPDATE_SERVICE = 1;

	private static final int GIT_COMMIT_HASH_LENGTH = 20; // SHA-1
	private static final int EXPECTED_DATA_LENGTH = Transformer.TIMESTAMP_LENGTH + GIT_COMMIT_HASH_LENGTH + Transformer.SHA256_LENGTH;

	/** This byte value used to hide contents from deep-inspection firewalls in case they block updates. */
	public static final byte XOR_VALUE = (byte) 0x5a;

	/** Class files start with this value, and their major version is this much higher than the Java version they need. */
	private static final int CLASS_FILE_MAGIC = 0xCAFEBABE;
	private static final int CLASS_VERSION_OFFSET = 44;

	private static AutoUpdate instance;

	/** Java version needed by an update that we couldn't take, or 0 if there is none. */
	private static int missingJavaVersion = 0;
	private static byte[] missingJavaDownloadHash = null;
	private static long lastJavaReport = 0;

	private volatile boolean isStopping = false;

	private AutoUpdate() {
	}

	public static AutoUpdate getInstance() {
		if (instance == null)
			instance = new AutoUpdate();

		return instance;
	}

	@Override
	public void run() {
		Thread.currentThread().setName("Auto-update");

		long buildTimestamp = Controller.getInstance().getBuildTimestamp() * 1000L;
		boolean attemptedUpdate = false;
		String updateDir = System.getProperty("qortal.dockerUpdateDir");
		Path dockerDir = updateDir == null ? null : Paths.get(updateDir);
		Path download = dockerDir == null ? Paths.get(NEW_JAR_FILENAME) : dockerDir.resolve(NEW_JAR_FILENAME);
		boolean restartContainer = false;

		while (!isStopping) {
			try {
				Thread.sleep(checkInterval);
			} catch (InterruptedException e) {
				return;
			}

			// The message about a missing Java version is easily missed, so repeat it from time to time
			if (missingJavaVersion > 0 && System.currentTimeMillis() - lastJavaReport >= JAVA_REMINDER_INTERVAL)
				reportMissingJavaVersion();

			// Try to clean up any leftover downloads (but if have attempted update then don't delete new JAR)
			if (!attemptedUpdate)
				try {
					Files.deleteIfExists(download);
				} catch (IOException de) {
					// Whatever
				}

			// Look for "update" tx which is arbitrary tx in dev-group with service 1 and timestamp later than buildTimestamp
			try (final Repository repository = RepositoryManager.getRepository()) {
				byte[] signature = repository.getTransactionRepository().getLatestAutoUpdateTransaction(TransactionType.ARBITRARY, DEV_GROUP_ID, UPDATE_SERVICE);
				if (signature == null)
					continue;

				TransactionData transactionData = repository.getTransactionRepository().fromSignature(signature);
				if (!(transactionData instanceof ArbitraryTransactionData))
					continue;

				// Transaction needs to be newer than this build
				if (transactionData.getTimestamp() <= buildTimestamp)
					continue;

				ArbitraryTransaction arbitraryTransaction = new ArbitraryTransaction(repository, transactionData);
				if (!arbitraryTransaction.isDataLocal())
					continue; // We can't access data

				// TODO: check arbitrary data length (pre-fetch) matches build timestamp (8) + git commit length (20) + sha256 hash length (32) = 60 bytes

				byte[] data = arbitraryTransaction.fetchData();
				if (data.length != EXPECTED_DATA_LENGTH) {
					LOGGER.debug(String.format("Arbitrary data length %d doesn't match %d", data.length, EXPECTED_DATA_LENGTH));
					continue;
				}

				ByteBuffer byteBuffer = ByteBuffer.wrap(data);

				long updateTimestamp = byteBuffer.getLong();
				if (updateTimestamp <= buildTimestamp)
					continue; // update is the same, or older, than current code

				byte[] commitHash = new byte[GIT_COMMIT_HASH_LENGTH];
				byteBuffer.get(commitHash);

				byte[] downloadHash = new byte[Transformer.SHA256_LENGTH];
				byteBuffer.get(downloadHash);

				if (Arrays.equals(downloadHash, missingJavaDownloadHash))
					continue; // We already know that we can't take this one, but there might be another one later

				LOGGER.info(String.format("Update's git commit hash: %s", HashCode.fromBytes(commitHash).toString()));

				String[] autoUpdateRepos = Settings.getInstance().getAutoUpdateRepos();
				for (String repo : autoUpdateRepos) {
					UpdateResult result = attemptUpdate(commitHash, downloadHash, repo, download, dockerDir);
					if (result == UpdateResult.INCOMPATIBLE)
						break;
					if (result == UpdateResult.READY) {
						restartContainer = dockerDir != null;
						// Consider ourselves updated so don't re-re-re-download
						buildTimestamp = System.currentTimeMillis();
						attemptedUpdate = true;
						break;
					}
				}
			} catch (DataException e) {
				LOGGER.warn("Repository issue to find updates", e);
			}

			if (restartContainer) {
				// Release the repository first. A separate thread lets shutdown interrupt this updater safely.
				new Thread(Controller.getInstance()::shutdownAndExit, "Docker update shutdown").start();
				return;
			}
		}

		LOGGER.info("Stopping auto-update service");
	}

	public void shutdown() {
		isStopping = true;
		this.interrupt();
	}

	enum UpdateResult { FAILED, INCOMPATIBLE, READY }

	static UpdateResult attemptUpdate(byte[] commitHash, byte[] downloadHash, String repoBaseUri,
			Path newJar, Path dockerDir) {
		String repoUri = String.format(repoBaseUri, HashCode.fromBytes(commitHash).toString());
		LOGGER.info(String.format("Fetching update from %s", repoUri));
		byte[] jarHash;

		try (InputStream in = ApiRequest.fetchStream(repoUri)) {
			jarHash = downloadVerifiedJar(in, newJar, downloadHash, dockerDir != null);
		} catch (IOException e) {
			LOGGER.warn("Unable to download or verify update from {}: {}", repoUri, e.getMessage());
			deleteDownload(newJar);
			return UpdateResult.FAILED; // failed - try another repo
		}

		// The update can't start, or even replace this version, if it needs a newer Java than the one we are using
		int requiredJavaVersion = getRequiredJavaVersion(newJar);
		if (requiredJavaVersion > Runtime.version().feature()) {
			missingJavaVersion = requiredJavaVersion;
			missingJavaDownloadHash = downloadHash;
			deleteDownload(newJar);
			reportMissingJavaVersion();
			return UpdateResult.INCOMPATIBLE;
		}

		// Give repository a chance to backup in case things go badly wrong (if enabled)
		if (Settings.getInstance().getRepositoryBackupInterval() > 0) {
			try {
				// Timeout if the database isn't ready for backing up after 60 seconds
				long timeout = 60 * 1000L;
				RepositoryManager.backup(true, "backup", timeout);

			} catch (TimeoutException e) {
				LOGGER.info("Attempt to backup repository failed due to timeout: {}", e.getMessage());
				// Continue with the auto update anyway...
			}
		}

		if (dockerDir != null) {
			try {
				DockerUpdate.stage(dockerDir, newJar, jarHash);
				LOGGER.info("Verified Core update staged for container restart");
				return UpdateResult.READY;
			} catch (IOException e) {
				LOGGER.warn("Unable to stage Docker update", e);
				deleteDownload(newJar);
				return UpdateResult.FAILED;
			}
		}

		// Call ApplyUpdate to end this process (unlocking current JAR so it can be replaced)
		String javaHome = System.getProperty("java.home");
		Path javaBinary = Paths.get(javaHome, "bin", "java");
		Path javaSpawnHelper = Paths.get(javaHome, "lib", "jspawnhelper");
		Path newJarAbsolute = newJar.toAbsolutePath();
		String[] savedArgs = Controller.getInstance().getSavedArgs();

		SysTray.getInstance().showMessage(Translator.INSTANCE.translate("SysTray", "AUTO_UPDATE"),
				Translator.INSTANCE.translate("SysTray", "APPLYING_UPDATE_AND_RESTARTING"),
				MessageType.INFO);

		List<String> javaCandidates = buildJavaCandidates(javaBinary);
		List<String> runtimeInputArgs = ManagementFactory.getRuntimeMXBean().getInputArguments();
		Exception lastException = null;
		int attempt = 0;

		// Try full JVM args first, then retry with a minimal command line.
		for (boolean includeJvmArgs : new boolean[]{true, false}) {
				for (String javaCandidate : javaCandidates) {
					attempt++;
					List<String> javaCmd = buildApplyUpdateCommand(javaCandidate, includeJvmArgs, runtimeInputArgs, savedArgs, newJarAbsolute);
					LOGGER.info("Applying update attempt {} (jvmArgs={}, java={}): {}", attempt, includeJvmArgs, javaCandidate, String.join(" ", javaCmd));

				try {
					startApplyUpdateProcess(javaCmd);
					return UpdateResult.READY; // applying update OK
				} catch (Exception e) {
					lastException = e;
					LOGGER.error("Failed to apply update attempt {} (jvmArgs={}, java={}): {}", attempt, includeJvmArgs, javaCandidate, e.getMessage(), e);
				}
			}
		}

		logLaunchDiagnostics(javaHome, javaBinary, javaSpawnHelper, newJarAbsolute, javaCandidates, attempt, lastException);

		deleteDownload(newJar);
		return UpdateResult.FAILED; // failed - allow retries/repo fallback
	}

	private static void deleteDownload(Path newJar) {
		try {
			Files.deleteIfExists(newJar);
		} catch (IOException e) {
			LOGGER.warn("Failed to delete update download", e);
		}
	}

	/** Check the published hash over the encoded stream. Docker also checks decoded bytes at startup. */
	static byte[] downloadVerifiedJar(InputStream in, Path target, byte[] expectedHash, boolean docker) throws IOException {
		try {
			MessageDigest encoded = MessageDigest.getInstance("SHA-256");
			MessageDigest decoded = docker ? MessageDigest.getInstance("SHA-256") : null;
			try (OutputStream out = Files.newOutputStream(target)) {
				byte[] buffer = new byte[1024 * 1024];
				int count;
				while ((count = in.read(buffer)) != -1) {
					encoded.update(buffer, 0, count);
					for (int i = 0; i < count; i++)
						buffer[i] ^= XOR_VALUE;
					if (decoded != null)
						decoded.update(buffer, 0, count);
					out.write(buffer, 0, count);
				}
			}
			if (!Arrays.equals(expectedHash, encoded.digest()))
				throw new IOException("Update does not match the published SHA-256");
			return decoded == null ? null : decoded.digest();
		} catch (NoSuchAlgorithmException e) {
			throw new IOException("SHA-256 unavailable", e);
		}
	}

	/**
	 * Finds out which Java version an update needs, from the class files that are started first.
	 *
	 * @return Java version, e.g. 11, or 0 if unknown
	 */
	static int getRequiredJavaVersion(Path jar) {
		int requiredJavaVersion = 0;

		try (JarFile jarFile = new JarFile(jar.toFile())) {
			// ApplyUpdate replaces the old version, then the main class is started
			LinkedHashSet<String> classNames = new LinkedHashSet<>();
			classNames.add(ApplyUpdate.class.getName());
			classNames.add(DockerUpdate.class.getName());

			Manifest manifest = jarFile.getManifest();
			String mainClass = manifest == null ? null : manifest.getMainAttributes().getValue(Attributes.Name.MAIN_CLASS);
			classNames.add(mainClass != null ? mainClass.trim() : Controller.class.getName());

			for (String className : classNames) {
				JarEntry entry = jarFile.getJarEntry(className.replace('.', '/') + ".class");
				if (entry == null)
					continue;

				try (DataInputStream in = new DataInputStream(jarFile.getInputStream(entry))) {
					if (in.readInt() != CLASS_FILE_MAGIC)
						continue;

					in.readUnsignedShort(); // minor version
					requiredJavaVersion = Math.max(requiredJavaVersion, in.readUnsignedShort() - CLASS_VERSION_OFFSET);
				}
			}
		} catch (IOException | RuntimeException e) {
			LOGGER.warn("Unable to find out which Java version the update needs: {}", e.getMessage());
		}

		return requiredJavaVersion;
	}

	private static void reportMissingJavaVersion() {
		lastJavaReport = System.currentTimeMillis();
		int javaVersion = Runtime.version().feature();

		LOGGER.warn("Not updating: the new version needs Java {} or later, but this node is running on Java {} ({}). "
				+ "Please install a newer Java, then restart the node with it.",
				missingJavaVersion, javaVersion, System.getProperty("java.home"));

		SysTray.getInstance().showMessage(Translator.INSTANCE.translate("SysTray", "AUTO_UPDATE"),
				Translator.INSTANCE.translate("SysTray", Settings.getInstance().getLocaleLang(), "AUTO_UPDATE_NEEDS_NEWER_JAVA", missingJavaVersion, javaVersion),
				MessageType.WARNING);
	}

	static List<String> buildJavaCandidates(Path javaBinary) {
		LinkedHashSet<String> candidates = new LinkedHashSet<>();
		candidates.add(javaBinary.toString());

		try {
			candidates.add(javaBinary.toRealPath().toString());
		} catch (IOException e) {
			// ignore
		}

		String osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
		if (!osName.contains("win")) {
			candidates.add("/usr/bin/java");
		}

		candidates.add("java");
		return new ArrayList<>(candidates);
	}

	static List<String> sanitizeJvmArguments(List<String> inputArgs) {
		List<String> javaCmd = new ArrayList<>(inputArgs);

		// Disable, but retain, any -agentlib JVM arg as sub-process might fail if it tries to reuse same port
		javaCmd = javaCmd.stream()
				.map(arg -> arg.replace("-agentlib", AGENTLIB_JVM_HOLDER_ARG))
				.collect(Collectors.toList());

		// Remove JNI options as they won't be supported by command-line 'java'
		// These are typically added by the AdvancedInstaller Java launcher EXE
		javaCmd.removeAll(Arrays.asList("abort", "exit", "vfprintf"));

		return javaCmd;
	}

	static List<String> buildApplyUpdateCommand(String javaExecutable, boolean includeJvmArgs,
											 List<String> runtimeInputArgs, String[] savedArgs, Path newJarAbsolute) {
		List<String> javaCmd = new ArrayList<>();
		javaCmd.add(javaExecutable);

		if (includeJvmArgs) {
			javaCmd.addAll(sanitizeJvmArguments(runtimeInputArgs));
		}

		// Call ApplyUpdate using new JAR
		javaCmd.addAll(Arrays.asList("-cp", newJarAbsolute.toString(), ApplyUpdate.class.getCanonicalName()));

		// Add command-line args saved from start-up
		if (savedArgs != null)
			javaCmd.addAll(Arrays.asList(savedArgs));

		return javaCmd;
	}

	private static void startApplyUpdateProcess(List<String> javaCmd) throws IOException {
		ProcessBuilder processBuilder = new ProcessBuilder(javaCmd);

		// New process will inherit our stdout and stderr
		processBuilder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
		processBuilder.redirectError(ProcessBuilder.Redirect.INHERIT);

		Process process = processBuilder.start();

		// Nothing to pipe to new process, so close output stream (process's stdin)
		process.getOutputStream().close();
	}

	private static void logLaunchDiagnostics(String javaHome, Path javaBinary, Path javaSpawnHelper, Path newJarAbsolute,
											 List<String> javaCandidates, int attempts, Exception lastException) {
		LOGGER.error("Failed to apply update after {} attempts. java.home={}, cwd={}, newJar={}, candidates={}",
				attempts, javaHome, Paths.get(".").toAbsolutePath().normalize(), newJarAbsolute, javaCandidates);

		logPathDiagnostics("javaBinary", javaBinary);
		logPathDiagnostics("jspawnhelper", javaSpawnHelper);
		logPathDiagnostics("newJar", newJarAbsolute);

		if (lastException != null) {
			LOGGER.error("Last apply update failure summary: {}", lastException.getMessage(), lastException);
		}
	}

	private static void logPathDiagnostics(String label, Path path) {
		try {
			LOGGER.error("{} -> path={}, exists={}, readable={}, executable={}, size={}",
					label,
					path,
					Files.exists(path),
					Files.isReadable(path),
					Files.isExecutable(path),
					Files.exists(path) ? Files.size(path) : -1L);
		} catch (IOException e) {
			LOGGER.error("{} diagnostics failed for {}: {}", label, path, e.getMessage(), e);
		}
	}
}
