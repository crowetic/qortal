package org.qortal.controller;

import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.transaction.ArbitraryTransaction;
import org.qortal.transaction.Transaction.ApprovalStatus;

import javax.net.ssl.HttpsURLConnection;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Properties;
import java.util.jar.JarFile;

import static org.qortal.controller.AutoUpdate.*;

/** Uses the existing service-1 update payload and XOR download format on an explicitly configured test chain. */
final class TestnetAutoUpdate {
	private static final int CONFIRMATIONS = 3;
	private static final long MAX_DOWNLOAD = 256L << 20;

	record Release(byte[] signature, long timestamp, String commit, byte[] digest) {}

	static Release latest(Repository repo, long installed) throws DataException {
		int maxHeight = repo.getBlockRepository().getBlockchainHeight() - CONFIRMATIONS + 1;
		var transactions = repo.getTransactionRepository();
		byte[] signature = transactions.getLatestTestnetUpdate(DEV_GROUP_ID, UPDATE_SERVICE, maxHeight);
		if (signature == null || !(transactions.fromSignature(signature) instanceof ArbitraryTransactionData tx)
				|| tx.getTxGroupId() != DEV_GROUP_ID || tx.getServiceInt() != UPDATE_SERVICE
				|| tx.getApprovalStatus() != ApprovalStatus.NOT_REQUIRED || tx.getTimestamp() <= installed
				|| tx.getDataType() != ArbitraryTransactionData.DataType.RAW_DATA || tx.getData().length != EXPECTED_DATA_LENGTH
				|| !repo.getGroupRepository().adminExists(DEV_GROUP_ID, Crypto.toAddress(tx.getCreatorPublicKey()))
				|| !new ArbitraryTransaction(repo, tx).isSignatureValid())
			return null;

		ByteBuffer data = ByteBuffer.wrap(tx.getData());
		long timestamp = data.getLong();
		if (timestamp <= installed || timestamp > tx.getTimestamp())
			return null;
		byte[] commit = new byte[20], digest = new byte[32];
		data.get(commit).get(digest);
		return new Release(signature, timestamp, HexFormat.of().formatHex(commit), digest);
	}

	private static Release current(long installed) throws DataException {
		try (Repository repo = RepositoryManager.getRepository()) {
			return latest(repo, installed);
		}
	}

	static URI source(String template, String commit) {
		URI uri = URI.create(template.replace("{commit}", commit));
		if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null
				|| uri.getUserInfo() != null || uri.getFragment() != null)
			throw new IllegalArgumentException("Invalid testnet update URL");
		return uri;
	}

	static boolean stage(long installed) throws IOException, DataException {
		Settings settings = Settings.getInstance();
		if (Synchronizer.getInstance().isSynchronizing() || !settings.isTestNet() || !BlockChain.getInstance().isTestChain() || !settings.isAutoUpdateEnabled())
			return false;
		Release release = current(installed);
		if (release == null)
			return false;

		URI url = source(settings.getTestnetAutoUpdateUrl(), release.commit());
		HttpsURLConnection connection = (HttpsURLConnection) url.toURL().openConnection();
		connection.setConnectTimeout(15_000);
		connection.setReadTimeout(30_000);
		connection.setInstanceFollowRedirects(false);
		Path temp = Files.createTempFile(Path.of("."), ".testnet-", ".part");
		try {
			if (connection.getResponseCode() != 200 || connection.getContentLengthLong() > MAX_DOWNLOAD)
				throw new IOException("Invalid update response");
			try (InputStream input = connection.getInputStream()) {
				verify(input, temp, release);
			}
			// Recheck after the download in case of a reorg, newer release or revoked admin.
			Release latest = current(installed);
			if (latest == null || !Arrays.equals(latest.signature(), release.signature())
					|| Synchronizer.getInstance().isSynchronizing() || !Controller.getInstance().isUpToDate())
				return false;
			Files.move(temp, Path.of("testnet-next.jar"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
			return true;
		} finally {
			connection.disconnect();
			Files.deleteIfExists(temp);
		}
	}

	static void verify(InputStream input, Path destination, Release release) throws IOException {
		MessageDigest hash;
		try {
			hash = MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
		try (var output = Files.newOutputStream(destination)) {
			byte[] buffer = new byte[64 * 1024];
			long total = 0;
			long start = System.nanoTime();
			for (int n; (n = input.read(buffer)) != -1;) {
				total += n;
				if (total > MAX_DOWNLOAD || System.nanoTime() - start > 300_000_000_000L || Thread.currentThread().isInterrupted())
					throw new IOException("Update download exceeded budget");
				hash.update(buffer, 0, n);
				for (int i = 0; i < n; i++)
					buffer[i] ^= XOR_VALUE;
				output.write(buffer, 0, n);
			}
		}
		if (!MessageDigest.isEqual(hash.digest(), release.digest()))
			throw new IOException("Update digest mismatch");
		try (JarFile jar = new JarFile(destination.toFile())) {
			var build = new Properties();
			var entry = jar.getJarEntry("build.properties");
			if (entry == null || jar.getJarEntry("org/qortal/controller/Controller.class") == null
					|| jar.getManifest() == null || !"org.qortal.controller.Controller".equals(
							jar.getManifest().getMainAttributes().getValue("Main-Class")))
				throw new IOException("Missing Core entry point");
			try (var stream = jar.getInputStream(entry)) {
				build.load(stream);
			}
			long timestamp = LocalDateTime.parse(build.getProperty("build.timestamp"),
					DateTimeFormatter.ofPattern("yyyyMMddHHmmss")).toInstant(ZoneOffset.UTC).toEpochMilli();
			if (timestamp != release.timestamp())
				throw new IOException("Release timestamp mismatch");
		}
	}
}
