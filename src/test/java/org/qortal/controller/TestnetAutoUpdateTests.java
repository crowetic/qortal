package org.qortal.controller;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.BlockUtils;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.Transaction.TransactionType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

import static org.junit.Assert.*;

public class TestnetAutoUpdateTests extends Common {
	@Rule public TemporaryFolder temp = new TemporaryFolder();

	@Before
	public void setup() throws Exception {
		Common.useDefaultSettings();
	}

	@Test
	public void directAdminNeedsConfirmationsAndMustRemainAdmin() throws Exception {
		try (var repository = RepositoryManager.getRepository()) {
			var alice = Common.getTestAccount(repository, "alice");
			var groups = repository.getGroupRepository();
			var group = groups.fromGroupId(1);
			group.setOwner(alice.getAddress());
			groups.save(group);
			repository.saveChanges();
			var data = ByteBuffer.allocate(60).putLong(2000).array();
			var tx = new ArbitraryTransactionData(TestTransaction.generateBase(alice, 1), 5, 1, 0, data.length,
					null, null, ArbitraryTransactionData.Method.PUT, null, ArbitraryTransactionData.Compression.NONE,
					data, ArbitraryTransactionData.DataType.RAW_DATA, null, List.of());
			TransactionUtils.signAndMint(repository, tx, alice);
			assertNull(TestnetAutoUpdate.latest(repository, 1000));
			BlockUtils.mintBlocks(repository, 2);
			assertArrayEquals(tx.getSignature(), TestnetAutoUpdate.latest(repository, 1000).signature());
			assertNull(TestnetAutoUpdate.latest(repository, 2000));
			assertNull(repository.getTransactionRepository().getLatestAutoUpdateTransaction(TransactionType.ARBITRARY, 1, 1));
			groups.deleteAdmin(1, alice.getAddress());
			assertNull(TestnetAutoUpdate.latest(repository, 1000));
			repository.discardChanges();
			BlockUtils.orphanLastBlock(repository);
			assertNull(TestnetAutoUpdate.latest(repository, 1000));
		}
	}

	@Test
	public void rejectsUnsafeSources() {
		for (var url : List.of("http://example.com", "https://user@example.com", "file:///tmp/test", "https://example.com/#fragment"))
			assertThrows(IllegalArgumentException.class, () -> TestnetAutoUpdate.source(url, "abc"));
		assertEquals("https://cloud.qortal.org/path/abc", TestnetAutoUpdate.source("https://cloud.qortal.org/path/{commit}", "abc").toString());
	}

	@Test
	public void requiresExactXorDigestAndBuildTime() throws Exception {
		Manifest manifest = new Manifest();
		manifest.getMainAttributes().putValue("Manifest-Version", "1.0");
		manifest.getMainAttributes().putValue("Main-Class", "org.qortal.controller.Controller");
		var output = new ByteArrayOutputStream();
		try (var jar = new JarOutputStream(output, manifest)) {
			jar.putNextEntry(new JarEntry("org/qortal/controller/Controller.class"));
			jar.putNextEntry(new JarEntry("build.properties"));
			jar.write("build.timestamp=19700101000002\n".getBytes());
		}
		byte[] download = output.toByteArray();
		for (int i = 0; i < download.length; i++)
			download[i] ^= AutoUpdate.XOR_VALUE;
		var hash = MessageDigest.getInstance("SHA-256").digest(download);
		var path = temp.newFile().toPath();
		var release = new TestnetAutoUpdate.Release(null, 2000, "", hash);
		TestnetAutoUpdate.verify(new ByteArrayInputStream(download), path, release);
		assertArrayEquals(output.toByteArray(), java.nio.file.Files.readAllBytes(path));
		assertThrows(IOException.class, () -> TestnetAutoUpdate.verify(new ByteArrayInputStream(download), path,
				new TestnetAutoUpdate.Release(null, 3000, "", hash)));
		download[0] ^= 1;
		assertThrows(IOException.class, () -> TestnetAutoUpdate.verify(new ByteArrayInputStream(download), path, release));
	}
}
