package org.qortal.controller;

import com.google.common.hash.HashCode;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.qortal.crypto.Crypto;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

import static org.junit.Assert.*;

public class DockerUpdateTests {
	@Rule
	public TemporaryFolder temp = new TemporaryFolder();

	private static byte[] fixture(int version) throws IOException {
		Manifest manifest = new Manifest();
		manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
		manifest.getMainAttributes().put(Attributes.Name.MAIN_CLASS, Controller.class.getName());
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		try (JarOutputStream jar = new JarOutputStream(bytes, manifest)) {
			jar.putNextEntry(new JarEntry("org/qortal/controller/Controller.class"));
			jar.write(version); // Inert fixture, never executed.
			jar.closeEntry();
			if (version > 0) {
				jar.putNextEntry(new JarEntry("org/qortal/controller/DockerUpdate.class"));
				jar.closeEntry();
			}
		}
		return bytes.toByteArray();
	}

	private static byte[] encoded(byte[] data) {
		byte[] copy = data.clone();
		for (int i = 0; i < copy.length; ++i)
			copy[i] ^= AutoUpdate.XOR_VALUE;
		return copy;
	}

	private static void stage(Path dir, byte[] jar) throws IOException {
		Path download = dir.resolve(AutoUpdate.NEW_JAR_FILENAME);
		byte[] stream = encoded(jar);
		byte[] hash = AutoUpdate.downloadVerifiedJar(new ByteArrayInputStream(stream), download, Crypto.digest(stream), true);
		DockerUpdate.stage(dir, download, hash);
	}

	@Test
	public void successiveUpdatesAlternateWithoutChangingTheRunningJar() throws Exception {
		Path dir = temp.getRoot().toPath();
		byte[] previous = null;
		for (int version = 1; version <= 3; ++version) {
			byte[] bytes = fixture(version);
			String slot = version == 2 ? "b" : "a";
			stage(dir, bytes);
			assertEquals(slot + " " + HashCode.fromBytes(Crypto.digest(bytes)) + "\n", Files.readString(dir.resolve("current")));
			assertArrayEquals(bytes, Files.readAllBytes(dir.resolve(slot + ".jar")));
			if (previous != null)
				assertArrayEquals(previous, Files.readAllBytes(dir.resolve(version == 2 ? "a.jar" : "b.jar")));
			previous = bytes;
		}
	}

	@Test
	public void failedMarkerWriteKeepsPreviousSelection() throws Exception {
		Path dir = temp.getRoot().toPath();
		byte[] first = fixture(1);
		stage(dir, first);
		String original = Files.readString(dir.resolve("current"));
		Files.createDirectory(dir.resolve("current.tmp"));
		try {
			stage(dir, fixture(2));
			fail("Expected marker write to fail");
		} catch (IOException expected) {
			assertTrue(Files.isRegularFile(dir.resolve("b.jar")));
			assertEquals(original, Files.readString(dir.resolve("current")));
			assertArrayEquals(first, Files.readAllBytes(dir.resolve("a.jar")));
		}
	}

	@Test
	public void bothLaunchModesRejectIncompleteDownloads() throws Exception {
		Path dir = temp.getRoot().toPath();
		byte[] stream = encoded(fixture(1));
		for (boolean docker : new boolean[]{true, false}) {
			try {
				AutoUpdate.downloadVerifiedJar(new ByteArrayInputStream(stream, 0, stream.length - 1),
						dir.resolve("download"), Crypto.digest(stream), docker);
				fail("Expected the published digest check to fail");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("SHA-256"));
			}
			assertFalse(Files.exists(dir.resolve("current")));
		}
	}

	@Test
	public void rejectChangedOrNonExecutableDownload() throws Exception {
		Path dir = temp.getRoot().toPath();
		Path file = Files.write(dir.resolve("download"), fixture(1));
		try {
			DockerUpdate.stage(dir, file, Crypto.digest(fixture(2)));
			fail("Expected decoded digest check to fail");
		} catch (IOException expected) {
			assertFalse(Files.exists(dir.resolve("current")));
		}
		Files.writeString(file, "not a JAR");
		try {
			DockerUpdate.stage(dir, file, Crypto.digest(file.toFile()));
			fail("Expected archive check to fail");
		} catch (IOException expected) {
			assertFalse(Files.exists(dir.resolve("current")));
		}
	}

	@Test
	public void legacyCoreCannotReplaceTheDockerUpdater() throws Exception {
		Path dir = temp.getRoot().toPath();
		stage(dir, fixture(1));
		String previous = Files.readString(dir.resolve("current"));
		try {
			stage(dir, fixture(0));
			fail("Expected legacy updater to be declined");
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("Docker restart support"));
		}
		assertEquals(previous, Files.readString(dir.resolve("current")));
	}

	@Test
	public void desktopDownloadKeepsOriginalJarFormat() throws Exception {
		Path file = temp.getRoot().toPath().resolve(AutoUpdate.NEW_JAR_FILENAME);
		byte[] jar = fixture(1);
		byte[] input = encoded(jar);
		assertNull(AutoUpdate.downloadVerifiedJar(new ByteArrayInputStream(input), file, Crypto.digest(input), false));
		assertArrayEquals(jar, Files.readAllBytes(file));
	}
}
