package org.qortal.controller;

import com.google.common.hash.HashCode;

import org.qortal.crypto.Crypto;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.jar.Attributes;
import java.util.jar.JarFile;

/** Keep the running JAR untouched until Docker starts the next process. */
final class DockerUpdate {
	private DockerUpdate() {}

	static void stage(Path directory, Path download, byte[] jarHash) throws IOException {
		if (!Arrays.equals(jarHash, Crypto.digest(download.toFile())))
			throw new IOException("Downloaded JAR changed before staging");
		try (JarFile jar = new JarFile(download.toFile())) {
			String main = Controller.class.getName();
			if (jar.getManifest() == null || !main.equals(jar.getManifest().getMainAttributes().getValue(Attributes.Name.MAIN_CLASS))
					|| jar.getJarEntry(main.replace('.', '/') + ".class") == null)
				throw new IOException("Expected an executable Qortal Core JAR");
			// A legacy updater would restart a child JVM instead of handing control back to Docker.
			if (jar.getJarEntry(DockerUpdate.class.getName().replace('.', '/') + ".class") == null)
				throw new IOException("Core update lacks Docker restart support. Upgrade the container image instead.");
		}

		Path current = directory.resolve("current");
		String slot = "a";
		if (Files.exists(current)) {
			String previous = Files.readString(current);
			if (!previous.matches("[ab] [0-9a-f]{64}\\n"))
				throw new IOException("Invalid Docker update marker");
			slot = previous.startsWith("a ") ? "b" : "a";
		}

		// Both renames are local to the same filesystem. Only the marker selects an active JAR.
		Files.move(download, directory.resolve(slot + ".jar"), StandardCopyOption.ATOMIC_MOVE,
				StandardCopyOption.REPLACE_EXISTING);
		Path next = directory.resolve("current.tmp");
		Files.writeString(next, slot + " " + HashCode.fromBytes(jarHash) + "\n");
		Files.move(next, current, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
	}
}
