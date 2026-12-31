package org.qortal.test.utils;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZOutputFile;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.qortal.utils.SevenZ;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.Assert.*;

public class SevenZTests {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private Path root;
    private Path destination;
    private Path archive;

    @Before
    public void beforeTest() throws IOException {
        this.root = this.temporaryFolder.getRoot().toPath();
        this.destination = Files.createDirectories(this.root.resolve("folder").resolve("destination"));
        this.archive = this.root.resolve("archive.7z");
    }

    @Test
    public void testCompressAndDecompress() throws IOException {
        Path source = Files.createDirectories(this.root.resolve("bootstrap").resolve("archive"));
        Files.writeString(source.resolve("1-900.dat"), "blocks");
        Files.writeString(source.resolveSibling("blockchain.script"), "script");

        SevenZ.compress(this.archive.toString(), source.getParent().toFile());
        SevenZ.decompress(this.archive.toString(), this.destination.toFile());

        assertEquals("blocks", Files.readString(this.destination.resolve("bootstrap/archive/1-900.dat")));
        assertEquals("script", Files.readString(this.destination.resolve("bootstrap/blockchain.script")));
        assertEquals(2, this.files(this.destination).size());
    }

    @Test
    public void testRelativeDestination() throws IOException {
        this.writeArchive("./bootstrap/inside.txt");
        Path relative = Path.of("").toAbsolutePath().relativize(this.destination.toAbsolutePath());
        SevenZ.decompress(this.archive.toString(), relative.toFile());
        assertTrue(Files.exists(this.destination.resolve("bootstrap/inside.txt")));
    }

    @Test
    public void testNamesInsideDestination() throws IOException {
        this.writeArchive("first.txt", "./second.txt", "bootstrap/../third.txt", "/fourth.txt", "..fifth/..sixth.txt");
        SevenZ.decompress(this.archive.toString(), this.destination.toFile());

        for (String name : new String[] {"first.txt", "second.txt", "third.txt", "fourth.txt", "..fifth/..sixth.txt"}) {
            assertTrue(name, Files.exists(this.destination.resolve(name)));
        }
        assertEquals(5, this.files(this.destination).size());
    }

    @Test
    public void testNamesOutsideDestination() throws IOException {
        for (String name : new String[] {
                "../outside.txt",
                "./../outside.txt",
                "/../outside.txt",
                "bootstrap/../../outside.txt",
                "../../outside.txt",
                "../destination-other/outside.txt",
                "..",
                ".",
        }) {
            this.writeArchive(name);
            List<Path> before = this.files(this.root);

            try {
                SevenZ.decompress(this.archive.toString(), this.destination.toFile());
                fail("Shouldn't be unpacked: " + name);
            } catch (IOException e) {
                assertTrue(name + ": " + e.getMessage(), e.getMessage().startsWith("Archive entry is outside"));
            }

            assertEquals(name, before, this.files(this.root));
        }
    }

    @Test
    public void testFilesAreClosedWhenUnpackingFails() throws IOException {
        Path openFiles = Path.of("/proc/self/fd");
        Assume.assumeTrue(Files.isDirectory(openFiles));

        // The names are at the end of an archive, so this only damages the contents
        this.writeArchive("damaged.txt");
        byte[] bytes = Files.readAllBytes(this.archive);
        for (int i = 32; i < 40; ++i) {
            bytes[i] ^= 0x55;
        }
        Files.write(this.archive, bytes);

        try {
            SevenZ.decompress(this.archive.toString(), this.destination.toFile());
            fail("Shouldn't be unpacked");
        } catch (IOException e) {
            assertTrue(Files.exists(this.destination.resolve("damaged.txt")));
        }

        try (Stream<Path> links = Files.list(openFiles)) {
            for (Path link : links.filter(Files::isSymbolicLink).collect(Collectors.toList())) {
                assertFalse(Files.readSymbolicLink(link).startsWith(this.root.toRealPath()));
            }
        }
    }

    private void writeArchive(String... names) throws IOException {
        Files.deleteIfExists(this.archive);
        try (SevenZOutputFile out = new SevenZOutputFile(this.archive.toFile())) {
            for (String name : names) {
                SevenZArchiveEntry entry = new SevenZArchiveEntry();
                entry.setName(name);
                out.putArchiveEntry(entry);
                out.write(name.getBytes(StandardCharsets.UTF_8));
                out.closeArchiveEntry();
            }
        }
    }

    private List<Path> files(Path directory) throws IOException {
        try (Stream<Path> paths = Files.walk(directory)) {
            return paths.filter(path -> !Files.isDirectory(path)).sorted().collect(Collectors.toList());
        }
    }

}
