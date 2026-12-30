package org.qortal.repository.hsqldb;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;

import static org.junit.Assert.*;

public class AtomicBackupTests {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private void assertOnlyTarget(Path target) throws IOException {
        try (var files = Files.list(target.getParent())) {
            assertEquals(1, files.count());
        }
        assertTrue(Files.exists(target));
    }

    @Test
    public void interruptedWriteLeavesOriginalIntact() throws IOException {
        Path target = Files.writeString(folder.getRoot().toPath().resolve("backup.json"), "original");
        try {
            AtomicBackup.replace(target, channel -> {
                channel.write(ByteBuffer.wrap(new byte[]{1, 2}));
                assertEquals("original", Files.readString(target));
                throw new IOException("interrupted write");
            });
            fail("Expected the write failure to reach the caller");
        } catch (IOException expected) {
            assertEquals("interrupted write", expected.getMessage());
        }
        assertEquals("original", Files.readString(target));
        assertOnlyTarget(target);
    }

    @Test
    public void failedRenameLeavesNoStagingFile() throws IOException {
        Path target = folder.newFolder("backup.json").toPath();
        Path existing = Files.writeString(target.resolve("existing"), "original");
        try {
            AtomicBackup.replace(target, new byte[]{1});
            fail("Cannot replace a nonempty directory");
        } catch (IOException expected) {
            assertEquals("original", Files.readString(existing));
        }
        assertOnlyTarget(target);
    }

    @Test
    public void replacementPublishesOnlyCompleteOwnerReadableFile() throws IOException {
        Path target = folder.getRoot().toPath().resolve("backup.json");
        AtomicBackup.replace(target, new byte[]{1, 2, 3});
        AtomicBackup.replace(target, new byte[]{4, 5});
        assertArrayEquals(new byte[]{4, 5}, Files.readAllBytes(target));
        assertOnlyTarget(target);
        if (Files.getFileStore(target).supportsFileAttributeView("posix")) {
            assertEquals(EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
                    Files.getPosixFilePermissions(target));
        }
    }
}
