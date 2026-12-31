//
// Code originally written by memorynotfound
// https://memorynotfound.com/java-7z-seven-zip-example-compress-decompress-file/
// Modified Sept 2021 by Qortal Core dev team
//

package org.qortal.utils;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZFile;
import org.apache.commons.compress.archivers.sevenz.SevenZOutputFile;
import org.qortal.gui.SplashFrame;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;

public class SevenZ {

    private SevenZ() {

    }

    public static void compress(String outputPath, File... files) throws IOException {
        try (SevenZOutputFile out = new SevenZOutputFile(new File(outputPath))){
            for (File file : files){
                addToArchiveCompression(out, file, ".");
            }
        }
    }

    /**
     * Unpacks an archive.
     *
     * @throws IOException if unpacking fails, or if the archive has a file that doesn't belong inside the destination
     */
    public static void decompress(String in, File destination) throws IOException {
        try (SevenZFile sevenZFile = new SevenZFile(new File(in))) {
            decompress(sevenZFile, destination);
        }
    }

    private static void decompress(SevenZFile sevenZFile, File destination) throws IOException {
        SevenZArchiveEntry entry;
        while ((entry = sevenZFile.getNextEntry()) != null){
            if (entry.isDirectory()){
                continue;
            }
            File curfile = newFile(destination, entry.getName());
            File parent = curfile.getParentFile();
            if (!parent.exists()) {
                parent.mkdirs();
            }
            long fileSize = entry.getSize();

            try (FileOutputStream out = new FileOutputStream(curfile)) {
                byte[] b = new byte[1024 * 1024];
                int count;
                long extracted = 0;

                while ((count = sevenZFile.read(b)) > 0) {
                    out.write(b, 0, count);
                    extracted += count;

                    int progress = (int)((double)extracted / (double)fileSize * 100);
                    SplashFrame.getInstance().updateStatus(String.format("Extracting %s... (%d%%)", curfile.getName(), progress));
                }
            }
        }
    }

    /** Returns the file for an entry, after making sure that it is inside the destination. */
    private static File newFile(File destination, String entryName) throws IOException {
        if (entryName == null) {
            throw new IOException("Archive entry has no name");
        }

        try {
            Path destinationPath = destination.toPath().toAbsolutePath().normalize();
            Path filePath = new File(destination, entryName).toPath().toAbsolutePath().normalize();
            if (filePath.startsWith(destinationPath) && !filePath.equals(destinationPath)) {
                return filePath.toFile();
            }
        } catch (InvalidPathException e) {
            // Not a valid name on this system, so handle it like the others
        }

        throw new IOException("Archive entry is outside of the target directory: " + entryName);
    }

    private static void addToArchiveCompression(SevenZOutputFile out, File file, String dir) throws IOException {
        String name = dir + File.separator + file.getName();
        if (file.isFile()){
            SevenZArchiveEntry entry = out.createArchiveEntry(file, name);
            out.putArchiveEntry(entry);

            FileInputStream in = new FileInputStream(file);
            byte[] b = new byte[8192];
            int count = 0;
            while ((count = in.read(b)) > 0) {
                out.write(b, 0, count);
            }
            out.closeArchiveEntry();

        } else if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null){
                for (File child : children){
                    addToArchiveCompression(out, child, name);
                }
            }
        } else {
            System.out.println(file.getName() + " is not supported");
        }
    }
}
