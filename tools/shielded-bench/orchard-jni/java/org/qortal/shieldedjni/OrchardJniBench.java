package org.qortal.shieldedjni;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Phase 1 benchmark harness for the minimal JNI/native boundary.
 *
 * <p>Measures the in-Java-process cost of parsing and verifying an Orchard bundle through a JNI
 * shim, plus JVM resident-set behaviour during sustained verification. The shim is
 * benchmark-only and is not part of Qortal Core.
 */
public class OrchardJniBench {
    private static native boolean nativeParseAndVerify(byte[] payload);
    private static native int nativeParseOnly(byte[] payload);
    private static native long nativeProofVerifyOnly(byte[] payload, int reps);
    private static native byte[] nativeMakeTestBundle();
    private static native String nativeVersion();
    private static native byte[] nativeBundleCommitment(byte[] payload);

    private static final class Rss {
        long kB;

        Rss() {
            try {
                for (String line : Files.readAllLines(new File("/proc/self/status").toPath())) {
                    if (line.startsWith("VmRSS:")) {
                        String[] parts = line.trim().split("\\s+");
                        kB = Long.parseLong(parts[1]);
                        return;
                    }
                }
            } catch (IOException ignored) {
                // Non-Linux: leave 0.
            }
        }
    }

    private static String jsonEscape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String q(String s) {
        return "\"" + jsonEscape(s) + "\"";
    }

    private static String ms(double seconds) {
        return String.format(Locale.ROOT, "%.4f", seconds * 1000.0);
    }

    private static String s(double seconds) {
        return String.format(Locale.ROOT, "%.6f", seconds);
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("usage: OrchardJniBench <absolute path to libqortal_shielded_jni.so> [output-json] [fixture-dir]");
            System.exit(2);
        }
        File lib = new File(args[0]).getAbsoluteFile();
        System.load(lib.getAbsolutePath());

        String outputPath = args.length >= 2 ? args[1] : "jni-bench.json";
        String fixtureDir = args.length >= 3 ? args[2] : null;

        StringBuilder out = new StringBuilder();
        out.append("{\n");

        Rss rss0 = new Rss();
        out.append("  \"host\": {\n");
        out.append("    \"os\": ").append(q(System.getProperty("os.name"))).append(",\n");
        out.append("    \"os_arch\": ").append(q(System.getProperty("os.arch"))).append(",\n");
        out.append("    \"java_version\": ").append(q(System.getProperty("java.version"))).append(",\n");
        out.append("    \"java_vendor\": ").append(q(System.getProperty("java.vendor"))).append(",\n");
        out.append("    \"jvm_name\": ").append(q(System.getProperty("java.vm.name"))).append(",\n");
        out.append("    \"available_processors\": ").append(Runtime.getRuntime().availableProcessors()).append(",\n");
        out.append("    \"max_heap_bytes\": ").append(Runtime.getRuntime().maxMemory()).append(",\n");
        out.append("    \"native_library\": ").append(q(lib.getName())).append(",\n");
        out.append("    \"native_library_bytes\": ").append(lib.length()).append(",\n");
        out.append("    \"native_library_version\": ").append(q(nativeVersion())).append(",\n");
        out.append("    \"rss_before_load_kB\": ").append(rss0.kB).append("\n");
        out.append("  },\n");

        // Build a valid 2-action shielding bundle through the shim. This includes proving-key
        // derivation and proof creation, so it is a one-off setup cost.
        long t0 = System.nanoTime();
        byte[] payload = nativeMakeTestBundle();
        double makeBundleSeconds = (System.nanoTime() - t0) / 1_000_000_000.0;
        if (payload == null || payload.length < 44) {
            throw new IllegalStateException("nativeMakeTestBundle returned no payload");
        }
        Rss rssAfterBundle = new Rss();

        if (fixtureDir != null) {
            File dir = new File(fixtureDir);
            if (!dir.isDirectory() && !dir.mkdirs()) {
                throw new IllegalStateException("could not create fixture dir " + fixtureDir);
            }
            byte[] commitment = nativeBundleCommitment(payload);
            if (commitment == null || commitment.length != 32) {
                throw new IllegalStateException("nativeBundleCommitment returned no sighash");
            }
            Files.write(new File(dir, "test-bundle-payload.hex").toPath(),
                    (toHex(payload) + "\n").getBytes(StandardCharsets.UTF_8));
            Files.write(new File(dir, "test-bundle-sighash.hex").toPath(),
                    (toHex(commitment) + "\n").getBytes(StandardCharsets.UTF_8));
        }

        out.append("  \"test_bundle\": {\n");
        out.append("    \"payload_bytes\": ").append(payload.length).append(",\n");
        out.append("    \"make_bundle_secs\": ").append(s(makeBundleSeconds)).append(",\n");
        out.append("    \"rss_after_bundle_kB\": ").append(rssAfterBundle.kB).append("\n");
        out.append("  },\n");

        // Parse-only (JNI + envelope parse + Action reconstruction).
        int actions = nativeParseOnly(payload);
        int parseReps = 2000;
        long tParseStart = System.nanoTime();
        int lastActions = 0;
        for (int i = 0; i < parseReps; i++) {
            lastActions = nativeParseOnly(payload);
        }
        double parseTotalSeconds = (System.nanoTime() - tParseStart) / 1_000_000_000.0;

        out.append("  \"parse\": {\n");
        out.append("    \"expected_actions\": ").append(actions).append(",\n");
        out.append("    \"last_actions\": ").append(lastActions).append(",\n");
        out.append("    \"reps\": ").append(parseReps).append(",\n");
        out.append("    \"total_secs\": ").append(s(parseTotalSeconds)).append(",\n");
        out.append("    \"mean_ms\": ").append(ms(parseTotalSeconds / parseReps)).append("\n");
        out.append("  },\n");

        // Full parse + proof + RedPallas verification.
        boolean valid = nativeParseAndVerify(payload);
        int fullReps = 50;
        long tFullStart = System.nanoTime();
        int trueCount = 0;
        for (int i = 0; i < fullReps; i++) {
            if (nativeParseAndVerify(payload)) {
                trueCount++;
            }
        }
        double fullTotalSeconds = (System.nanoTime() - tFullStart) / 1_000_000_000.0;

        out.append("  \"parse_and_verify\": {\n");
        out.append("    \"valid\": ").append(valid).append(",\n");
        out.append("    \"true_count\": ").append(trueCount).append(",\n");
        out.append("    \"reps\": ").append(fullReps).append(",\n");
        out.append("    \"total_secs\": ").append(s(fullTotalSeconds)).append(",\n");
        out.append("    \"mean_ms\": ").append(ms(fullTotalSeconds / fullReps)).append("\n");
        out.append("  },\n");

        // Proof-only verification, warm (verifying key is built once before the timed loop).
        int proofReps = 100;
        long proofNanos = nativeProofVerifyOnly(payload, proofReps);
        double proofMeanMs = proofNanos / 1_000_000.0 / proofReps;

        // Sustained proof verification: 1000 proofs.
        int sustainedProofReps = 1000;
        long sustainedProofNanos = nativeProofVerifyOnly(payload, sustainedProofReps);
        double sustainedProofTotalMs = sustainedProofNanos / 1_000_000.0;
        Rss rssAfterProofs = new Rss();

        out.append("  \"proof_verify_only\": {\n");
        out.append("    \"warm_reps\": ").append(proofReps).append(",\n");
        out.append("    \"warm_mean_ms\": ").append(String.format(Locale.ROOT, "%.4f", proofMeanMs)).append(",\n");
        out.append("    \"sustained_reps\": ").append(sustainedProofReps).append(",\n");
        out.append("    \"sustained_total_ms\": ").append(String.format(Locale.ROOT, "%.4f", sustainedProofTotalMs)).append(",\n");
        out.append("    \"sustained_mean_ms\": ").append(String.format(Locale.ROOT, "%.4f", sustainedProofTotalMs / sustainedProofReps)).append(",\n");
        out.append("    \"rss_after_sustained_kB\": ").append(rssAfterProofs.kB).append("\n");
        out.append("  },\n");

        // Sustained full path (parse + proof + RedPallas): 500 reps.
        int sustainedFullReps = 500;
        Rss rssBeforeFull = new Rss();
        long tSustainedFull = System.nanoTime();
        int sustainedTrue = 0;
        for (int i = 0; i < sustainedFullReps; i++) {
            if (nativeParseAndVerify(payload)) {
                sustainedTrue++;
            }
        }
        double sustainedFullSeconds = (System.nanoTime() - tSustainedFull) / 1_000_000_000.0;
        Rss rssAfterFull = new Rss();

        out.append("  \"sustained_full_path\": {\n");
        out.append("    \"reps\": ").append(sustainedFullReps).append(",\n");
        out.append("    \"true_count\": ").append(sustainedTrue).append(",\n");
        out.append("    \"total_secs\": ").append(s(sustainedFullSeconds)).append(",\n");
        out.append("    \"mean_ms\": ").append(ms(sustainedFullSeconds / sustainedFullReps)).append(",\n");
        out.append("    \"rss_before_kB\": ").append(rssBeforeFull.kB).append(",\n");
        out.append("    \"rss_after_kB\": ").append(rssAfterFull.kB).append(",\n");
        out.append("    \"rss_delta_kB\": ").append(rssAfterFull.kB - rssBeforeFull.kB).append("\n");
        out.append("  },\n");

        // Invalid payloads: malformed, wrong version, wrong bundle version, truncated, tampered
        // proof byte, tampered binding signature byte, tampered spend-auth signature byte, and
        // an invalid action count.
        List<String> names = new ArrayList<>();
        List<byte[]> cases = new ArrayList<>();

        byte[] badVersion = payload.clone();
        badVersion[0] = 9;
        names.add("wrong_payload_version");
        cases.add(badVersion);

        byte[] badBundleVersion = payload.clone();
        badBundleVersion[1] = 9;
        names.add("wrong_bundle_version");
        cases.add(badBundleVersion);

        byte[] badCount = payload.clone();
        badCount[2] = 0;
        names.add("zero_action_count");
        cases.add(badCount);

        byte[] truncated = Arrays.copyOf(payload, 100);
        names.add("truncated_payload");
        cases.add(truncated);

        byte[] flippedProof = payload.clone();
        flippedProof[flippedProof.length - 1] ^= 0x01;
        names.add("tampered_proof_last_byte");
        cases.add(flippedProof);

        // Layout: header 44 + 2*820 actions + 2*64 spend-auth + 64 binding + 4 proof_len, then
        // proof bytes. Flip the last binding signature byte.
        int bindingIndex = 44 + 2 * 820 + 2 * 64 + 63;
        byte[] flippedBinding = payload.clone();
        flippedBinding[bindingIndex] ^= 0x01;
        names.add("tampered_binding_signature");
        cases.add(flippedBinding);

        int spendAuthIndex = 44 + 2 * 820 + 63;
        byte[] flippedSpendAuth = payload.clone();
        flippedSpendAuth[spendAuthIndex] ^= 0x01;
        names.add("tampered_spend_auth_signature");
        cases.add(flippedSpendAuth);

        Rss rssBeforeInvalid = new Rss();
        out.append("  \"invalid_payloads\": [\n");
        for (int i = 0; i < cases.size(); i++) {
            byte[] c = cases.get(i);
            boolean accepted = nativeParseAndVerify(c);
            int parsed = nativeParseOnly(c);
            int reps = 20;
            long start = System.nanoTime();
            int acceptedCount = 0;
            for (int r = 0; r < reps; r++) {
                if (nativeParseAndVerify(c)) {
                    acceptedCount++;
                }
            }
            double totalSeconds = (System.nanoTime() - start) / 1_000_000_000.0;
            out.append("    {\n");
            out.append("      \"case\": ").append(q(names.get(i))).append(",\n");
            out.append("      \"accepted\": ").append(accepted).append(",\n");
            out.append("      \"accepted_count\": ").append(acceptedCount).append(",\n");
            out.append("      \"parse_only_actions\": ").append(parsed).append(",\n");
            out.append("      \"reps\": ").append(reps).append(",\n");
            out.append("      \"mean_ms\": ").append(ms(totalSeconds / reps)).append("\n");
            out.append("    }").append(i == cases.size() - 1 ? "\n" : ",\n");
        }
        out.append("  ],\n");

        // JNI call overhead: trivial native call (nativeVersion) and a no-work return path
        // (nativeProofVerifyOnly with a malformed payload returns quickly with -2).
        byte[] empty = new byte[0];
        int overheadReps = 200000;
        long tOver = System.nanoTime();
        String ver = null;
        for (int i = 0; i < overheadReps; i++) {
            ver = nativeVersion();
        }
        double versionCallSeconds = (System.nanoTime() - tOver) / 1_000_000_000.0;

        int errorReps = 200000;
        long tErr = System.nanoTime();
        long errCode = 0;
        for (int i = 0; i < errorReps; i++) {
            errCode = nativeProofVerifyOnly(empty, 1);
        }
        double errorCallSeconds = (System.nanoTime() - tErr) / 1_000_000_000.0;

        out.append("  \"jni_overhead\": {\n");
        out.append("    \"native_version_reps\": ").append(overheadReps).append(",\n");
        out.append("    \"native_version_total_secs\": ").append(s(versionCallSeconds)).append(",\n");
        out.append("    \"native_version_mean_us\": ").append(String.format(Locale.ROOT, "%.4f", versionCallSeconds * 1_000_000.0 / overheadReps)).append(",\n");
        out.append("    \"native_version_last\": ").append(q(ver == null ? "" : ver)).append(",\n");
        out.append("    \"error_path_reps\": ").append(errorReps).append(",\n");
        out.append("    \"error_path_total_secs\": ").append(s(errorCallSeconds)).append(",\n");
        out.append("    \"error_path_mean_us\": ").append(String.format(Locale.ROOT, "%.4f", errorCallSeconds * 1_000_000.0 / errorReps)).append(",\n");
        out.append("    \"error_path_last_code\": ").append(errCode).append("\n");
        out.append("  },\n");

        // End-state memory.
        Rss rssEnd = new Rss();
        out.append("  \"memory\": {\n");
        out.append("    \"rss_before_load_kB\": ").append(rss0.kB).append(",\n");
        out.append("    \"rss_after_bundle_kB\": ").append(rssAfterBundle.kB).append(",\n");
        out.append("    \"rss_after_proofs_kB\": ").append(rssAfterProofs.kB).append(",\n");
        out.append("    \"rss_after_full_kB\": ").append(rssAfterFull.kB).append(",\n");
        out.append("    \"rss_before_invalid_kB\": ").append(rssBeforeInvalid.kB).append(",\n");
        out.append("    \"rss_end_kB\": ").append(rssEnd.kB).append(",\n");
        out.append("    \"delta_after_full_to_end_kB\": ").append(rssEnd.kB - rssAfterFull.kB).append("\n");
        out.append("  }\n");

        out.append("}\n");

        Files.write(new File(outputPath).toPath(), out.toString().getBytes(StandardCharsets.UTF_8));
        System.out.print(out);
    }
}
