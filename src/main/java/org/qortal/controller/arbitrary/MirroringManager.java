package org.qortal.controller.arbitrary;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.qortal.data.transaction.ArbitraryTransactionData;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ConcurrentModificationException;
import java.util.Map;
import java.util.TreeMap;

/** Publish a complete policy only after it has been validated and atomically replaced on disk. */
public final class MirroringManager {
    private static final ObjectMapper JSON = JsonMapper.builder()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .serializationInclusion(JsonInclude.Include.NON_NULL).build();

    private record Snapshot(MirroringPolicy policy, Map<String, MirroringPolicy.Rule> effective) {
        private Snapshot(MirroringPolicy policy) {
            this(policy, new TreeMap<>(String.CASE_INSENSITIVE_ORDER));
            for (String name : policy.names().keySet())
                effective.put(name, policy.effective(name));
        }
    }

    private final Path file;
    private volatile Snapshot active;

    public MirroringManager(Path listsPath, Map<String, MirroringPolicy.Rule> legacy) throws IOException {
        file = listsPath.resolve(".mirroring").resolve("policy.json");
        active = new Snapshot(Files.notExists(file)
                ? new MirroringPolicy(1, 0L, MirroringPolicy.Rule.EMPTY, Map.of(), legacy)
                : parse(Files.readString(file)));
    }

    private static MirroringPolicy parse(String json) {
        try {
            MirroringPolicy policy = JSON.readValue(json, MirroringPolicy.class);
            if (policy == null)
                throw new IllegalArgumentException("Missing mirroring policy");
            return policy;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid mirroring policy. Check fields, services and profiles", e);
        }
    }

    public String current() throws IOException {
        return JSON.writeValueAsString(active.policy);
    }

    public String effectiveJson(String name) throws IOException {
        return JSON.writeValueAsString(effective(name));
    }

    public MirroringPolicy.Rule effective(String name) {
        Snapshot snapshot = active;
        return snapshot.effective.getOrDefault(name, snapshot.policy.defaults());
    }

    /** Skip history queries for paused names. The per-transaction check still handles concurrent edits. */
    public boolean shouldScan(String name, ArbitraryDataStorageManager.StoragePolicy policy) {
        return switch (policy) {
            case NONE, VIEWED -> false;
            case ALL -> true;
            case FOLLOWED, FOLLOWED_OR_VIEWED -> !Boolean.FALSE.equals(effective(name).enabled());
        };
    }

    public String rejection(ArbitraryTransactionData tx) {
        return effective(tx.getName()).rejection(tx.getService(), tx.getSize(), tx.getIdentifier(),
                tx.getTimestamp(), System.currentTimeMillis());
    }

    public synchronized String replace(String json) throws IOException {
        MirroringPolicy input = parse(json);
        if (!input.revision().equals(active.policy.revision()))
            throw new ConcurrentModificationException("Reload mirroring policy before saving");
        Snapshot next = new Snapshot(new MirroringPolicy(1, input.revision() + 1,
                input.defaults(), input.profiles(), input.names()));
        String body = JSON.writeValueAsString(next.policy);
        Files.createDirectories(file.getParent());
        Path temp = Files.createTempFile(file.getParent(), "policy-", ".tmp");
        try {
            Files.writeString(temp, body);
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            active = next;
        } finally {
            Files.deleteIfExists(temp);
        }
        return body;
    }
}
