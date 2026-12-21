package org.qortal.controller.arbitrary;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.DataException;
import org.qortal.settings.Settings;
import org.qortal.utils.Base58;
import org.qortal.utils.ListUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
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

    // File-list requests return before all chunks arrive. Share short-lived reservations across scanners.
    private static final long RESERVATION_TTL = TimeUnit.MINUTES.toNanos(15);
    private record Reservation(int bytes, long expires, Object scanId) {}
    private final Map<String, LinkedHashMap<String, Reservation>> reservations = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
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

    private synchronized Map<String, Integer> pending(String name) {
        Map<String, Integer> pending = new HashMap<>();
        var current = reservations.get(name);
        if (current != null) {
            long now = System.nanoTime();
            current.values().removeIf(r -> now - r.expires >= 0);
            current.forEach((key, value) -> pending.put(key, value.bytes));
            if (current.isEmpty())
                reservations.remove(name);
        }
        return pending;
    }

    private MirroringPlan plan(String name, List<ArbitraryTransactionData> history,
                               MirroringPolicy.Rule rule) throws DataException {
        return new MirroringPlan(history, rule, pending(name), MirroringPlan::local,
                ArbitraryDataStorageManager.getInstance()::isDataTypeAllowed, System.currentTimeMillis());
    }

    MirroringPlan budgetPlan(String name, List<ArbitraryTransactionData> history) throws DataException {
        var rule = effective(name);
        return rule.budgetBytes() == null ? null : plan(name, history, rule);
    }

    boolean stale(String name, MirroringPlan plan) {
        return plan != null && (effective(name) != plan.rule || System.nanoTime() - plan.created >= RESERVATION_TTL);
    }

    /** Recheck after selection, as a profile or another scanner may have changed the available budget. */
    synchronized boolean reserve(ArbitraryTransactionData tx, MirroringPlan plan) {
        String name = tx.getName();
        var rule = effective(name);
        if (rule.budgetBytes() == null)
            return rejection(tx) == null;
        if (plan == null || stale(name, plan) || !plan.selected(tx) || rejection(tx) != null)
            return false;

        long now = System.nanoTime();
        var current = reservations.computeIfAbsent(name, ignored -> new LinkedHashMap<>());
        // Only a different scanner could have inserted a signature outside this plan.
        if (!current.isEmpty() && current.lastEntry().getValue().scanId != plan.scanId
                && !plan.covers(current.keySet()))
            return false;
        String signature = Base58.encode(tx.getSignature());
        return current.putIfAbsent(signature, new Reservation(tx.getSize(),
                now + RESERVATION_TTL, plan.scanId)) == null;
    }

    private record Preview(String name, long revision, boolean member, boolean blocked,
                           boolean selectivePolicy, boolean storageAvailable,
                           MirroringPolicy.Rule effective, MirroringPlan.Summary estimate) {}

    public String preview(String name, List<ArbitraryTransactionData> history, String proposed)
            throws IOException, DataException {
        var policy = proposed == null ? active.policy : parse(proposed);
        var rule = policy.effective(name);
        var storage = ArbitraryDataStorageManager.getInstance();
        boolean selective = switch (Settings.getInstance().getStoragePolicy()) {
            case FOLLOWED, FOLLOWED_OR_VIEWED -> true;
            default -> false;
        };
        return JSON.writeValueAsString(new Preview(name, policy.revision(), ListUtils.isFollowingName(name),
                ListUtils.isNameBlocked(name), selective,
                storage.isStorageSpaceAvailable(ArbitraryDataStorageManager.STORAGE_FULL_THRESHOLD),
                rule, plan(name, history, rule).summary));
    }

    public String rejection(ArbitraryTransactionData tx) {
        if (tx.getMethod() != ArbitraryTransactionData.Method.PUT)
            return "unsupported update";
        if (tx.getSize() <= 0)
            return "unknown size";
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
