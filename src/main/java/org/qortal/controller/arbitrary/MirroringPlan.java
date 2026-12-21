package org.qortal.controller.arbitrary;

import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.DataException;
import org.qortal.utils.Base58;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** One newest-first pass over resource heads after accounting for all complete local payloads. */
final class MirroringPlan {
    record Summary(int resources, int localResources, long localBytes, long pendingBytes,
                   int selectedResources, long additionalBytes, Long budgetBytes,
                   Long remainingBytes, Map<String, Integer> skipped) {}

    private record Resource(Service service, String identifier) {}

    @FunctionalInterface
    interface LocalCheck {
        boolean present(ArbitraryTransactionData tx) throws DataException;
    }

    final long created = System.nanoTime();
    final Object scanId = new Object();
    final MirroringPolicy.Rule rule;
    final Summary summary;
    private final Set<String> selected = new HashSet<>();
    private final Set<String> accounted = new HashSet<>();

    static boolean local(ArbitraryTransactionData tx) throws DataException {
        ArbitraryDataFile file = ArbitraryDataFile.fromHash(tx.getData(), tx.getSignature());
        if (file == null)
            throw new DataException("Missing mirroring payload hash");
        if (file.exists())
            return true;
        file.setMetadataHash(tx.getMetadataHash());
        return file.allChunksExist();
    }

    MirroringPlan(List<ArbitraryTransactionData> history, MirroringPolicy.Rule rule,
                  Map<String, Integer> pending, LocalCheck local, Predicate<ArbitraryTransactionData> allowed,
                  long now) throws DataException {
        this.rule = rule;
        long localBytes = 0;
        boolean unknownLocalSize = false;
        for (var tx : history) {
            if (tx.getDataType() != ArbitraryTransactionData.DataType.DATA_HASH || !local.present(tx))
                continue;
            if (accounted.add(Base58.encode(tx.getSignature()))) {
                if (tx.getSize() <= 0)
                    unknownLocalSize = true;
                else
                    localBytes += tx.getSize();
            }
        }

        long reserved = 0;
        for (var entry : pending.entrySet())
            if (!accounted.contains(entry.getKey()))
                reserved += entry.getValue();

        Long budget = rule.budgetBytes();
        long available = budget == null ? Long.MAX_VALUE
                : unknownLocalSize ? 0 : Math.max(0, budget - localBytes - reserved);
        long additional = 0;
        int localResources = 0;
        Set<Resource> seen = new HashSet<>();
        Map<String, Integer> skipped = new HashMap<>();
        for (var tx : history) {
            String id = tx.getIdentifier();
            if (!seen.add(new Resource(tx.getService(), id)))
                continue;
            String signature = Base58.encode(tx.getSignature());
            String reason;
            // ArbitraryDataBuilder currently accepts a single PUT. Never fall back to an older version.
            if (tx.getMethod() != ArbitraryTransactionData.Method.PUT)
                reason = "unsupported update";
            else if (tx.getDataType() != ArbitraryTransactionData.DataType.DATA_HASH)
                reason = "on chain";
            else if (accounted.contains(signature)) {
                localResources++;
                continue;
            } else if (pending.containsKey(signature))
                reason = "pending";
            else if (tx.getService() == null || !allowed.test(tx))
                reason = "data type disabled";
            else if (tx.getSize() <= 0)
                reason = "unknown size";
            else {
                reason = rule.rejection(tx.getService(), tx.getSize(), id, tx.getTimestamp(), now);
                if (reason == null && tx.getSize() > available - additional)
                    reason = unknownLocalSize ? "unknown local size" : "budget exhausted";
            }
            if (reason != null) {
                skipped.merge(reason, 1, Integer::sum);
            } else {
                selected.add(signature);
                additional += tx.getSize();
            }
        }
        accounted.addAll(pending.keySet());
        accounted.addAll(selected);
        summary = new Summary(seen.size(), localResources, localBytes, reserved, selected.size(),
                additional, budget, budget == null ? null : available - additional, Map.copyOf(skipped));
    }

    boolean selected(ArbitraryTransactionData tx) {
        return selected.contains(Base58.encode(tx.getSignature()));
    }

    boolean covers(Set<String> reservations) {
        return accounted.containsAll(reservations);
    }
}
