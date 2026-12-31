package org.qortal.controller.arbitrary;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.ArbitraryTransactionData.Method;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.transaction.Transaction;
import org.qortal.utils.Base58;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MirroringPlanTests {
    @TempDir Path root;

    private ArbitraryTransactionData tx(int seq, int size, String id, Method method) {
        byte[] signature = new byte[64];
        signature[0] = (byte) seq;
        var base = new BaseTransactionData(100 - seq, 0, new byte[64], new byte[32], 0L,
                Transaction.ApprovalStatus.NOT_REQUIRED, null, null, signature);
        return new ArbitraryTransactionData(base, 5, Service.WEBSITE.value, 0, size, "Alice", id,
                method, null, ArbitraryTransactionData.Compression.NONE, new byte[32],
                ArbitraryTransactionData.DataType.DATA_HASH, null, List.of());
    }

    private MirroringManager manager() throws Exception {
        var manager = new MirroringManager(root, Map.of());
        manager.replace("""
                {"version":1,"revision":0,"defaults":{},"profiles":{"small":{"budgetBytes":100}},
                 "names":{"Alice":{"profile":"small"}}}
                """);
        return manager;
    }

    @Test
    void newestEligibleHeadsShareOneBudgetIncludingLocalHistory() throws Exception {
        var newest = tx(1, 60, null, Method.PUT);
        var oversized = tx(2, 21, "large", Method.PUT);
        var exactFit = tx(3, 20, "small", Method.PUT);
        var old = tx(4, 20, null, Method.PUT);
        var plan = new MirroringPlan(List.of(newest, oversized, exactFit, old),
                manager().effective("alice"), Map.of(), t -> t == old, t -> true, 100);
        assertTrue(plan.selected(newest));
        assertFalse(plan.selected(oversized));
        assertTrue(plan.selected(exactFit));
        assertEquals(20, plan.summary.localBytes());
        assertEquals(80, plan.summary.additionalBytes());
        assertEquals(0, plan.summary.remainingBytes());
        assertEquals(3, plan.summary.resources());
        assertEquals(Map.of("budget exhausted", 1), plan.summary.skipped());
    }

    @Test
    void unsupportedUpdateNeverFallsBackToOldPut() throws Exception {
        var patch = tx(1, 10, "site", Method.PATCH);
        var old = tx(2, 50, "site", Method.PUT);
        var current = tx(3, 100, "local", Method.PUT);
        var plan = new MirroringPlan(List.of(patch, old, current), manager().effective("alice"),
                Map.of(Base58.encode(current.getSignature()), 100L), t -> t == current, t -> true, 100);
        assertEquals(1, plan.summary.localResources());
        assertEquals(0, plan.summary.pendingBytes());
        assertEquals(0, plan.summary.selectedResources());
        assertEquals(Map.of("unsupported update", 1), plan.summary.skipped());
    }

    @Test
    void competingScansAndStaleRulesCannotSpendTheSameBytes() throws Exception {
        var manager = manager();
        var rule = manager.effective("alice");
        var first = tx(1, 80, "site", Method.PUT);
        var other = tx(2, 50, "other", Method.PUT);
        var small = tx(3, 10, "small", Method.PUT);
        var a = new MirroringPlan(List.of(first, small), rule, Map.of(), t -> false, t -> true, 100);
        var b = new MirroringPlan(List.of(other), rule, Map.of(), t -> false, t -> true, 100);
        assertTrue(manager.reserve(first, a));
        assertFalse(manager.reserve(first, a));
        assertFalse(manager.reserve(other, b));
        assertFalse(manager.reserve(other, null));
        manager.replace(manager.current().replace("100", "20"));
        assertTrue(manager.stale("alice", a));
        assertFalse(manager.reserve(small, a));
        var next = new MirroringPlan(List.of(other), manager.effective("alice"),
                Map.of(Base58.encode(first.getSignature()), 80L), t -> false, t -> true, 100);
        assertEquals(80, next.summary.pendingBytes());
        assertEquals(0, next.summary.additionalBytes());
    }
}
