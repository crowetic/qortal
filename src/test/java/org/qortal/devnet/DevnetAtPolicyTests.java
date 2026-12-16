package org.qortal.devnet;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;

import static org.junit.Assert.*;

public class DevnetAtPolicyTests {
    @Test
    public void optionalPolicyOnlyDefersTheCodeHashGateOnGeneratedTestChains() throws Exception {
        boolean added = java.security.Security.addProvider(new BouncyCastleProvider()) != -1;
        try {
            checkPolicy();
        } finally {
            if (added)
                java.security.Security.removeProvider(BouncyCastleProvider.PROVIDER_NAME);
        }
    }

    @SuppressWarnings("unchecked")
    private void checkPolicy() throws Exception {
        var standard = DevnetGenerator.parse(new String[]{"--out", "unused"});
        var open = DevnetGenerator.parse(new String[]{"--open-at-deployment", "--out", "unused"});
        assertEquals(Path.of("unused"), open.out);
        var minters = List.of(new PrivateKeyAccount(null, new byte[32]));
        Map<String, Object> keys = Map.of("minter1", Map.of("rewardSharePublicKey", "fixture"));
        var normal = DevnetGenerator.chain(standard, minters, Map.of(), keys);
        var alternate = DevnetGenerator.chain(open, minters, Map.of(), keys);
        assertEquals(Boolean.TRUE, alternate.get("isTestChain"));
        var expected = new HashMap<>((Map<String, Object>) normal.get("featureTriggers"));
        assertEquals(0, ((Number) expected.get("atValidateHeight")).intValue());
        expected.put("atValidateHeight", Integer.MAX_VALUE);
        assertEquals(expected, alternate.get("featureTriggers"));
        assertEquals(normal.get("ciyamAtSettings"), alternate.get("ciyamAtSettings"));
    }
}
