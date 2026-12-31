package org.qortal.controller;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.arbitrary.misc.Service;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.BaseTransactionData;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.group.Group;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.PaymentTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.utils.NTP;

import java.util.ArrayList;
import java.util.Map;

import static org.junit.Assert.*;

public class TransactionImporterTests extends Common {

    @Before
    public void beforeTest() throws DataException {
        Common.useDefaultSettings();
        NTP.setFixedOffset(0L);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testUnreadableTransactionDoesNotStopOthers() throws Exception {
        TransactionImporter importer = new TransactionImporter();
        Map<TransactionData, Boolean> queue = (Map<TransactionData, Boolean>)
                FieldUtils.readField(importer, "incomingTransactions", true);

        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

            TransactionData unreadable = createUnreadableTransaction(alice);
            TransactionData valid = new PaymentTransactionData(TestTransaction.generateBase(alice), alice.getAddress(), 1L);
            new PaymentTransaction(repository, valid).sign(alice);

            queue.put(unreadable, Boolean.FALSE);
            queue.put(valid, Boolean.FALSE);

            // Called in a loop by the importer's thread, which ends if anything is thrown
            MethodUtils.invokeMethod(importer, true, "validateTransactionsInQueue");

            assertFalse(queue.containsKey(unreadable));
            assertEquals(Boolean.TRUE, queue.get(valid));
        }
    }

    @Test
    public void testUnreadableTransactionHasInvalidSignature() throws DataException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount alice = Common.getTestAccount(repository, "alice");

            // Also used for the transactions in blocks from other peers
            assertFalse(Transaction.fromData(repository, createUnreadableTransaction(alice)).isSignatureValid());
        }
    }

    /** An unknown method is parsed as null, and can't be converted back to bytes to check the signature. */
    private static TransactionData createUnreadableTransaction(PrivateKeyAccount account) {
        BaseTransactionData base = new BaseTransactionData(System.currentTimeMillis(), Group.NO_GROUP,
                new byte[64], account.getPublicKey(), 1000000L, new byte[64]);
        return new ArbitraryTransactionData(base, 5, Service.ARBITRARY_DATA.value, 0, 1,
                "name", "identifier", null, null, ArbitraryTransactionData.Compression.NONE, new byte[32],
                ArbitraryTransactionData.DataType.DATA_HASH, null, new ArrayList<>());
    }

}
