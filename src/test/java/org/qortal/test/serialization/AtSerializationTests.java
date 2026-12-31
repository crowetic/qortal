package org.qortal.test.serialization;

import com.google.common.hash.HashCode;
import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.block.BlockChain;
import org.qortal.crypto.Crypto;
import org.qortal.data.transaction.ATTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.transaction.AtTestTransaction;
import org.qortal.transaction.AtTransaction;
import org.qortal.transaction.Transaction;
import org.qortal.transform.Transformer;
import org.qortal.transform.TransformationException;
import org.qortal.transform.transaction.TransactionTransformer;
import org.qortal.utils.Base58;

import java.util.Arrays;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

public class AtSerializationTests extends Common {

    @Before
    public void beforeTest() throws DataException {
        Common.useDefaultSettings();
    }

    @After
    public void afterTest() throws DataException {
        Common.orphanCheck();
    }


    @Test
    public void testPaymentTypeAtSerialization() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {

            // Build PAYMENT-type AT transaction
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.paymentType(repository, signingAccount, true);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            final int claimedLength = TransactionTransformer.getDataLength(transactionData);
            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
            assertEquals("Serialized PAYMENT-type AT transaction length differs from declared length", claimedLength, serializedTransaction.length);

            TransactionData deserializedTransactionData = TransactionTransformer.fromBytes(serializedTransaction);
            // Re-sign
            Transaction deserializedTransaction = Transaction.fromData(repository, deserializedTransactionData);
            deserializedTransaction.sign(signingAccount);
            assertEquals("Deserialized PAYMENT-type AT transaction signature differs", Base58.encode(transactionData.getSignature()), Base58.encode(deserializedTransactionData.getSignature()));

            // Re-serialize to check new length and bytes
            final int reclaimedLength = TransactionTransformer.getDataLength(deserializedTransactionData);
            assertEquals("Reserialized PAYMENT-type AT transaction declared length differs", claimedLength, reclaimedLength);

            byte[] reserializedTransaction = TransactionTransformer.toBytes(deserializedTransactionData);
            assertEquals("Reserialized PAYMENT-type AT transaction bytes differ", HashCode.fromBytes(serializedTransaction).toString(), HashCode.fromBytes(reserializedTransaction).toString());
        }
    }

    @Test
    public void testMessageTypeAtSerialization() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {

            // Build MESSAGE-type AT transaction
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.messageType(repository, signingAccount, true);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            // MESSAGE-type AT transactions are only fully supported since transaction V6
            assertEquals(6, Transaction.getVersionByTimestamp(transactionData.getTimestamp()));

            final int claimedLength = TransactionTransformer.getDataLength(transactionData);
            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
            assertEquals("Serialized MESSAGE-type AT transaction length differs from declared length", claimedLength, serializedTransaction.length);

            TransactionData deserializedTransactionData = TransactionTransformer.fromBytes(serializedTransaction);
            // Re-sign
            Transaction deserializedTransaction = Transaction.fromData(repository, deserializedTransactionData);
            deserializedTransaction.sign(signingAccount);
            assertEquals("Deserialized MESSAGE-type AT transaction signature differs", Base58.encode(transactionData.getSignature()), Base58.encode(deserializedTransactionData.getSignature()));

            // Re-serialize to check new length and bytes
            final int reclaimedLength = TransactionTransformer.getDataLength(deserializedTransactionData);
            assertEquals("Reserialized MESSAGE-type AT transaction declared length differs", claimedLength, reclaimedLength);

            byte[] reserializedTransaction = TransactionTransformer.toBytes(deserializedTransactionData);
            assertEquals("Reserialized MESSAGE-type AT transaction bytes differ", HashCode.fromBytes(serializedTransaction).toString(), HashCode.fromBytes(reserializedTransaction).toString());
        }
    }

    @Test
    public void testEmptyMessageTypeAtSerialization() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.messageType(repository, signingAccount, true, new byte[0]);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            final int claimedLength = TransactionTransformer.getDataLength(transactionData);
            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
            assertEquals("Serialized empty MESSAGE-type AT transaction length differs from declared length", claimedLength, serializedTransaction.length);

            ATTransactionData deserializedTransactionData = (ATTransactionData) TransactionTransformer.fromBytes(serializedTransaction);
            Transaction deserializedTransaction = Transaction.fromData(repository, deserializedTransactionData);
            deserializedTransaction.sign(signingAccount);
            assertArrayEquals("Deserialized empty MESSAGE-type AT transaction message differs", new byte[0], deserializedTransactionData.getMessage());

            final int reclaimedLength = TransactionTransformer.getDataLength(deserializedTransactionData);
            assertEquals("Reserialized empty MESSAGE-type AT transaction declared length differs", claimedLength, reclaimedLength);

            byte[] reserializedTransaction = TransactionTransformer.toBytes(deserializedTransactionData);
            assertEquals("Reserialized empty MESSAGE-type AT transaction bytes differ", HashCode.fromBytes(serializedTransaction).toString(), HashCode.fromBytes(reserializedTransaction).toString());
        }
    }

    @Test
    public void testMaximumMessageTypeAtSerialization() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            byte[] message = new byte[AtTransaction.MAX_DATA_SIZE];
            new Random().nextBytes(message);

            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.messageType(repository, signingAccount, true, message);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            final int claimedLength = TransactionTransformer.getDataLength(transactionData);
            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
            assertEquals("Serialized maximum-size MESSAGE-type AT transaction length differs from declared length", claimedLength, serializedTransaction.length);

            ATTransactionData deserializedTransactionData = (ATTransactionData) TransactionTransformer.fromBytes(serializedTransaction);
            Transaction deserializedTransaction = Transaction.fromData(repository, deserializedTransactionData);
            deserializedTransaction.sign(signingAccount);
            assertArrayEquals("Deserialized maximum-size MESSAGE-type AT transaction message differs", message, deserializedTransactionData.getMessage());

            final int reclaimedLength = TransactionTransformer.getDataLength(deserializedTransactionData);
            assertEquals("Reserialized maximum-size MESSAGE-type AT transaction declared length differs", claimedLength, reclaimedLength);

            byte[] reserializedTransaction = TransactionTransformer.toBytes(deserializedTransactionData);
            assertEquals("Reserialized maximum-size MESSAGE-type AT transaction bytes differ", HashCode.fromBytes(serializedTransaction).toString(), HashCode.fromBytes(reserializedTransaction).toString());
        }
    }

    @Test
    public void testMessageTypeAtSerializationRejectsDeclaredLengthOverrun() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.messageType(repository, signingAccount, true, new byte[0]);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
            byte[] mutatedTransaction = serializedTransaction.clone();

            int messageLengthOffset = Transformer.INT_LENGTH
                    + Transformer.LONG_LENGTH
                    + Transformer.SIGNATURE_LENGTH
                    + Transformer.ADDRESS_LENGTH
                    + Transformer.ADDRESS_LENGTH
                    + Transformer.INT_LENGTH;

            System.arraycopy(Ints.toByteArray(serializedTransaction.length + 1), 0, mutatedTransaction, messageLengthOffset, Transformer.INT_LENGTH);

            try {
                TransactionTransformer.fromBytes(mutatedTransaction);
                fail("Expected oversized AT message length to be rejected");
            } catch (TransformationException expected) {
                // Expected
            }
        }
    }

    /** Pre-v6 PAYMENT-type AT transactions must keep the legacy layout, with no type discriminator. */
    @Test
    public void testPaymentTypeAtSerializationPreV6() throws DataException, TransformationException, IllegalAccessException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.paymentType(repository, signingAccount, true);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            long previousV6Timestamp = setTransactionV6Timestamp(9999999999999L);
            try {
                assertEquals(5, Transaction.getVersionByTimestamp(transactionData.getTimestamp()));

                final int legacyLength = Transformer.INT_LENGTH
                        + Transformer.LONG_LENGTH
                        + Transformer.SIGNATURE_LENGTH
                        + Transformer.ADDRESS_LENGTH
                        + Transformer.ADDRESS_LENGTH
                        + Transformer.ASSET_ID_LENGTH
                        + Transformer.AMOUNT_LENGTH
                        + Transformer.AMOUNT_LENGTH
                        + Transformer.SIGNATURE_LENGTH;

                final int claimedLength = TransactionTransformer.getDataLength(transactionData);
                assertEquals("Declared pre-v6 AT transaction length should use the legacy layout", legacyLength, claimedLength);

                byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
                assertEquals("Serialized pre-v6 PAYMENT-type AT transaction length differs from declared length", claimedLength, serializedTransaction.length);

                ATTransactionData deserializedTransactionData = (ATTransactionData) TransactionTransformer.fromBytes(serializedTransaction);
                assertEquals("Deserialized pre-v6 PAYMENT-type AT transaction amount differs", transactionData.getAmount(), deserializedTransactionData.getAmount());
                assertEquals("Deserialized pre-v6 PAYMENT-type AT transaction assetId differs", transactionData.getAssetId(), deserializedTransactionData.getAssetId());
                assertNull("Deserialized pre-v6 PAYMENT-type AT transaction should not have a message", deserializedTransactionData.getMessage());

                assertEquals("Reserialized pre-v6 PAYMENT-type AT transaction declared length differs", claimedLength, TransactionTransformer.getDataLength(deserializedTransactionData));
                byte[] reserializedTransaction = TransactionTransformer.toBytes(deserializedTransactionData);
                assertEquals("Reserialized pre-v6 PAYMENT-type AT transaction bytes differ", HashCode.fromBytes(serializedTransaction).toString(), HashCode.fromBytes(reserializedTransaction).toString());
            } finally {
                setTransactionV6Timestamp(previousV6Timestamp);
            }
        }
    }

    /** An unknown v6 type discriminator must be rejected, not silently parsed as PAYMENT-type. */
    @Test
    public void testMessageTypeAtSerializationRejectsUnknownType() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.messageType(repository, signingAccount, true);
            Transaction transaction = Transaction.fromData(repository, transactionData);
            transaction.sign(signingAccount);

            assertEquals(6, Transaction.getVersionByTimestamp(transactionData.getTimestamp()));

            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);

            int atTypeOffset = Transformer.INT_LENGTH
                    + Transformer.LONG_LENGTH
                    + Transformer.SIGNATURE_LENGTH
                    + Transformer.ADDRESS_LENGTH
                    + Transformer.ADDRESS_LENGTH;

            for (int invalidType : new int[] { 2, -1 }) {
                byte[] mutatedTransaction = serializedTransaction.clone();
                System.arraycopy(Ints.toByteArray(invalidType), 0, mutatedTransaction, atTypeOffset, Transformer.INT_LENGTH);

                try {
                    TransactionTransformer.fromBytes(mutatedTransaction);
                    fail("Expected unknown AT transaction type " + invalidType + " to be rejected");
                } catch (TransformationException expected) {
                    // Expected
                }
            }
        }
    }

    /**
     * The AT pseudo-signature is the digest of the serialized transaction, so it must be derivable
     * from the serialized bytes and must survive a serialization round-trip unchanged.
     */
    @Test
    public void testAtPseudoSignatureDerivableAndStable() throws DataException, TransformationException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.paymentType(repository, signingAccount, true);
            assertNull("Generated AT transaction data should start with no signature", transactionData.getSignature());

            // Constructing the AtTransaction generates the pseudo-signature
            new AtTransaction(repository, transactionData);
            byte[] signature = transactionData.getSignature();
            assertEquals("AT transaction should have a 64-byte signature", Transformer.SIGNATURE_LENGTH, signature.length);

            byte[] serializedTransaction = TransactionTransformer.toBytes(transactionData);
            byte[] expectedDigest = Crypto.digest(Arrays.copyOf(serializedTransaction, serializedTransaction.length - Transformer.SIGNATURE_LENGTH));
            assertArrayEquals("AT pseudo-signature should be the duplicated digest of the signed data", Bytes.concat(expectedDigest, expectedDigest), signature);

            // Round-trip through the wire format
            ATTransactionData deserializedTransactionData = (ATTransactionData) TransactionTransformer.fromBytes(serializedTransaction);
            assertArrayEquals("Deserialized AT transaction signature differs", signature, deserializedTransactionData.getSignature());

            // Re-constructing from deserialized data must not alter the signature
            new AtTransaction(repository, deserializedTransactionData);
            assertArrayEquals("Re-constructed AT transaction signature differs", signature, deserializedTransactionData.getSignature());
            byte[] reserializedTransaction = TransactionTransformer.toBytes(deserializedTransactionData);
            assertEquals("Reserialized AT transaction bytes differ", HashCode.fromBytes(serializedTransaction).toString(), HashCode.fromBytes(reserializedTransaction).toString());
        }
    }

    /** The v6 type discriminator changes the serialized bytes, so it changes the AT pseudo-signature. */
    @Test
    public void testVersion6DiscriminatorChangesPseudoSignature() throws DataException, TransformationException, IllegalAccessException {
        try (final Repository repository = RepositoryManager.getRepository()) {
            PrivateKeyAccount signingAccount = Common.getTestAccount(repository, "alice");
            ATTransactionData transactionData = (ATTransactionData) AtTestTransaction.paymentType(repository, signingAccount, true);

            // v6 (default test settings)
            assertEquals(6, Transaction.getVersionByTimestamp(transactionData.getTimestamp()));
            byte[] v6Bytes = TransactionTransformer.toBytes(transactionData);
            byte[] v6Digest = Crypto.digest(v6Bytes);

            long previousV6Timestamp = setTransactionV6Timestamp(9999999999999L);
            try {
                assertEquals(5, Transaction.getVersionByTimestamp(transactionData.getTimestamp()));
                byte[] legacyBytes = TransactionTransformer.toBytes(transactionData);

                assertEquals("Pre-v6 serialization should be shorter by the type discriminator", v6Bytes.length, legacyBytes.length + Transformer.INT_LENGTH);
                assertFalse("Type discriminator must be included in the hashed bytes",
                        HashCode.fromBytes(v6Digest).toString().equals(HashCode.fromBytes(Crypto.digest(legacyBytes)).toString()));
            } finally {
                setTransactionV6Timestamp(previousV6Timestamp);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static long setTransactionV6Timestamp(long timestamp) throws IllegalAccessException {
        Map<String, Long> featureTriggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
        String featureTrigger = BlockChain.FeatureTrigger.transactionV6Timestamp.name();
        long previousTimestamp = featureTriggers.get(featureTrigger);
        featureTriggers.put(featureTrigger, timestamp);
        return previousTimestamp;
    }

}
