package org.qortal.crosschain;

import com.google.common.hash.HashCode;
import org.bitcoinj.core.Coin;
import org.bitcoinj.core.ECKey;
import org.bitcoinj.core.Transaction;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.TransactionOutput;
import org.bitcoinj.script.ScriptBuilder;
import org.qortal.controller.tradebot.TradeStates.State;
import org.qortal.crypto.Crypto;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.utils.NTP;

import java.util.Arrays;
import java.util.List;

/** Keeps seller redemption separate from acknowledgement of a broadcast. */
public final class BitcoinySellerRedemption {
    private static final int CONFIRMATIONS = 3;
    private static final long RETRY_INTERVAL = 120_000L;

    private BitcoinySellerRedemption() { }

    public enum Result { PENDING, SUBMITTED, CONFIRMED }

    public static boolean hasPendingIntent(TradeBotData trade) {
        HtlcRecoveryState state = HtlcRecoveryState.decode(trade.getLastTransactionSignature());
        return state != null && !state.confirmed;
    }

    /** Callers have verified the Qortal redemption and serialized access to the trade record. */
    public static Result progress(Repository repository, TradeBotData trade, Bitcoiny coin,
            long amount, byte[] redeemScript, byte[] secret) throws DataException, ForeignBlockchainException {
        if (amount <= 0 || trade.getReceivingAccountInfo() == null || trade.getReceivingAccountInfo().length != 20
                || trade.getTradePrivateKey() == null || trade.getTradePrivateKey().length != 32)
            throw new ForeignBlockchainException("Incomplete seller redemption data");
        byte[] receiving = trade.getReceivingAccountInfo();
        byte[] script = ScriptBuilder.createP2SHOutputScript(Crypto.hash160(redeemScript)).getProgram();
        Long now = NTP.getTime();
        if (now == null)
            return Result.PENDING;

        HtlcRecoveryState state = HtlcRecoveryState.decode(trade.getLastTransactionSignature());
        if (state != null)
            return checkPending(repository, trade, coin, amount, redeemScript, script, secret, receiving, state, now);

        String address = coin.deriveP2shAddress(redeemScript);
        if (!trade.hasFundingOutpoint()
                && BitcoinyHTLC.determineHtlcStatus(coin.getBlockchainProvider(), address, amount) != BitcoinyHTLC.Status.FUNDED)
            return Result.PENDING;
        List<TransactionOutput> outputs = trade.hasFundingOutpoint()
                ? coin.getUnspentHtlcOutputs(address, amount, trade.getFundingTxid(), trade.getFundingOutputIndex())
                : coin.getUnspentOutputs(address, false);
        if (outputs.isEmpty())
            return recoverVisibleSpend(repository, trade, coin, amount, script, receiving, now);

        Transaction transaction = BitcoinyHtlcFees.buildRedeemTransaction(coin, Coin.valueOf(amount),
                ECKey.fromPrivate(trade.getTradePrivateKey()), outputs, redeemScript, secret, receiving);
        TransactionOutPoint outpoint = transaction.getInput(0).getOutpoint();
        TransactionOutput funding = BitcoinyHtlcFees.uniqueFunding(outputs, redeemScript, amount);
        trade.setFundingTxid(outpoint.getHash().toString());
        trade.setFundingOutputIndex(Math.toIntExact(outpoint.getIndex()));
        long fee = funding.getValue().value - amount;
        HtlcRecoveryState submitted = new HtlcRecoveryState(transaction.getTxId().toString(), now, fee, false, true);
        trade.setState(State.BOB_WAITING_FOR_AT_REDEEM.name());
        trade.setStateValue(State.BOB_WAITING_FOR_AT_REDEEM.getStateValue());
        save(repository, trade, submitted);
        coin.getBlockchainProvider().broadcastTransaction(transaction.bitcoinSerialize(), submitted.txid);
        return Result.SUBMITTED;
    }

    private static Result checkPending(Repository repository, TradeBotData trade, Bitcoiny coin, long amount,
            byte[] redeemScript, byte[] script, byte[] secret, byte[] receiving, HtlcRecoveryState state, long now)
            throws DataException, ForeignBlockchainException {
        if (state.confirmed)
            return Result.CONFIRMED;
        if (!state.automaticSeller || !trade.hasFundingOutpoint())
            return Result.PENDING;

        Transaction transaction = readTransaction(coin, state.txid, false);
        if (transaction != null) {
            if (!matchesSpend(transaction, trade, amount, receiving))
                throw new ForeignBlockchainException("Recorded seller spend does not match its funding output and destination");
            if (coin.getBlockchainProvider().hasCorroboratedConfirmation(script, state.txid, CONFIRMATIONS)) {
                save(repository, trade, new HtlcRecoveryState(state.txid, state.attemptedAt, state.fee, true, true));
                return Result.CONFIRMED;
            }
        }
        if (now < state.attemptedAt || now - state.attemptedAt < RETRY_INTERVAL)
            return Result.PENDING;
        if (coin.getBlockchainProvider().hasCorroboratedConfirmation(script, state.txid, 1))
            return Result.PENDING;

        if (transaction == null) {
            List<TransactionOutput> outputs = coin.getOutputs(HashCode.fromString(trade.getFundingTxid()).asBytes());
            if (trade.getFundingOutputIndex() >= outputs.size())
                throw new ForeignBlockchainException("Recorded seller funding output is missing");
            TransactionOutput funding = outputs.get(trade.getFundingOutputIndex());
            if (!Arrays.equals(funding.getScriptBytes(), script) || funding.getValue().value - amount != state.fee)
                throw new ForeignBlockchainException("Recorded seller funding does not match its spend");
            // This reconstructs the previously authorized transaction. Fee changes cannot change the retry.
            transaction = BitcoinyHTLC.buildRedeemTransaction(coin.getNetworkParameters(), Coin.valueOf(amount),
                    ECKey.fromPrivate(trade.getTradePrivateKey()), List.of(funding), redeemScript, secret, receiving);
            if (!state.txid.equals(transaction.getTxId().toString()))
                throw new ForeignBlockchainException("Recorded seller transaction could not be reproduced");
        }
        save(repository, trade, new HtlcRecoveryState(state.txid, now, state.fee, false, true));
        try {
            coin.getBlockchainProvider().broadcastTransaction(transaction.bitcoinSerialize(), state.txid);
            return Result.SUBMITTED;
        } catch (ForeignBlockchainException e) {
            // A peer may already have the transaction. Keep its checkpoint regardless of the retry response.
            return Result.PENDING;
        }
    }

    private static Result recoverVisibleSpend(Repository repository, TradeBotData trade, Bitcoiny coin, long amount,
            byte[] script, byte[] receiving, long now) throws DataException, ForeignBlockchainException {
        if (!trade.hasFundingOutpoint())
            return Result.PENDING;
        BitcoinyBlockchainProvider provider = coin.getBlockchainProvider();
        // A saved outpoint may already have been spent by an older Core before it stored a spend intent.
        for (TransactionHash entry : provider.getAddressTransactions(script, false)) {
            if (entry.height <= 0 || entry.txHash.equals(trade.getFundingTxid()))
                continue;
            Transaction transaction = readTransaction(coin, entry.txHash, true);
            if (transaction == null || !matchesSpend(transaction, trade, amount, receiving))
                continue;
            if (provider.hasCorroboratedConfirmation(script, entry.txHash, CONFIRMATIONS)) {
                List<TransactionOutput> outputs = coin.getOutputs(HashCode.fromString(trade.getFundingTxid()).asBytes());
                if (trade.getFundingOutputIndex() >= outputs.size())
                    throw new ForeignBlockchainException("Recorded seller funding output is missing");
                TransactionOutput funding = outputs.get(trade.getFundingOutputIndex());
                if (!Arrays.equals(funding.getScriptBytes(), script) || funding.getValue().value < amount)
                    throw new ForeignBlockchainException("Recorded seller funding does not match its spend");
                save(repository, trade, new HtlcRecoveryState(entry.txHash, now, funding.getValue().value - amount, true, true));
                return Result.CONFIRMED;
            }
        }
        return Result.PENDING;
    }

    private static Transaction readTransaction(Bitcoiny coin, String txid, boolean transparentOnly) throws ForeignBlockchainException {
        try {
            byte[] bytes = coin.getBlockchainProvider().getRawTransaction(txid);
            Transaction transaction = transparentOnly ? coin.deserializeTransparentTransaction(bytes) : coin.deserializeTransaction(bytes);
            if (!txid.equals(transaction.getTxId().toString()))
                throw new ForeignBlockchainException("Seller transaction ID mismatch");
            return transaction;
        } catch (ForeignBlockchainException.NotFoundException e) {
            return null;
        } catch (RuntimeException e) {
            throw new ForeignBlockchainException("Unable to decode recorded seller transaction " + txid);
        }
    }

    private static boolean matchesSpend(Transaction transaction, TradeBotData trade, long amount, byte[] receiving) {
        if (transaction.getInputs().size() != 1 || transaction.getOutputs().size() != 1)
            return false;
        TransactionOutPoint outpoint = transaction.getInput(0).getOutpoint();
        TransactionOutput payout = transaction.getOutput(0);
        return outpoint.getIndex() == trade.getFundingOutputIndex()
                && outpoint.getHash().toString().equals(trade.getFundingTxid())
                && payout.getValue().value == amount
                && Arrays.equals(payout.getScriptBytes(), ScriptBuilder.createP2PKHOutputScript(receiving).getProgram());
    }

    private static void save(Repository repository, TradeBotData trade, HtlcRecoveryState state) throws DataException {
        trade.setLastTransactionSignature(state.encode());
        repository.getCrossChainRepository().save(trade);
        repository.saveChanges();
    }
}
