package org.qortal.controller.tradebot;

import org.bitcoinj.core.Coin;
import org.bitcoinj.core.Transaction;
import org.bitcoinj.params.MainNetParams;
import org.bitcoinj.script.ScriptBuilder;
import org.junit.Test;
import org.qortal.account.PrivateKeyAccount;
import org.qortal.controller.tradebot.BitcoinACCTv1TradeBot.State;
import org.qortal.crosschain.AcctMode;
import org.qortal.crosschain.HtlcRecoveryState;
import org.qortal.data.at.ATData;
import org.qortal.data.crosschain.CrossChainTradeData;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.group.Group;
import org.qortal.repository.CrossChainRepository;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.transaction.MessageTransaction;
import org.qortal.transaction.Transaction.ValidationResult;
import org.qortal.utils.NTP;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class SellerRecoveryTests extends Common {
	@Test
	public void qortalReorgRetainsThePendingSellerSpend() throws Exception {
		Common.useDefaultSettings();
		Repository repository = mock(Repository.class);
		TradeBotData seller = mock(TradeBotData.class);
		when(seller.getLastTransactionSignature()).thenReturn(
				new HtlcRecoveryState("11".repeat(32), 1L, 10_000L, false, true).encode());
		ATData at = mock(ATData.class);
		when(at.getIsFinished()).thenReturn(true);
		CrossChainTradeData trade = new CrossChainTradeData();
		trade.mode = AcctMode.REFUNDED;

		var waiting = BitcoinACCTv3TradeBot.class.getDeclaredMethod("handleBobWaitingForAtRedeem",
				Repository.class, TradeBotData.class, ATData.class, CrossChainTradeData.class);
		waiting.setAccessible(true);
		waiting.invoke(BitcoinACCTv3TradeBot.getInstance(), repository, seller, at, trade);
		verify(seller, never()).setState(anyString());
		verifyNoInteractions(repository);
	}

	@Test
	public void sellerFundingAndLockMessageCommitTogether() throws Exception {
		Common.useDefaultSettings();
		Transaction funding = new Transaction(MainNetParams.get());
		funding.addOutput(Coin.SATOSHI, ScriptBuilder.createP2SHOutputScript(new byte[20]));

		try (Repository repository = RepositoryManager.getRepository()) {
			PrivateKeyAccount account = Common.getTestAccount(repository, "alice");
			String destination = Common.getTestAccount(repository, "bob").getAddress();
			long time = NTP.getTime();
			TradeBotData seller = new TradeBotData(new byte[32], "BitcoinACCTv3", "BOB_WAITING_FOR_MESSAGE", 15,
					account.getAddress(), destination, time, 100L, account.getPublicKey(), new byte[20],
					account.getAddress(), null, null, "BITCOIN", new byte[33], new byte[20],
					100L, null, null, null, new byte[20]);
			MessageTransaction message = MessageTransaction.build(repository, account, Group.NO_GROUP,
					destination, new byte[] {1}, false, false);
			message.getTransactionData().setFee(message.calcRecommendedFee());
			message.sign(account);
			byte[] signature = message.getTransactionData().getSignature();

			try {
				message.importAsUnconfirmed(repo -> {
					TradeBotUtils.saveSellerFunding(repo, seller, funding.getOutput(0));
					throw new DataException("simulated repository failure");
				});
				fail("Expected the import to roll back");
			} catch (DataException e) {
				assertEquals("simulated repository failure", e.getMessage());
			}
			assertFalse(repository.getTransactionRepository().exists(signature));
			assertNull(repository.getCrossChainRepository().getTradeBotData(seller.getTradePrivateKey()));

			seller.setFundingTxid(null);
			assertEquals(ValidationResult.OK, message.importAsUnconfirmed(
					repo -> TradeBotUtils.saveSellerFunding(repo, seller, funding.getOutput(0))));
			try (Repository reopened = RepositoryManager.getRepository()) {
				assertTrue(reopened.getTransactionRepository().exists(signature));
				TradeBotData saved = reopened.getCrossChainRepository().getTradeBotData(seller.getTradePrivateKey());
				assertEquals(funding.getTxId().toString(), saved.getFundingTxid());
				assertEquals(0, saved.getFundingOutputIndex());
			}
		}
	}

	@Test
	public void bitcoinV1ResumesOnlyMatchingSellerAtTheCorrectStep() throws Exception {
		Common.useDefaultSettings();
		Repository repository = mock(Repository.class);
		CrossChainRepository crossChain = mock(CrossChainRepository.class);
		when(repository.getCrossChainRepository()).thenReturn(crossChain);
		TradeBotData seller = mock(TradeBotData.class);
		when(seller.getAtAddress()).thenReturn("AT");
		when(seller.getTradeNativeAddress()).thenReturn("seller");
		when(seller.getTradeForeignPublicKeyHash()).thenReturn(new byte[20]);
		when(seller.getHashOfSecret()).thenReturn(new byte[20]);
		CrossChainTradeData trade = new CrossChainTradeData();
		trade.constantsVerified = true;
		trade.qortalAtAddress = seller.getAtAddress();
		trade.qortalCreatorTradeAddress = seller.getTradeNativeAddress();
		trade.creatorForeignPKH = new byte[20];
		trade.tradeTimeout = 10080;
		trade.mode = AcctMode.TRADING;
		trade.hashOfSecretB = new byte[20];
		trade.hashOfSecretB[0] = 1;
		assertTrue(TradeBot.resumeLockedSeller(repository, seller, trade, State.BOB_WAITING_FOR_P2SH_B, State.BOB_WAITING_FOR_AT_REDEEM));
		verifyNoInteractions(crossChain);

		trade.hashOfSecretB[0] = 0;
		assertTrue(TradeBot.resumeLockedSeller(repository, seller, trade, State.BOB_WAITING_FOR_P2SH_B, State.BOB_WAITING_FOR_AT_REDEEM));
		verify(seller).setState(State.BOB_WAITING_FOR_P2SH_B.name());
		trade.mode = AcctMode.REDEEMED;
		assertTrue(TradeBot.resumeLockedSeller(repository, seller, trade, State.BOB_WAITING_FOR_P2SH_B, State.BOB_WAITING_FOR_AT_REDEEM));
		verify(seller).setState(State.BOB_WAITING_FOR_AT_REDEEM.name());
		verify(crossChain, times(2)).save(seller);
	}
}
