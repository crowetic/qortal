package org.qortal.controller.tradebot;

import org.junit.Test;
import org.qortal.controller.tradebot.BitcoinACCTv1TradeBot.State;
import org.qortal.crosschain.AcctMode;
import org.qortal.data.crosschain.CrossChainTradeData;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.repository.CrossChainRepository;
import org.qortal.repository.Repository;
import org.qortal.test.common.Common;

import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.*;

public class SellerRecoveryTests extends Common {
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
