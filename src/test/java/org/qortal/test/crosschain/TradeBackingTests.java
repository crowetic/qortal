package org.qortal.test.crosschain;

import org.junit.Before;
import org.junit.Test;
import org.qortal.asset.Asset;
import org.qortal.block.BlockChain;
import org.qortal.controller.tradebot.AcctTradeBot;
import org.qortal.controller.tradebot.TradeBotUtils;
import org.qortal.crosschain.*;
import org.qortal.data.at.ATData;
import org.qortal.data.crosschain.CrossChainTradeData;
import org.qortal.repository.*;
import org.qortal.test.common.Common;

import java.util.List;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class TradeBackingTests extends Common {
	private final ATData at = new ATData("test", new byte[32], 0, Asset.QORT);
	private final CrossChainTradeData offer = new CrossChainTradeData();

	@Before
	public void setUp() throws DataException {
		Common.useDefaultSettings();
		offer.qortalAtAddress = "test";
		offer.qortAmount = 111_00000000L;
		offer.expectedForeignAmount = 4440000;
		offer.mode = AcctMode.OFFERING;
		offer.constantsVerified = true;
		offer.tradeTimeout = 60;
		offer.qortBalance = 112_00000000L;
	}

	@Test
	public void underfundedAndFinishedAreNeverActionable() {
		offer.qortBalance = 1_000_000;
		assertFalse(TradeBacking.usable(at, offer, AcctMode.OFFERING));
		offer.mode = AcctMode.TRADING;
		assertFalse(TradeBacking.usable(at, offer, AcctMode.TRADING));
		at.setIsFinished(true);
		offer.qortBalance = 0;
		assertFalse(TradeBacking.usable(at, offer, AcctMode.TRADING));
		offer.qortBalance = Long.MAX_VALUE;
		assertFalse(TradeBacking.usable(at, offer, AcctMode.TRADING));
		assertEquals(AcctMode.TRADING, offer.mode);
		assertNull(AcctMode.valueOf(-1));
	}

	@Test
	public void requiresExecutableQortContract() {
		assertTrue(TradeBacking.usable(at, offer, AcctMode.OFFERING));
		assertFalse(TradeBacking.usable(new ATData("test", new byte[32], 0, 1), offer, AcctMode.OFFERING));
		at.setIsFrozen(true);
		assertFalse(TradeBacking.usable(at, offer, AcctMode.OFFERING));
		at.setIsFrozen(false);
		at.setHadFatalError(true);
		assertFalse(TradeBacking.usable(at, offer, AcctMode.OFFERING));
	}

	@Test
	public void reserveBoundaryDoesNotOverflow() {
		BlockChain.CiyamAtSettings fees = BlockChain.getInstance().getCiyamAtSettings();
		long required = offer.qortAmount + 2L * fees.maxStepsPerRound * fees.feePerStep;
		assertTrue(TradeBacking.covers(required, offer.qortAmount, 2));
		assertFalse(TradeBacking.covers(required - 1, offer.qortAmount, 2));
		assertFalse(TradeBacking.covers(Long.MAX_VALUE, Long.MAX_VALUE, 2));
		assertFalse(TradeBacking.covers(Long.MAX_VALUE, Long.MIN_VALUE, 2));
		assertFalse(TradeBacking.covers(Long.MAX_VALUE, 0, 2));
	}

	@Test
	public void rejectsStaleAndDuplicateBatchBeforeWalletAccess() throws DataException {
		Repository repo = mock(Repository.class);
		ATRepository ats = mock(ATRepository.class);
		ACCT acct = mock(ACCT.class);
		when(repo.getATRepository()).thenReturn(ats);
		when(ats.fromATAddress("test")).thenReturn(at);
		CrossChainTradeData live = new CrossChainTradeData();
		live.qortalAtAddress = "test";
		live.mode = AcctMode.OFFERING;
		live.constantsVerified = true;
		live.tradeTimeout = offer.tradeTimeout;
		live.expectedForeignAmount = offer.expectedForeignAmount;
		live.qortAmount = offer.qortAmount;
		live.qortBalance = 1_000_000;
		when(acct.populateTradeData(repo, at)).thenReturn(live);
		assertEquals(AcctTradeBot.ResponseResult.INVALID_OFFER,
				TradeBotUtils.startResponseMultiple(repo, acct, List.of(offer), null, null, null));
		live.qortBalance = offer.qortBalance;
		assertTrue(TradeBacking.currentOffer(repo, acct, offer));
		assertEquals(AcctTradeBot.ResponseResult.INVALID_OFFER,
				TradeBotUtils.startResponseMultiple(repo, acct, List.of(offer, offer), null, null, null));
	}

	@Test
	public void timeoutBoundsOnlyApplyToNewOffers() {
		for (int minutes : new int[] { Integer.MIN_VALUE, 0, 59, 60, 1440, 1441, Integer.MAX_VALUE }) {
			offer.tradeTimeout = minutes;
			boolean allowed = minutes == 60 || minutes == 1440;
			assertEquals(allowed, TradeBacking.usable(at, offer, AcctMode.OFFERING));
			assertEquals(allowed, TradeBacking.newLockTime(1_800_000_000_000L, minutes) > 0);
		}
		offer.mode = AcctMode.TRADING;
		assertTrue(TradeBacking.usable(at, offer, AcctMode.TRADING));
		offer.constantsVerified = false;
		assertFalse(TradeBacking.usable(at, offer, AcctMode.TRADING));
		assertEquals(0, TradeBacking.newLockTime(null, 60));
		assertEquals(0, TradeBacking.newLockTime(Integer.MAX_VALUE * 1000L, 60));
	}

	@Test
	public void sellerChecksMessageTimeAndRemainingTimeIndependently() {
		long now = 1_800_000_000_000L;
		for (int minutes : new int[] {60, 1440}) {
			offer.tradeTimeout = minutes;
			long deadline = TradeBacking.newLockTime(now, minutes);
			long quarter = minutes * 15_000L;
			assertTrue(TradeBacking.canLock(offer, now, deadline, now));
			assertTrue(TradeBacking.canLock(offer, now, deadline, now + quarter));
			assertFalse(TradeBacking.canLock(offer, now, deadline, now + quarter + 1000));
			assertFalse(TradeBacking.canLock(offer, now - 1000, deadline, now));
			assertFalse(TradeBacking.canLock(offer, now, deadline + 1, now));
			assertFalse(TradeBacking.canLock(offer, now, deadline + (1L << 32), now));
			assertFalse(TradeBacking.canLock(offer, now, deadline, null));
		}
	}
}
