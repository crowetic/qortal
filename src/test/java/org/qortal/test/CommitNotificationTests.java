package org.qortal.test;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.data.transaction.PaymentTransactionData;
import org.qortal.notification.NotificationManager;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.test.common.Common;
import org.qortal.test.common.TransactionUtils;
import org.qortal.test.common.transaction.TestTransaction;
import org.qortal.transaction.PaymentTransaction;
import org.qortal.utils.Amounts;
import org.qortal.utils.Base58;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class CommitNotificationTests extends Common {
	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void nestedRollbackKeepsOnlySurvivingActions() throws DataException {
		List<String> events = new ArrayList<>();
		try (Repository repository = RepositoryManager.getRepository()) {
			repository.afterCommit(() -> events.add("first"));
			repository.setSavepoint();
			repository.afterCommit(() -> events.add("second"));
			repository.setSavepoint();
			repository.afterCommit(() -> events.add("discarded"));
			repository.rollbackToSavepoint();
			repository.afterCommit(() -> events.add("third"));
			assertTrue(events.isEmpty());
			repository.saveChanges();
			repository.saveChanges();
			assertEquals(List.of("first", "second", "third"), events);
		}
	}

	@Test
	public void rollbackAndCloseNeverPublish() throws DataException {
		List<String> events = new ArrayList<>();
		try (Repository repository = RepositoryManager.getRepository()) {
			repository.afterCommit(() -> events.add("discarded"));
			repository.discardChanges();
			repository.saveChanges();
			repository.afterCommit(() -> events.add("closed"));
		}
		assertTrue(events.isEmpty());
	}

	@Test
	public void failedCommitDoesNotLeakActionsIntoNextCommit() throws Exception {
		try (Repository repository = RepositoryManager.getRepository()) {
			Object original = FieldUtils.readField(repository, "connection", true);
			Connection failing = mock(Connection.class);
			doThrow(new SQLException("test commit failure")).when(failing).commit();
			when(failing.isClosed()).thenReturn(true);
			Runnable event = mock(Runnable.class);
			repository.afterCommit(event);
			try {
				FieldUtils.writeField(repository, "connection", failing, true);
				repository.saveChanges();
				fail("Expected commit failure");
			} catch (DataException e) {
				assertTrue(e.getCause() instanceof SQLException);
			} finally {
				FieldUtils.writeField(repository, "connection", original, true);
			}
			repository.saveChanges();
			verifyNoInteractions(event);
		}
	}

	@Test
	public void validationIsSilentAndCommittedPaymentIsDeliveredOnce() throws Exception {
		NotificationManager original = NotificationManager.getInstance();
		NotificationManager listener = mock(NotificationManager.class);
		try (Repository repository = RepositoryManager.getRepository()) {
			FieldUtils.writeStaticField(NotificationManager.class, "instance", listener, true);
			var alice = Common.getTestAccount(repository, "alice");
			String recipient = Common.getTestAccount(repository, "bob").getAddress();
			var payment = new PaymentTransactionData(TestTransaction.generateBase(alice), recipient, Amounts.MULTIPLIER);
			repository.setSavepoint();
			new PaymentTransaction(repository, payment).process();
			repository.rollbackToSavepoint();
			repository.saveChanges();
			verify(listener, after(150).never()).processEvent(any());

			TransactionUtils.signAndMint(repository, payment, alice);
			verify(listener, timeout(4000)).processEvent(argThat(event ->
					"PAYMENT_RECEIVED".equals(event.getType())
					&& recipient.equals(event.getData().get("recipient"))
					&& Base58.encode(payment.getSignature()).equals(event.getDedupKey())));
			verify(listener, after(150).times(1)).processEvent(any());
		} finally {
			FieldUtils.writeStaticField(NotificationManager.class, "instance", original, true);
		}
	}
}
