package org.qortal.test;

import org.apache.commons.lang3.reflect.MethodUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.block.Block;
import org.qortal.controller.Controller;
import org.qortal.controller.Synchronizer;
import org.qortal.controller.Synchronizer.SynchronizationResult;
import org.qortal.data.block.BlockData;
import org.qortal.network.Peer;
import org.qortal.network.message.BlocksMessage;
import org.qortal.network.message.GetBlocksMessage;
import org.qortal.network.message.MessageType;
import org.qortal.repository.Repository;
import org.qortal.test.common.Common;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.*;

public class FastSyncNotificationTests extends Common {
	private Repository repository;
	private Controller controller;
	private Peer peer;
	private BlockData parent;
	private Block first;
	private Block second;

	@Before
	public void setUpBatch() throws Exception {
		Common.useDefaultSettings();
		repository = mock(Repository.class);
		controller = mock(Controller.class);
		peer = mock(Peer.class);
		parent = mock(BlockData.class);
		when(parent.getHeight()).thenReturn(1);
		when(parent.getSignature()).thenReturn(new byte[128]);
		first = block(2);
		second = block(3);
		BlocksMessage batch = mock(BlocksMessage.class);
		when(batch.getType()).thenReturn(MessageType.BLOCKS);
		when(batch.getBlocks()).thenReturn(List.of(first, second));
		when(peer.getResponseWithTimeout(any(GetBlocksMessage.class), anyInt())).thenReturn(batch);
	}

	private Block block(int height) throws Exception {
		Block block = mock(Block.class);
		BlockData data = mock(BlockData.class);
		when(data.getHeight()).thenReturn(height);
		when(data.getSignature()).thenReturn(new byte[128]);
		when(block.getBlockData()).thenReturn(data);
		when(block.getSignature()).thenReturn(new byte[128]);
		when(block.isSignatureValid()).thenReturn(true);
		when(block.isValid()).thenReturn(Block.ValidationResult.OK);
		return block;
	}

	private Object applyBatch() throws Exception {
		Synchronizer synchronizer = Synchronizer.getInstance();
		try (var callbacks = mockStatic(Controller.class)) {
			callbacks.when(Controller::getInstance).thenReturn(controller);
			return MethodUtils.invokeMethod(synchronizer, true, "applyNewBlocksUsingFastSync",
					repository, parent, 1, peer, 3, List.of());
		}
	}

	@Test
	public void commitPrecedesAnnouncementsInBlockOrder() throws Exception {
		assertEquals(SynchronizationResult.OK, applyBatch());
		BlockData firstData = first.getBlockData();
		BlockData secondData = second.getBlockData();
		var order = inOrder(repository, controller);
		order.verify(repository).saveChanges();
		order.verify(controller).onNewBlock(firstData);
		order.verify(controller).onNewBlock(secondData);
		verify(controller, times(2)).onNewBlock(any());
	}

	@Test
	public void rolledBackBatchIsSilent() throws Exception {
		when(second.isValid()).thenReturn(Block.ValidationResult.TRANSACTION_INVALID);
		assertEquals(SynchronizationResult.INVALID_DATA, applyBatch());
		verify(repository).rollbackToSavepoint();
		verify(repository, never()).saveChanges();
		verify(controller, never()).onNewBlock(any());
	}
}
