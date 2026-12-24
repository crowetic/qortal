package org.qortal.controller.tradebot;

import org.qortal.account.Account;
import org.qortal.asset.Asset;
import org.qortal.crypto.Crypto;
import org.qortal.repository.Repository;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;

import static java.nio.file.StandardOpenOption.*;
import static org.qortal.controller.tradebot.MoneroTestnetAt.*;

/**
 * Single-writer lab fixture for a trusted local publisher. One directory per
 * owner and trade. The owner can read, withhold or delete its own staged data.
 * This is neither network consensus nor protection from disk rollback.
 */
final class MoneroReleaseStore {
	private final Path directory;
	private final String at, seller, buyer;
	private final long price;
	private final byte[] approval;

	MoneroReleaseStore(Path directory, String at, String seller, String buyer, long price, byte[] approval) {
		if (approval.length != 64 || price <= 0 || seller.equals(buyer))
			throw new IllegalArgumentException();
		this.directory = directory;
		this.at = at;
		this.seller = seller;
		this.buyer = buyer;
		this.price = price;
		this.approval = approval.clone();
	}

	private Path staged(boolean sale) {
		return directory.resolve(sale ? "sale" : "refund");
	}

	private byte[] commitment(boolean sale, byte[] packet) {
		String scope = String.join("|", at, seller, buyer, Long.toString(price),
				HexFormat.of().formatHex(approval), Boolean.toString(sale), HexFormat.of().formatHex(packet));
		return Crypto.digest(scope.getBytes(java.nio.charset.StandardCharsets.UTF_8));
	}

	private static void create(Path path, byte[] data) throws Exception {
		try (var channel = FileChannel.open(path, CREATE_NEW, WRITE)) {
			var buffer = ByteBuffer.wrap(data);
			while (buffer.hasRemaining())
				channel.write(buffer);
			channel.force(true);
		}
	}

	void stage(boolean sale, byte[] packet) throws Exception {
		if (packet.length != 32 && packet.length != 96)
			throw new IllegalArgumentException();
		create(staged(sale), ByteBuffer.allocate(32 + packet.length)
				.put(commitment(sale, packet)).put(packet).array());
	}

	static boolean maturePayment(Repository repo, String at, String seller, String buyer,
			long price, byte[] approval, boolean sale) throws Exception {
		var ats = repo.getATRepository();
		var receipt = ats.getLatestATState(at);
		if (receipt == null || !ats.fromATAddress(at).getIsFinished()
				|| repo.getBlockRepository().getBlockchainHeight() - receipt.getHeight() < 12)
			return false;
		var state = receipt.getStateData();
		var result = read(state);
		if (result.mode() != (sale ? PAID : REFUNDED)
				|| !Arrays.equals(result.txid(), Arrays.copyOfRange(approval, 32, 64))
				|| !Arrays.equals(Arrays.copyOfRange(binding(state), 96, 128), Arrays.copyOf(approval, 32)))
			return false;
		long paid = paidToAddress(repo, at, buyer, receipt.getHeight());
		long returned = paidToAddress(repo, at, seller, receipt.getHeight());
		if (paid != (sale ? price : 0L) || returned < (sale ? 1L : price)
				|| new Account(repo, at).getConfirmedBalance(Asset.QORT) != 0L)
			return false;

		return true;
	}

	byte[] release(Repository repo, boolean sale) throws Exception {
		if (!maturePayment(repo, at, seller, buyer, price, approval, sale))
			return null;
		if (!Files.exists(staged(sale)))
			return null;
		byte[] record = Files.readAllBytes(staged(sale));
		if (record.length != 64 && record.length != 128)
			return null;
		byte[] packet = Arrays.copyOfRange(record, 32, record.length);
		byte[] decision = commitment(sale, packet);
		if (!Arrays.equals(decision, Arrays.copyOf(record, 32)))
			return null;

		// Record the decision before handing bytes to the recipient. A retry
		// must match both the current chain and the original decision.
		Path marker = directory.resolve("released");
		try {
			create(marker, decision);
		} catch (FileAlreadyExistsException alreadyDecided) {
			if (!Arrays.equals(decision, Files.readAllBytes(marker)))
				return null;
		}
		return packet;
	}
}
