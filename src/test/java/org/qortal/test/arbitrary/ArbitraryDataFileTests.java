package org.qortal.test.arbitrary;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Before;
import org.junit.Test;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.block.BlockChain;
import org.qortal.repository.DataException;
import org.qortal.test.common.Common;
import org.qortal.utils.NTP;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.*;

public class ArbitraryDataFileTests extends Common {

	@Before
	public void beforeTest() throws DataException {
		Common.useDefaultSettings();
	}

	@Test
	public void testSplitAndJoin() throws DataException {
		String dummyDataString = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890";
		ArbitraryDataFile arbitraryDataFile = new ArbitraryDataFile(dummyDataString.getBytes(), null, false);
		arbitraryDataFile.save();
		assertTrue(arbitraryDataFile.exists());
		assertEquals(62, arbitraryDataFile.size());
		assertEquals("3eyjYjturyVe61grRX42bprGr3Cvw6ehTy4iknVnosDj", arbitraryDataFile.digest58());

		// Split into 7 chunks, each 10 bytes long
		arbitraryDataFile.split(10);
		assertEquals(7, arbitraryDataFile.chunkCount());

		// Delete the original file
		arbitraryDataFile.delete();
		assertFalse(arbitraryDataFile.exists());
		assertEquals(0, arbitraryDataFile.size());

		// Now rebuild the original file from the chunks
		assertEquals(7, arbitraryDataFile.chunkCount());
		arbitraryDataFile.join();

		// Validate that the original file is intact
		assertTrue(arbitraryDataFile.exists());
		assertEquals(62, arbitraryDataFile.size());
		assertEquals("3eyjYjturyVe61grRX42bprGr3Cvw6ehTy4iknVnosDj", arbitraryDataFile.digest58());
	}

	@Test
	public void testSplitAndJoinWithLargeFiles() throws DataException {
		int fileSize = (int) (5.5f * 1024 * 1024); // 5.5MiB
		byte[] randomData = new byte[fileSize];
		new Random().nextBytes(randomData); // No need for SecureRandom here

		ArbitraryDataFile arbitraryDataFile = new ArbitraryDataFile(randomData, null, false);
		arbitraryDataFile.save();
		assertTrue(arbitraryDataFile.exists());
		assertEquals(fileSize, arbitraryDataFile.size());
		String originalFileDigest = arbitraryDataFile.digest58();

		// Split into chunks using 1MiB chunk size
		arbitraryDataFile.split(1 * 1024 * 1024);
		assertEquals(6, arbitraryDataFile.chunkCount());

		// Delete the original file
		arbitraryDataFile.delete();
		assertFalse(arbitraryDataFile.exists());
		assertEquals(0, arbitraryDataFile.size());

		// Now rebuild the original file from the chunks
		assertEquals(6, arbitraryDataFile.chunkCount());
		arbitraryDataFile.join();

		// Validate that the original file is intact
		assertTrue(arbitraryDataFile.exists());
		assertEquals(fileSize, arbitraryDataFile.size());
		assertEquals(originalFileDigest, arbitraryDataFile.digest58());
	}

	@Test
	public void testLocalMaxFileSizeSwitchesAtV6Fork() throws Exception {
		long previousV6Timestamp = setTransactionV6Timestamp(9_999_999_999_999L);
		Long previousNtpOffset = getNtpOffset();
		boolean previousNtpOffsetSet = isNtpOffsetSet();
		try {
			// Before the v6 fork the legacy 2 GiB cap applies.
			NTP.setFixedOffset(0L);
			assertEquals(ArbitraryDataFile.MAX_FILE_SIZE_V5, getLocalMaxFileSize());

			// From the v6 fork onwards the widened cap applies.
			setTransactionV6Timestamp(0L);
			assertEquals(ArbitraryDataFile.MAX_LOCAL_FILE_SIZE, getLocalMaxFileSize());

			// Unsynchronised NTP must not make the local cap stricter than consensus.
			clearNtpOffsetSet();
			assertEquals(ArbitraryDataFile.MAX_LOCAL_FILE_SIZE, getLocalMaxFileSize());
		} finally {
			setTransactionV6Timestamp(previousV6Timestamp);
			restoreNtpOffset(previousNtpOffset, previousNtpOffsetSet);
		}
	}

	private static long getLocalMaxFileSize() throws Exception {
		Method method = ArbitraryDataFile.class.getDeclaredMethod("getLocalMaxFileSize");
		method.setAccessible(true);
		return (Long) method.invoke(null);
	}

	@SuppressWarnings("unchecked")
	private static long setTransactionV6Timestamp(long timestamp) throws IllegalAccessException {
		Map<String, Long> featureTriggers = (Map<String, Long>) FieldUtils.readField(BlockChain.getInstance(), "featureTriggers", true);
		String featureTrigger = BlockChain.FeatureTrigger.transactionV6Timestamp.name();
		long previousTimestamp = featureTriggers.get(featureTrigger);
		featureTriggers.put(featureTrigger, timestamp);
		return previousTimestamp;
	}

	private static Long getNtpOffset() throws IllegalAccessException {
		return (Long) FieldUtils.readStaticField(NTP.class, "offset", true);
	}

	private static boolean isNtpOffsetSet() throws IllegalAccessException {
		return (Boolean) FieldUtils.readStaticField(NTP.class, "isOffsetSet", true);
	}

	private static void clearNtpOffsetSet() throws IllegalAccessException {
		FieldUtils.writeStaticField(NTP.class, "isOffsetSet", false, true);
	}

	private static void restoreNtpOffset(Long offset, boolean isOffsetSet) throws IllegalAccessException {
		FieldUtils.writeStaticField(NTP.class, "offset", offset, true);
		FieldUtils.writeStaticField(NTP.class, "isOffsetSet", isOffsetSet, true);
	}

}
