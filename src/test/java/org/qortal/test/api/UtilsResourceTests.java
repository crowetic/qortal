package org.qortal.test.api;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.qortal.api.resource.UtilsResource;
import org.qortal.block.BlockChain;
import org.qortal.test.common.ApiCommon;
import org.qortal.transform.transaction.TransactionTransformer.Transformation;
import org.qortal.transform.transaction.TransactionTransformer.TransformationType;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.transform.transaction.TransactionTransformer;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class UtilsResourceTests extends ApiCommon {

	private UtilsResource utilsResource;

	@Before
	public void buildResource() {
		this.utilsResource = (UtilsResource) ApiCommon.buildResource(UtilsResource.class);
	}

	private Long previousV5Timestamp;
	private Long previousV6Timestamp;

	@Before
	public void saveTriggers() throws Exception {
		this.previousV5Timestamp = getTransactionTimestamp(transactionV5TimestampFeature);
		this.previousV6Timestamp = getTransactionTimestamp("transactionV6Timestamp");
	}

	@After
	public void restoreTriggers() throws Exception {
		restoreTransactionTimestamp(transactionV5TimestampFeature, this.previousV5Timestamp);
		restoreTransactionTimestamp("transactionV6Timestamp", this.previousV6Timestamp);
	}

	@Test
	public void testTransactionVersionAndStartTimeEndpoints() throws Exception {
		setTransactionV6Timestamp(1_700_000_000_000L);
		setTransactionTimestamp(transactionV5TimestampFeature, 1_600_000_000_000L);
		assertEquals(1_700_000_000_000L, this.utilsResource.getTransactionV6Timestamp());
		assertEquals(4, this.utilsResource.getTransactionVersion(1_599_999_999_999L));
		assertEquals(5, this.utilsResource.getTransactionVersion(1_600_000_000_000L));
		assertEquals(5, this.utilsResource.getTransactionVersion(1_699_999_999_999L));
		assertEquals(6, this.utilsResource.getTransactionVersion(1_700_000_000_000L));
		assertEquals(6, this.utilsResource.getTransactionVersion(1_700_000_000_001L));
	}

	@Test
	public void testLayoutReflectsVersion() throws Exception {
		setTransactionV6Timestamp(9999999999999L);
		List<Transformation> before = this.utilsResource.getLayout(TransactionType.ARBITRARY, 1_699_999_999_999L);
		setTransactionV6Timestamp(1_700_000_000_000L);
		List<Transformation> after = this.utilsResource.getLayout(TransactionType.ARBITRARY, 1_700_000_000_000L);
		assertNotNull(before);
		assertNotNull(after);
		assertEquals(TransformationType.INT, find(before, "raw data size").transformation);
		assertEquals(TransformationType.LONG, find(after, "raw data size").transformation);
		setTransactionV6Timestamp(0L);
		assertEquals(TransformationType.LONG, find(this.utilsResource.getLayout(TransactionType.ARBITRARY, null), "raw data size").transformation);
	}

	@Test
	public void testLayoutCurrentVersionBeforeStartTime() throws Exception {
		setTransactionV6Timestamp(9999999999999L);
		List<Transformation> layout = this.utilsResource.getLayout(TransactionType.ARBITRARY, null);
		assertNotNull(layout);
		assertEquals(TransformationType.INT, find(layout, "raw data size").transformation);
	}

	private static Transformation find(List<Transformation> layout, String description) {
		for (Transformation transformation : layout) {
			if (description.equals(transformation.description))
				return transformation;
		}
		fail("Layout missing " + description);
		return null;
	}

	@SuppressWarnings("unchecked")
	private static final String transactionV5TimestampFeature = "transactionV5Timestamp";

	private static void setTransactionV6Timestamp(long timestamp) throws Exception {
		setTransactionTimestamp("transactionV6Timestamp", timestamp);
	}

	private static Long getTransactionTimestamp(String feature) throws Exception {
		Map<String, Long> featureTriggers = getFeatureTriggers();
		return featureTriggers.get(feature);
	}

	private static void setTransactionTimestamp(String feature, long timestamp) throws Exception {
		getFeatureTriggers().put(feature, timestamp);
	}

	private static void restoreTransactionTimestamp(String feature, Long timestamp) throws Exception {
		Map<String, Long> featureTriggers = getFeatureTriggers();
		if (timestamp == null)
			featureTriggers.remove(feature);
		else
			featureTriggers.put(feature, timestamp);
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Long> getFeatureTriggers() throws Exception {
		return (Map<String, Long>) org.apache.commons.lang3.reflect.FieldUtils
				.readField(BlockChain.getInstance(), "featureTriggers", true);
	}
}
