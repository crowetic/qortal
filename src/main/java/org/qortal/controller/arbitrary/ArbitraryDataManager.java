package org.qortal.controller.arbitrary;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.qortal.arbitrary.ArbitraryDataFile;
import org.qortal.arbitrary.ArbitraryDataResource;
import org.qortal.arbitrary.metadata.ArbitraryDataTransactionMetadata;
import org.qortal.arbitrary.misc.Service;
import org.qortal.controller.Controller;
import org.qortal.data.arbitrary.ArbitraryResourceCache;
import org.qortal.data.arbitrary.ArbitraryResourceCursor;
import org.qortal.data.arbitrary.ArbitraryResourceData;
import org.qortal.data.arbitrary.ArbitraryResourceDirtyData;
import org.qortal.data.arbitrary.ArbitraryResourceMetadata;
import org.qortal.data.arbitrary.ArbitraryResourceRepairCandidate;
import org.qortal.data.arbitrary.ArbitraryResourceRepairProgress;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.data.transaction.TransactionData;
import org.qortal.event.DataMonitorEvent;
import org.qortal.event.EventBus;
import org.qortal.network.NetworkData;
import org.qortal.network.Peer;
import org.qortal.notification.NotificationManager;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.transaction.ArbitraryTransaction;
import org.qortal.transaction.Transaction.TransactionType;
import org.qortal.utils.ArbitraryTransactionUtils;
import org.qortal.utils.Base58;
import org.qortal.utils.ListUtils;
import org.qortal.utils.NTP;

public class ArbitraryDataManager extends Thread {

	private static final Logger LOGGER = LogManager.getLogger(ArbitraryDataManager.class);
	private static final List<TransactionType> ARBITRARY_TX_TYPE = Arrays.asList(TransactionType.ARBITRARY);

	/** Difficulty (leading zero bits) used in arbitrary data transactions
	 * Set here so that it can be more easily reduced when running unit tests */
	private int powDifficulty = 14; // Must not be final, as unit tests need to reduce this value

	/** Request timeout when transferring arbitrary data */
	public static final long ARBITRARY_REQUEST_TIMEOUT = 12 * 1000L; // ms

	/** Request timeout when fetching metadata only (shorter than full data) */
	public static final long METADATA_REQUEST_TIMEOUT = 12 * 1000L; // ms

	/** Maximum time to hold information about an in-progress relay */
	public static final long ARBITRARY_RELAY_TIMEOUT = 10 * 60 * 1000L; // 10 minutes (was 2 minutes)

	/** Maximum time to hold direct peer connection information */
	public static final long ARBITRARY_DIRECT_CONNECTION_INFO_TIMEOUT = 2 * 60 * 1000L; // ms

	/** Maximum time to hold information about recent data requests that we can fulfil */
	public static final long ARBITRARY_RECENT_DATA_REQUESTS_TIMEOUT = 2 * 60 * 1000L; // ms

	/** Maximum number of hops that an arbitrary signatures request is allowed to make */
	private static int ARBITRARY_SIGNATURES_REQUEST_MAX_HOPS = 3;

	private long lastMetadataFetchTime = 0L;
	private static long METADATA_FETCH_INTERVAL = 5 * 60 * 1000L;

	/**
	 * How often to run the local metadata cache repair sweep. Much shorter than
	 * {@link #METADATA_FETCH_INTERVAL} because the sweep does no network I/O: it only reads metadata
	 * files already on disk and writes rows, so its only real cost is the batch commits.
	 */
	private static final long METADATA_REPAIR_INTERVAL = 30 * 1000L;

	/** Exit the sweep loop once this much wall-clock time has been spent in the current cycle. */
	private static final long METADATA_REPAIR_MAX_DURATION_MS = 3 * 60 * 1000L;

	/**
	 * How many resources a single targeted metadata-repair batch may examine.
	 * <p>
	 * A batch is now repaired inline and written with one commit, so this bounds both the memory
	 * held while reading metadata files and the size of a single database batch.
	 */
	private static final int METADATA_REPAIR_BATCH_LIMIT = 1000;

	/**
	 * How many batches to examine per metadata fetch cycle.
	 * <p>
	 * Each batch writes its own commit, so this caps the wall-clock cost of a sweep rather than its
	 * throughput. Because the sweep is now a single keyset pass straight through the backlog, a
	 * whole-restore backlog is cleared in one or two cycles.
	 */
	private static final int METADATA_REPAIR_MAX_BATCHES = 40;

	/**
	 * How long to wait after a sweep completes before starting another one. The sweep is a
	 * full-table keyset walk, so repeating it every 30 seconds after it has finished only burns
	 * database time until a new resource somehow loses its metadata row.
	 */
	private static final long METADATA_REPAIR_RECHECK_INTERVAL = 60 * 60 * 1000L;

	/**
	 * Keyset cursor for the targeted metadata repair sweep, carried across fetch cycles.
	 * <p>
	 * A sweep is bounded by {@link #METADATA_REPAIR_MAX_BATCHES}, so on a large backlog one cycle
	 * only walks part of the way in. Starting the next cycle from the newest end again would re-read
	 * everything the previous cycle already covered and never reach the old rows at the bottom -
	 * which is precisely how a long-lived resource stays unrepairable. Carrying the cursor forward
	 * makes progress monotonic across cycles.
	 * <p>
	 * Reset to {@code null} when a sweep runs out of candidates, i.e. it has reached the end of the
	 * backlog. Newly restored metadata can always be picked up by the next sweep from the top.
	 * <p>
	 * Persisted to disk (see {@link #METADATA_REPAIR_CURSOR_FILE}) because the backlog can be far
	 * larger than one cycle's worth of work. Restarting the node mid-sweep would otherwise throw the
	 * position away and re-walk the newest tens of thousands of rows, which are the slowest to query
	 * and the least likely to need repair.
	 */
	private volatile ArbitraryResourceCursor metadataRepairCursor = null;

	/** Whether the last sweep reached the end of the resource table. */
	private volatile boolean metadataRepairSweepCompleted = false;
	private volatile long metadataRepairSweepCompletedAt = 0L;

	/** File in the data directory holding the persisted repair cursor. */
	private static final String METADATA_REPAIR_CURSOR_FILE = "_metadata_repair_cursor";

	/**
	 * Whether a repair cycle is currently in progress, and the counters behind
	 * {@link #getMetadataRepairProgress()}.
	 * <p>
	 * These are written only by the repair thread and read by the API, so they are volatile rather
	 * than synchronised: a read that straddles two cycles reports mixed numbers, which is acceptable
	 * for a progress dashboard and not worth locking the sweep for.
	 */
	private volatile boolean metadataRepairCycleRunning = false;
	private volatile int lastRepairCycleExamined = 0;
	private volatile int lastRepairCycleRepaired = 0;
	private volatile long totalRepairExamined = 0L;
	private volatile long totalRepairRepaired = 0L;
	private volatile long lastRepairCycleCompleted = 0L;
	private volatile long lastMetadataRepairTime = 0L;

	private volatile Thread metadataRepairThread;
	private volatile boolean metadataRepairThreadStarted = false;

	/** Latest-100 metadata fetcher: start only 5 mins after startup, then work up to 90s, pause 30s, repeat */
	private static final long LATEST_100_INITIAL_DELAY_MS = 5 * 60 * 1000L;
	private static final long LATEST_100_WORK_MS = 90 * 1000L;
	private static final long LATEST_100_PAUSE_MS = 90 * 1000L;
	private static final int LATEST_100_LIMIT = 100;

	private volatile Thread latestMetadataFetchThread;
	private volatile boolean latestMetadataFetchThreadStarted = false;

	private long lastDataFetchTime = 0L;
	private static long DATA_FETCH_INTERVAL = 1 * 60 * 1000L;

	private long lastCacheCleanupTime = 0L;
	private static long CACHE_CLEANUP_INTERVAL = 1 * 60 * 1000L; // Clean up once per minute

	private static ArbitraryDataManager instance;
	private final Object peerDataLock = new Object();

	private volatile boolean isStopping = false;

	/**
	 * Map to keep track of cached arbitrary transaction resources.
	 * When an item is present in this list with a timestamp in the future, we won't invalidate
	 * its cache when serving that data. This reduces the amount of database lookups that are needed.
	 */
	private Map<String, Long> arbitraryDataCachedResources = Collections.synchronizedMap(new HashMap<>());

	/**
	 * The amount of time to cache a data resource before it is invalidated
	 */
	private static long ARBITRARY_DATA_CACHE_TIMEOUT = 60 * 60 * 1000L; // 60 minutes



	private ArbitraryDataManager() {
	}

	public static ArbitraryDataManager getInstance() {
		if (instance == null)
			instance = new ArbitraryDataManager();

		return instance;
	}

	@Override
	public void run() {
		Thread.currentThread().setName("Arbitrary Data Manager");
		Thread.currentThread().setPriority(NORM_PRIORITY);

		// Create data directory in case it doesn't exist yet
		this.createDataDirectory();

		try {
			// Wait for node to finish starting up and making connections
			Thread.sleep(2 * 60 * 1000L);

			// Start concurrent "latest 100" metadata fetcher (runs 5 min after startup, then 90s work / 30s pause)
			startLatest100MetadataFetchThread();

			// Start the local metadata cache repair sweep on its own thread. It only needs the
			// database and the local data directory, so it should not be paced by the network
			// metadata fetch that shares this thread.
			startMetadataRepairThread();

			while (!isStopping) {
				Thread.sleep(2000);

				// Don't run if QDN is disabled
				if (!Settings.getInstance().isQdnEnabled()) {
					Thread.sleep(60 * 60 * 1000L);
					continue;
				}

				Long now = NTP.getTime();
				if (now == null) {
					continue;
				}

				// Needs a mutable copy of the unmodifiableList
				List<Peer> peers = NetworkData.getInstance().getImmutableHandshakedPeers().stream()
                        .collect(Collectors.toList());

				// Disregard peers that have "misbehaved" recently
				peers.removeIf(Controller.hasMisbehaved);

				// Don't fetch data if we don't have enough up-to-date peers
				if (peers.size() < Settings.getInstance().getMinBlockchainPeers()) {
					continue;
				}

			// Fetch metadata
			if (NTP.getTime() - lastMetadataFetchTime >= METADATA_FETCH_INTERVAL) {
				LOGGER.info("FETCH ALL METADATA");
				this.fetchAllMetadata();
				lastMetadataFetchTime = NTP.getTime();
			}



			// Check if we need to fetch any data
			if (NTP.getTime() - lastDataFetchTime < DATA_FETCH_INTERVAL) {
				// Nothing to do yet
				continue;
			}

				// In case the data directory has been deleted...
				this.createDataDirectory();

				// Fetch data according to storage policy
				switch (Settings.getInstance().getStoragePolicy()) {
					case FOLLOWED:
					case FOLLOWED_OR_VIEWED:
						this.processNames();
						break;

					case ALL:
						this.processAll();
						break;

					case NONE:
					case VIEWED:
					default:
						// Nothing to fetch in advance
						Thread.sleep(60000);
						break;
				}

				lastDataFetchTime = NTP.getTime();
			}
		} catch (InterruptedException e) {
			// Fall-through to exit thread...
		}
	}

	public void shutdown() {
		isStopping = true;
		if (latestMetadataFetchThread != null) {
			latestMetadataFetchThread.interrupt();
		}
		if (metadataRepairThread != null) {
			metadataRepairThread.interrupt();
		}
		this.interrupt();
	}

	private void processNames() throws InterruptedException {
		Settings settings = Settings.getInstance();
		for (String name : ListUtils.mirroredNames()) {
			if (settings.getMirroringManager().shouldScan(name, settings.getStoragePolicy()))
				this.fetchAndProcessTransactions(name);
		}
	}

	private void processAll() throws InterruptedException {
		this.fetchAndProcessTransactions(null);
	}

	private void fetchAndProcessTransactions(String name) throws InterruptedException {
		ArbitraryDataStorageManager storageManager = ArbitraryDataStorageManager.getInstance();

		// Paginate queries when fetching arbitrary transactions
		final int limit = 100;
		int offset = 0;

		MirroringPlan plan = null;
		var mirroring = Settings.getInstance().getMirroringManager();
		List<ArbitraryTransactionDataHashWrapper> allArbitraryTransactionsInDescendingOrder;

		try {
			if (name == null) {
				try (final Repository repository = RepositoryManager.getRepository()) {
					allArbitraryTransactionsInDescendingOrder = repository.getArbitraryRepository()
							.getArbitraryTransactionSignaturesLite();
				}
			} else {
				List<ArbitraryTransactionData> history;
				try (final Repository repository = RepositoryManager.getRepository()) {
					history = repository.getArbitraryRepository().getLatestArbitraryTransactionsByName(name);
				}
				plan = mirroring.budgetPlan(name, history);
				var candidates = history.stream();
				if (plan != null)
					candidates = candidates.filter(plan::selected);
				allArbitraryTransactionsInDescendingOrder = candidates
						.map(tx -> new ArbitraryTransactionDataHashWrapper(tx.getSignature(), tx.getService().value,
								tx.getName(), tx.getIdentifier(), tx.getMetadataHash(), tx.getTimestamp())).toList();
			}
		} catch( Exception e) {
			LOGGER.error(e.getMessage(), e);
			allArbitraryTransactionsInDescendingOrder = new ArrayList<>(0);
		}

		// collect processed transactions in a set to ensure outdated data transactions do not get fetched
		Set<ArbitraryTransactionDataHashWrapper> processedTransactions = new HashSet<>();

		while (!isStopping && !mirroring.stale(name, plan)) {
			Thread.sleep(1000L);

			// Any arbitrary transactions we want to fetch data for?
			List<DataMonitorEvent> pendingEvents = new ArrayList<>();
			try (final Repository repository = RepositoryManager.getRepository()) {
			List<ArbitraryTransactionDataHashWrapper> wrappers = processLiteTransactionsForSignatures(limit, offset, allArbitraryTransactionsInDescendingOrder, processedTransactions);

			if (wrappers == null || wrappers.isEmpty()) {
					offset = 0;
					break;
				}
				offset += limit;

				// Loop through signatures and remove ones we don't need to process
				Iterator<ArbitraryTransactionDataHashWrapper> iterator = wrappers.iterator();
				while (iterator.hasNext()) {
					Thread.sleep(25L); // Reduce CPU usage
					ArbitraryTransactionDataHashWrapper wrapper = iterator.next();
					byte[] signature = wrapper.getSignature();

					ArbitraryTransaction arbitraryTransaction = fetchTransaction(repository, signature);
					if (arbitraryTransaction == null) {
						// Best not to process this one
						iterator.remove();
						continue;
					}
					ArbitraryTransactionData arbitraryTransactionData = (ArbitraryTransactionData) arbitraryTransaction.getTransactionData();

				// Skip transactions that we don't need to proactively store data for
				ArbitraryDataExamination arbitraryDataExamination = storageManager.shouldPreFetchData(repository, arbitraryTransactionData);
				if (!arbitraryDataExamination.isPass()) {
					iterator.remove();

					pendingEvents.add(
						new DataMonitorEvent(
							System.currentTimeMillis(),
							arbitraryTransactionData.getIdentifier(),
							arbitraryTransactionData.getName(),
							arbitraryTransactionData.getService().name(),
							arbitraryDataExamination.getNotes(),
							arbitraryTransactionData.getTimestamp(),
							arbitraryTransactionData.getTimestamp()
						)
					);
					continue;
				}

				// Remove transactions that we already have local data for
				if (hasLocalData(arbitraryTransaction)) {
					iterator.remove();
					pendingEvents.add(
						new DataMonitorEvent(
							System.currentTimeMillis(),
							arbitraryTransactionData.getIdentifier(),
							arbitraryTransactionData.getName(),
							arbitraryTransactionData.getService().name(),
							"already have local data, skipping",
							arbitraryTransactionData.getTimestamp(),
							arbitraryTransactionData.getTimestamp()
						)
					);
                    }
				}

			if (wrappers.isEmpty()) {
					continue;
				}

				// Pick one at random
				final int index = new Random().nextInt(wrappers.size());
				byte[] signature = wrappers.get(index).getSignature();

				if (signature == null) {
					continue;
				}

				// Check to see if we have had a more recent PUT
				ArbitraryTransactionData arbitraryTransactionData = ArbitraryTransactionUtils.fetchTransactionData(repository, signature);

				Optional<ArbitraryTransactionData> moreRecentPutTransaction = ArbitraryTransactionUtils.hasMoreRecentPutTransaction(repository, arbitraryTransactionData);

			if (moreRecentPutTransaction.isPresent()) {
				pendingEvents.add(
					new DataMonitorEvent(
						System.currentTimeMillis(),
						arbitraryTransactionData.getIdentifier(),
						arbitraryTransactionData.getName(),
						arbitraryTransactionData.getService().name(),
						"not fetching old data",
						arbitraryTransactionData.getTimestamp(),
						moreRecentPutTransaction.get().getTimestamp()
					)
				);
					// There is a more recent PUT transaction than the one we are currently processing.
					// When a PUT is issued, it replaces any layers that would have been there before.
					// Therefore any data relating to this older transaction is no longer needed and we
					// shouldn't fetch it from the network.
					continue;
				}

			if (name != null && !mirroring.reserve(arbitraryTransactionData, plan))
				continue;
			pendingEvents.add(
				new DataMonitorEvent(
					System.currentTimeMillis(),
					arbitraryTransactionData.getIdentifier(),
					arbitraryTransactionData.getName(),
					arbitraryTransactionData.getService().name(),
					"fetching data",
					arbitraryTransactionData.getTimestamp(),
					arbitraryTransactionData.getTimestamp()
				)
			);

			fetchData(arbitraryTransactionData);

			pendingEvents.add(
				new DataMonitorEvent(
					System.currentTimeMillis(),
					arbitraryTransactionData.getIdentifier(),
					arbitraryTransactionData.getName(),
					arbitraryTransactionData.getService().name(),
					"fetched data",
					arbitraryTransactionData.getTimestamp(),
					arbitraryTransactionData.getTimestamp()
				)
			);

		} catch (DataException e) {
			LOGGER.error("Repository issue when fetching arbitrary transaction data", e);
		} finally {
			pendingEvents.forEach(e -> EventBus.INSTANCE.notify(e));
		}
	}
}

	private void fetchAllMetadata() throws InterruptedException {
		ArbitraryDataStorageManager storageManager = ArbitraryDataStorageManager.getInstance();

		// Paginate queries when fetching arbitrary transactions
		final int limit = 100;
		int offset = 0;

		List<ArbitraryTransactionDataHashWrapper> allArbitraryTransactionsInDescendingOrder;

		try (final Repository repository = RepositoryManager.getRepository()) {
			allArbitraryTransactionsInDescendingOrder
					= repository.getArbitraryRepository()
						.getArbitraryTransactionSignaturesLite();
		} catch( Exception e) {
			LOGGER.error(e.getMessage(), e);
			allArbitraryTransactionsInDescendingOrder = new ArrayList<>(0);
		}

		// collect processed transactions in a set to ensure outdated data transactions do not get fetched
		Set<ArbitraryTransactionDataHashWrapper> processedTransactions = new HashSet<>();

		while (!isStopping) {
			final int minSeconds = 3;
			final int maxSeconds = 10;
			final int randomSleepTime = new Random().nextInt((maxSeconds - minSeconds + 1)) + minSeconds;
			Thread.sleep(randomSleepTime * 1000L);

			// Any arbitrary transactions we want to fetch data for?
			DataMonitorEvent pendingEvent = null;
			try {
				List<ArbitraryTransactionDataHashWrapper> wrappers = processLiteTransactionsForSignatures(limit, offset, allArbitraryTransactionsInDescendingOrder, processedTransactions);

				if (wrappers == null || wrappers.isEmpty()) {
					offset = 0;
					break;
				}
				offset += limit;

				// Loop through wrappers and remove ones we don't need to process.
				// All fields needed for these checks are already in the wrapper — no DB calls required,
				// apart from the metadata cache row check which is a single primary key probe.
				// The repository is scoped to this filter pass only, so it isn't held across the
				// random sleep below.
				try (final Repository repository = RepositoryManager.getRepository()) {
					Iterator<ArbitraryTransactionDataHashWrapper> iterator = wrappers.iterator();
					while (iterator.hasNext()) {
						Thread.sleep(25L); // Reduce CPU usage
						ArbitraryTransactionDataHashWrapper wrapper = iterator.next();

						// Skip transactions that are blocked
						if (ListUtils.isNameBlocked(wrapper.getName())) {
							iterator.remove();
							continue;
						}

						// The search API reads ArbitraryMetadataCache, so a metadata row is the real
						// "up to date" signal. A metadata file on disk is not sufficient: a resource can
						// have the file locally yet no cache row (restored/migrated data directory, or
						// rows lost during a previous run), in which case the file check below would skip
						// it forever and its search results would keep omitting `metadata`.
						if (hasMetadataCacheRow(repository, wrapper.getService(), wrapper.getName(), wrapper.getIdentifier(),
								wrapper.getSignature(), wrapper.getMetadataHash())) {
							// Genuinely up to date - nothing to do
							iterator.remove();
						} else if (hasLocalMetadata(wrapper.getSignature(), wrapper.getMetadataHash())) {
							// File is here but the DB row is missing - repair locally, no network traffic
							boolean onlyHashMissing = isMetadataHashOnlyMissing(repository, wrapper.getService(),
									wrapper.getName(), wrapper.getIdentifier());
							if (healMetadataCacheRow(repository, wrapper)) {
								if (onlyHashMissing) {
									// Legacy rows are valid apart from the missing hash, which is
									// backfilled on first use; not a problem worth a warning.
									LOGGER.debug("Backfilled metadata hash for {}/{}/{}",
											wrapper.getName(), wrapper.getService(), wrapper.getIdentifier());
								} else {
									LOGGER.warn("Repaired metadata cache row for {}/{}/{} (local metadata file exists but ArbitraryMetadataCache row was missing or stale)",
											wrapper.getName(), wrapper.getService(), wrapper.getIdentifier());
								}
							}
							iterator.remove();
						}
						// else: leave it in the list so the existing network fetch runs as before
					}
				}

				if (wrappers.isEmpty()) {
					continue;
				}

				// Pick one at random
				final int index = new Random().nextInt(wrappers.size());
				ArbitraryTransactionDataHashWrapper selected = wrappers.get(index);

				// Build the resource descriptor from the wrapper — no extra DB call needed
				ArbitraryDataResource resource = new ArbitraryDataResource(
						selected.getName(),
						ArbitraryDataFile.ResourceIdType.NAME,
						Service.valueOf(selected.getService()),
						selected.getIdentifier()
				);

			// Ask our connected peers if they have metadata for this resource
			LOGGER.info("fetchAllMetadata: attempting fetch for {}/{}/{}", 
			selected.getName(), 
			Service.valueOf(selected.getService()).name(), 
			selected.getIdentifier());
			ArbitraryMetadataManager.getInstance().fetchMetadata(resource, true);


			pendingEvent = new DataMonitorEvent(
				System.currentTimeMillis(),
				selected.getIdentifier(),
				selected.getName(),
				Service.valueOf(selected.getService()).name(),
				"fetched metadata",
				selected.getTimestamp(),
				selected.getTimestamp()
			);
		} catch (InterruptedException e) {
			// Thread interrupted during shutdown - restore interrupt status and exit
			Thread.currentThread().interrupt();
			return;
		} catch (Exception e) {
			LOGGER.error(e.getMessage(), e);
		} finally {
			if (pendingEvent != null) EventBus.INSTANCE.notify(pendingEvent);
		}
	}
}

	/**
	 * Starts the local metadata cache repair sweep as an independent thread.
	 * <p>
	 * The sweep shares nothing with the network metadata fetch except the stop flag, but when it was
	 * driven from the main loop it only ran in the gap between {@code fetchAllMetadata()} calls.
	 * That method walks transactions sequentially and can block for minutes, so the sweep was
	 * getting a couple of batches per cycle and the backlog took hours to clear. Repair is entirely
	 * local - a metadata file already on disk plus a single batched upsert - so it is safe to run
	 * concurrently, and it now gets its full allocation every cycle.
	 */
	private void startMetadataRepairThread() {
		synchronized (this) {
			if (metadataRepairThreadStarted) {
				return;
			}
			metadataRepairThreadStarted = true;
		}
		metadataRepairThread = new Thread(() -> {
			Thread.currentThread().setName("Arbitrary Metadata Repair");
			Thread.currentThread().setPriority(NORM_PRIORITY);
			try {
				// Wait for the node to finish starting up and making connections, matching the
				// delay the rest of this manager observes before touching the network.
				Thread.sleep(2 * 60 * 1000L);

				while (!isStopping) {
					if (!Settings.getInstance().isQdnEnabled()) {
						Thread.sleep(METADATA_REPAIR_INTERVAL);
						continue;
					}

					this.metadataRepairCycleRunning = true;
					try {
						final int repaired = repairMissingMetadataCacheRows(
								METADATA_REPAIR_BATCH_LIMIT, METADATA_REPAIR_MAX_BATCHES);
						if (repaired > 0) {
							LOGGER.info("Metadata cache repair wrote {} row(s) this cycle", repaired);
						}
					} catch (Exception e) {
						LOGGER.error("Unable to run targeted metadata cache repair", e);
					} finally {
						this.metadataRepairCycleRunning = false;
					}

					Thread.sleep(METADATA_REPAIR_INTERVAL);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		});
		metadataRepairThread.start();
	}

	/** Starts the concurrent "latest 100" metadata fetch thread once (5 min delay, then 90s work / 30s pause). */
	private void startLatest100MetadataFetchThread() {
		synchronized (this) {
			if (latestMetadataFetchThreadStarted) {
				return;
			}
			latestMetadataFetchThreadStarted = true;
		}
		latestMetadataFetchThread = new Thread(() -> {
			Thread.currentThread().setName("Arbitrary Latest-100 Metadata");
			Thread.currentThread().setPriority(NORM_PRIORITY);
			try {
				Thread.sleep(LATEST_100_INITIAL_DELAY_MS);
				while (!isStopping) {
					try {
						fetchLatest100MetadataBurst();
					} catch (Exception e) {
						LOGGER.error("Error in latest-100 metadata burst", e);
					}
					Thread.sleep(LATEST_100_PAUSE_MS);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		});
		latestMetadataFetchThread.start();
	}

	/**
	 * Fetches metadata for as many recent transactions as possible within 90 seconds.
	 * Builds the candidate list once per burst, then works through it sequentially.
	 */
	private void fetchLatest100MetadataBurst() throws InterruptedException {
		if (!Settings.getInstance().isQdnEnabled()) {
			return;
		}
		List<Peer> peers = NetworkData.getInstance().getImmutableHandshakedPeers().stream()
				.collect(Collectors.toList());
		peers.removeIf(Controller.hasMisbehaved);
		if (peers.size() < Settings.getInstance().getMinBlockchainPeers()) {
			return;
		}

		final long deadline = System.currentTimeMillis() + LATEST_100_WORK_MS;

		// Build the candidate list once for this burst
		List<ArbitraryTransactionDataHashWrapper> candidates = new ArrayList<>();
		try (final Repository repository = RepositoryManager.getRepository()) {
			List<ArbitraryTransactionDataHashWrapper> recent = repository.getArbitraryRepository()
					.getLatestArbitraryMetadataCandidates(LATEST_100_LIMIT);
			// Results are ordered by created_when DESC, so first occurrence of each resource key is the most recent
			Set<String> seenResources = new HashSet<>();
			for (ArbitraryTransactionDataHashWrapper txData : recent) {
				if (isStopping) break;
				try {
					// Deduplicate before the metadata-hash check: a latest transaction that withdrew
					// metadata must still claim the resource key, otherwise the next older transaction
					// with a hash is mistaken for the latest and its withdrawn metadata is fetched again.
					String nameForKey = txData.getName() == null ? "" : txData.getName().toLowerCase(Locale.ROOT);
					String resourceKey = nameForKey + "/" + txData.getService() + "/"
							+ ArbitraryResourceCache.toStoredIdentifier(txData.getIdentifier());
					if (!seenResources.add(resourceKey)) continue;
					if (txData.getMetadataHash() == null) continue;
					if (ListUtils.isNameBlocked(txData.getName())) {
						continue;
					}

					// A cached metadata row is the real "up to date" signal (see fetchAllMetadata),
					// but only when the file for the latest metadata hash is also local.
					if (hasMetadataCacheRow(repository, txData.getService(), txData.getName(),
							txData.getIdentifier(), txData.getSignature(), txData.getMetadataHash())) {
						continue;
					}

					if (hasLocalMetadata(txData.getSignature(), txData.getMetadataHash())) {
						// File is here but the DB row is missing - repair locally instead of refetching
						boolean onlyHashMissing = isMetadataHashOnlyMissing(repository, txData.getService(),
								txData.getName(), txData.getIdentifier());
						if (healMetadataCacheRow(repository, txData)) {
							if (onlyHashMissing) {
								// Legacy rows are valid apart from the missing hash, which is
								// backfilled on first use; not a problem worth a warning.
								LOGGER.debug("Backfilled metadata hash for {}/{}/{}",
										txData.getName(), txData.getService(), txData.getIdentifier());
							} else {
								// WARN rather than INFO: this is a detected inconsistency between the local
								// data directory and the database, not routine progress. It is repaired
								// promptly, but a flood of these means the write path is failing and the log
								// should say so without the operator having to enable debug logging.
								LOGGER.warn("Repaired metadata cache row for {}/{}/{} (local metadata file exists but ArbitraryMetadataCache row was missing or stale)",
										txData.getName(), txData.getService(), txData.getIdentifier());
							}
						}
						continue;
					}
					candidates.add(txData);
				} catch (Exception e) {
					// skip this entry
				}
			}
		} catch (Exception e) {
			LOGGER.error("Repository issue building latest-100 metadata candidates", e);
			return;
		}

		if (candidates.isEmpty()) {
			return;
		}


		for (ArbitraryTransactionDataHashWrapper txData : candidates) {
			if (isStopping || System.currentTimeMillis() >= deadline) break;

			Thread.sleep(200L);

			try {
				fetchMetadataForBurst(txData);
			} catch (Exception e) {
				// One bad candidate must not abort the rest of the burst
				LOGGER.debug("Unable to fetch metadata for {}/{}/{}: {}",
						txData.getName(), txData.getService(), txData.getIdentifier(), e.getMessage());
				continue;
			}

			Service service = Service.valueOf(txData.getService());
			if (service != null) {
				EventBus.INSTANCE.notify(
						new DataMonitorEvent(
								System.currentTimeMillis(),
								txData.getIdentifier(),
								txData.getName(),
								service.name(),
								"fetched metadata (latest-100)",
								txData.getTimestamp(),
								txData.getTimestamp()
						)
				);
			}
		}
	}

	private static List<byte[]> processTransactionsForSignatures(
			int limit,
			int offset,
			List<ArbitraryTransactionData> transactionsInDescendingOrder,
			Set<ArbitraryTransactionDataHashWrapper> processedTransactions) {
		// these transactions are in descending order, latest transactions come first
		List<ArbitraryTransactionData> transactions
				= transactionsInDescendingOrder.stream()
					.skip(offset)
					.limit(limit)
					.collect(Collectors.toList());

		// wrap the transactions, so they can be used for hashing and comparing
		// Class ArbitraryTransactionDataHashWrapper supports hashCode() and equals(...) for this purpose
		List<ArbitraryTransactionDataHashWrapper> wrappedTransactions
				= transactions.stream()
					.map(transaction -> new ArbitraryTransactionDataHashWrapper(transaction))
					.collect(Collectors.toList());

		// create a set of wrappers and populate it first to last, so that all outdated transactions get rejected
		Set<ArbitraryTransactionDataHashWrapper> transactionsToProcess = new HashSet<>(wrappedTransactions.size());
		for(ArbitraryTransactionDataHashWrapper wrappedTransaction : wrappedTransactions) {
			transactionsToProcess.add(wrappedTransaction);
		}

		// remove the matches for previously processed transactions,
		// because these transactions have had updates that have already been processed
		transactionsToProcess.removeAll(processedTransactions);

		// add to processed transactions to compare and remove matches from future processing iterations
		processedTransactions.addAll(transactionsToProcess);

		List<byte[]> signatures
				= transactionsToProcess.stream()
					.map(transactionToProcess -> transactionToProcess.getData()
					.getSignature())
					.collect(Collectors.toList());

		return signatures;
	}

	/**
	 * Lightweight variant of {@link #processTransactionsForSignatures} that operates on
	 * pre-built {@link ArbitraryTransactionDataHashWrapper} instances loaded by
	 * {@code getArbitraryTransactionSignaturesLite()}.  Each wrapper carries only
	 * (signature, service, name, identifier), avoiding the memory cost of full
	 * {@link ArbitraryTransactionData} objects for the entire transaction set.
	 */
	private static List<ArbitraryTransactionDataHashWrapper> processLiteTransactionsForSignatures(
			int limit,
			int offset,
			List<ArbitraryTransactionDataHashWrapper> transactionsInDescendingOrder,
			Set<ArbitraryTransactionDataHashWrapper> processedTransactions) {
		List<ArbitraryTransactionDataHashWrapper> page = transactionsInDescendingOrder.stream()
				.skip(offset)
				.limit(limit)
				.collect(Collectors.toList());

		// HashSet deduplicates by (service, name, identifier); since the list is DESC the first
		// occurrence of each resource key is always the latest transaction for that resource.
		Set<ArbitraryTransactionDataHashWrapper> transactionsToProcess = new HashSet<>(page.size());
		for (ArbitraryTransactionDataHashWrapper wrapper : page) {
			transactionsToProcess.add(wrapper);
		}

		transactionsToProcess.removeAll(processedTransactions);
		processedTransactions.addAll(transactionsToProcess);

		return transactionsToProcess.stream()
				.filter(w -> w.getSignature() != null)
				.collect(Collectors.toList());
	}

	private ArbitraryTransaction fetchTransaction(final Repository repository, byte[] signature) {
		try {
			TransactionData transactionData = repository.getTransactionRepository().fromSignature(signature);
			if (!(transactionData instanceof ArbitraryTransactionData))
				return null;

			return new ArbitraryTransaction(repository, transactionData);

		} catch (DataException e) {
			return null;
		}
	}

	private boolean hasLocalData(ArbitraryTransaction arbitraryTransaction) {
		try {
			return arbitraryTransaction.isDataLocal();

		} catch (DataException e) {
			LOGGER.error("Repository issue when checking arbitrary transaction's data is local", e);
			return true; // Assume true for now, to avoid network spam on error
		}
	}

	/**
	 * Whether the resource cache is fully up to date for this transaction's metadata.
	 * <p>
	 * A row alone is not enough: the latest transaction's metadata hash can point at a newer
	 * metadata file than the one the row was built from. The file for the latest hash must also be
	 * local, otherwise the network fetch path is allowed to run.
	 * <p>
	 * When the latest transaction has no metadata hash there is nothing to cache, so this returns
	 * {@code true} to mean "nothing missing". On a repository error it also returns {@code true},
	 * matching {@link #hasLocalMetadata(byte[], byte[])}'s existing conservative behaviour of
	 * avoiding network traffic when the state cannot be determined.
	 */
	private boolean hasMetadataCacheRow(final Repository repository, int service, String name, String identifier,
			byte[] signature, byte[] metadataHash) {
		if (metadataHash == null) {
			// This transaction doesn't have metadata associated with it, so nothing can be missing
			return true;
		}
		Service serviceEnum = Service.valueOf(service);
		if (serviceEnum == null) {
			// Unsupported service - it is never cached, so there is nothing for us to repair
			return true;
		}
		try {
			if (!repository.getArbitraryRepository()
					.hasArbitraryMetadata(serviceEnum, name, identifier, metadataHash)) {
				return false;
			}
		} catch (DataException e) {
			LOGGER.error("Repository issue when checking arbitrary metadata cache row", e);
			return true; // Assume true for now, to avoid network spam on error
		}
		// Row exists and matches the latest hash, but the file may still need to be on disk for
		// readers that use the local metadata file. Only treat it as up to date when both match.
		return hasLocalMetadata(signature, metadataHash);
	}

	/**
	 * Whether the usable metadata cache row for this resource is only missing its metadata hash.
	 * Such rows predate hash tracking and are backfilled quietly rather than logged as repairs.
	 */
	private boolean isMetadataHashOnlyMissing(final Repository repository, int service, String name,
			String identifier) {
		Service serviceEnum = Service.valueOf(service);
		if (serviceEnum == null)
			return false;
		try {
			return repository.getArbitraryRepository()
					.hasArbitraryMetadataWithMissingHash(serviceEnum, name, identifier);
		} catch (DataException e) {
			LOGGER.debug("Repository issue when checking arbitrary metadata hash for {}/{}/{}: {}",
					name, service, identifier, e.getMessage());
			return false;
		}
	}

	private boolean hasMetadataCacheRow(final Repository repository, ArbitraryTransactionData transactionData) {
		if (transactionData.getService() == null) {
			// Unsupported service - it is never cached
			return true;
		}
		return hasMetadataCacheRow(repository, transactionData.getService().value, transactionData.getName(),
				transactionData.getIdentifier(), transactionData.getSignature(), transactionData.getMetadataHash());
	}

	/**
	 * Repairs missing {@code ArbitraryMetadataCache} rows using a keyed anti-join rather than the
	 * sequential walk in {@link #fetchAllMetadata()}.
	 * <p>
	 * The sequential walk paginates every arbitrary transaction newest-first and sleeps briefly
	 * between rows to stay polite. That is fine for topping up a handful of recent resources, but it
	 * cannot clear a large backlog: the missing rows on a restored data directory number in the tens
	 * of thousands, while the walk only reaches a window at the newest end of the table. Resources
	 * older than that window are therefore never reached, which is exactly what leaves long-lived
	 * resources permanently without metadata.
	 * <p>
	 * This method asks the database which resources are missing a metadata row and have a metadata
	 * hash on their latest transaction, then queues each one whose metadata file is already on disk.
	 * Both the lookup and the repair are local, so no network traffic is generated.
	 * <p>
	 * Batches advance with a keyset cursor over
	 * {@code (created_when, name, identifier, service)}. That matters for resources whose metadata
	 * file is not held locally: those can never be repaired, so without a cursor they would occupy
	 * a slot at the top of every batch and the backlog behind them would never be reached.
	 * <p>
	 * Each batch is repaired inline and committed once, rather than being handed to the cache
	 * manager's queue. That queue rewrites the resource row and its status as well and commits twice
	 * per resource, which measures at roughly nine rows a second - far slower than the backlog can
	 * grow, so a queued sweep can never converge. A missing metadata row needs neither of those
	 * writes: the resource row and status are already correct and the metadata file is already on
	 * disk, so it can be repaired with a single upsert, and a whole batch of them in one commit.
	 *
	 * @param batchLimit maximum number of resources to examine per batch
	 * @param maxBatches maximum number of batches to run in this call
	 * @return number of metadata rows written
	 */
	private int repairMissingMetadataCacheRows(int batchLimit, int maxBatches) {
		// A finished sweep is only re-run after a long quiet period. Calling it every 30 seconds
		// meant the complete keyset walk restarted from the newest resource for no benefit.
		final long nowBeforeSweep = System.currentTimeMillis();
		if (this.metadataRepairSweepCompleted
				&& nowBeforeSweep - this.metadataRepairSweepCompletedAt < METADATA_REPAIR_RECHECK_INTERVAL) {
			return 0;
		}
		this.metadataRepairSweepCompleted = false;

		int repaired = 0;
		int examined = 0;

		// Resume where the previous cycle stopped rather than restarting from the newest end. See
		// metadataRepairCursor for why this is required for a backlog larger than one cycle.
		ArbitraryResourceCursor cursor = this.metadataRepairCursor;
		if (cursor == null) {
			cursor = loadMetadataRepairCursor();
			this.metadataRepairCursor = cursor;
		}
		final long sweepDeadline = System.currentTimeMillis() + METADATA_REPAIR_MAX_DURATION_MS;

		for (int batch = 0; batch < maxBatches && !isStopping; batch++) {
			// Yield to the rest of the manager after a bounded amount of work, so a large backlog is
			// walked across several short cycles instead of blocking this thread for a long time.
			if (System.currentTimeMillis() > sweepDeadline) {
				LOGGER.debug("Pausing metadata cache repair sweep after {} batch(es) to yield to other work", batch);
				break;
			}

			// The page is read once and serves both purposes: its repairable rows are candidates, and
			// its last row is the new cursor. Deriving the cursor from the page it came from is what
			// makes progress proportional to rows walked rather than rows returned - an earlier
			// version asked a separate query for "the next timestamp" and got the top of the page
			// back instead of the bottom, so each 1,000-row batch advanced by one row and re-read
			// 999 of them.
			final List<ArbitraryResourceRepairCandidate> page = findRepairCandidates(batchLimit, cursor);
			if (page == null) {
				// Repository issue, not end of data. Keep the cursor so the next cycle resumes
				// here; treating this as exhaustion would throw away a long walk over one
				// transient error.
				break;
			}
			if (page.isEmpty()) {
				// Genuinely exhausted: the next sweep (after the recheck interval) starts from the top again.
				this.metadataRepairCursor = null;
				clearPersistedMetadataRepairCursor();
				this.metadataRepairSweepCompleted = true;
				this.metadataRepairSweepCompletedAt = System.currentTimeMillis();
				break;
			}

			examined += page.size();

			// Advance past the whole page, whatever the repair outcome. This is what guarantees
			// forward progress across pages that contain nothing repairable.
			final ArbitraryResourceData last = page.get(page.size() - 1).resource;
			cursor = new ArbitraryResourceCursor(last.created, last.name, last.identifier, last.service.value);
			this.metadataRepairCursor = cursor;
			persistMetadataRepairCursor(cursor);

			final List<ArbitraryResourceRepairCandidate> candidates = new ArrayList<>();
			for (ArbitraryResourceRepairCandidate candidate : page) {
				// A row is repairable when it is missing/empty/stale and the latest transaction
				// advertises a hash to rebuild it from, or when the latest transaction withdrew
				// metadata and an old row needs removing.
				if ((candidate.needsRepair && candidate.latestMetadataHash != null) || candidate.needsRemoval) {
					candidates.add(candidate);
				}
			}

			final int batchRepaired = repairCandidatesInline(candidates);
			repaired += batchRepaired;

			if (!candidates.isEmpty()) {
				LOGGER.info("Targeted metadata cache repair batch {} examined {} candidate {} repaired {} (total examined {} / repaired {})",
						batch + 1, page.size(), candidates.size(), batchRepaired, examined, repaired);
			}
		}

		if (examined > 0) {
			LOGGER.info("Targeted metadata cache repair swept {} resource(s), repaired {}; cursor now {}",
					examined, repaired, this.metadataRepairCursor == null ? "(end of backlog)" : this.metadataRepairCursor);
		}

		// Publish the cycle's numbers for the admin API. Recorded here rather than in the caller so
		// that a cycle interrupted by shutdown still reports what it managed to do.
		final long now = System.currentTimeMillis();
		this.lastRepairCycleExamined = examined;
		this.lastRepairCycleRepaired = repaired;
		this.totalRepairExamined += examined;
		this.totalRepairRepaired += repaired;
		this.lastRepairCycleCompleted = now;
		if (repaired > 0) {
			this.lastMetadataRepairTime = now;
		}

		return repaired;
	}

	/**
		* Snapshot of the repair sweep's position and throughput, for the admin API.
		* <p>
		* A sweep can legitimately take hours on a large backlog, so the question an operator actually
		* asks is not "is it finished" but "is it moving". {@code lastCycleExamined} and
		* {@code lastCycleRepaired} answer that: both should be non-zero while a backlog exists, and
		* once {@code cursor} is {@code null} and the totals stop rising the sweep is idle.
		*/
	public ArbitraryResourceRepairProgress getMetadataRepairProgress() {
		final ArbitraryResourceCursor cursor = this.metadataRepairCursor;
		return new ArbitraryResourceRepairProgress(
				this.metadataRepairCycleRunning,
				cursor != null ? cursor.serialise() : null,
				this.lastRepairCycleExamined,
				this.lastRepairCycleRepaired,
				this.totalRepairExamined,
				this.totalRepairRepaired,
				this.lastRepairCycleCompleted,
				this.lastMetadataRepairTime);
	}

	/**
	 * Reads the metadata files for one batch of candidates and writes the resulting cache rows with
	 * a single commit.
	 * <p>
	 * Candidates whose metadata file is not held locally are skipped; they are left to the network
	 * fetch path rather than being fetched here. Reading a metadata file is cheap - they are a few
	 * hundred bytes of JSON - and entirely local, so unlike a network-backed repair it cannot stall
	 * the sweep.
	 *
	 * @param candidates resources found by {@link #findRepairCandidates(int, ArbitraryResourceCursor)}
	 * @return number of metadata rows written
	 */
	private int repairCandidatesInline(List<ArbitraryResourceRepairCandidate> candidates) {
		final List<ArbitraryResourceMetadata> metadataRows = new ArrayList<>();
		final List<ArbitraryResourceMetadata> metadataRowsToDelete = new ArrayList<>();

		// Build the batch with no database access at all. The metadata hash arrives with the
		// candidate row, and everything else this loop needs is a file read, so the repository is
		// only touched once at the end to write the batch. Re-querying the hash per row instead
		// costs a round-trip per resource, which dominated the sweep once the writes were batched.
		for (ArbitraryResourceRepairCandidate candidate : candidates) {
			if (isStopping) {
				break;
			}

			final ArbitraryResourceData resource = candidate.resource;

			if (candidate.needsRemoval) {
				if (resource.service != null && resource.name != null) {
					ArbitraryResourceMetadata staleMetadata = new ArbitraryResourceMetadata();
					staleMetadata.setArbitraryResourceData(resource);
					metadataRowsToDelete.add(staleMetadata);
				}
				continue;
			}

			final byte[] metadataHash = candidate.latestMetadataHash;
			if (metadataHash == null) {
				continue;
			}

			if (resource.service == null || resource.name == null || resource.latestSignature == null) {
				continue;
			}

			try {
				// Only repair what we can read locally. Everything else is the network path's job.
				final ArbitraryDataFile metadataFile =
						ArbitraryDataFile.fromHash(metadataHash, resource.latestSignature);
				if (metadataFile == null || !metadataFile.exists()) {
					continue;
				}

				final ArbitraryDataTransactionMetadata transactionMetadata =
						new ArbitraryDataTransactionMetadata(metadataFile.getFilePath());
				transactionMetadata.read();

				final ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
				metadata.setArbitraryResourceData(resource);
				metadata.setMetadataHash(metadataHash);
				metadata.setTitle(transactionMetadata.getTitle());
				metadata.setDescription(transactionMetadata.getDescription());
				metadata.setCategory(transactionMetadata.getCategory());
				metadata.setTags(transactionMetadata.getTags());

				// A row with no metadata at all is invisible to the resource search API, so writing
				// one would neither fix the symptom nor stop the resource reappearing in the next
				// batch. Any existing stale row must be removed instead. Resources with only a
				// description, tags or category are valid and must be repaired too.
				if (!metadata.hasMetadata()) {
					metadataRowsToDelete.add(metadata);
					continue;
				}

				metadataRows.add(metadata);
			} catch (DataException | IOException | RuntimeException e) {
				LOGGER.debug("Unable to repair metadata cache row for resource {}/{}/{}: {}",
						resource.name, resource.service.value, resource.identifier, e.getMessage());
			}
		}

		if (metadataRows.isEmpty() && metadataRowsToDelete.isEmpty()) {
			return 0;
		}

		try (final Repository repository = RepositoryManager.getRepository()) {
			int written = 0;
			if (!metadataRows.isEmpty()) {
				written = repository.getArbitraryRepository().saveArbitraryMetadataBatch(metadataRows);
			}
			if (!metadataRowsToDelete.isEmpty()) {
				repository.getArbitraryRepository().deleteArbitraryMetadataBatch(metadataRowsToDelete);
			}
			return written;
		} catch (DataException e) {
			LOGGER.error("Repository issue when repairing resources missing metadata cache rows", e);
			return 0;
		}
	}

	private Path metadataRepairCursorPath() {
		return Paths.get(Settings.getInstance().getDataPath(), METADATA_REPAIR_CURSOR_FILE);
	}

	/**
	 * Reads the persisted repair cursor, or {@code null} if there is none or it is unreadable.
	 * <p>
	 * An unreadable cursor is treated as "start from the top" rather than an error: the sweep then
	 * simply re-examines recent rows, which is wasteful but never incorrect.
	 */
	private ArbitraryResourceCursor loadMetadataRepairCursor() {
		try {
			Path path = metadataRepairCursorPath();
			if (!Files.exists(path)) {
				return null;
			}
			return ArbitraryResourceCursor.parse(Files.readString(path));
		} catch (IOException e) {
			LOGGER.debug("Ignoring unreadable metadata repair cursor: {}", e.getMessage());
			return null;
		}
	}

	private void persistMetadataRepairCursor(ArbitraryResourceCursor cursor) {
		if (cursor == null) {
			clearPersistedMetadataRepairCursor();
			return;
		}
		try {
			Files.writeString(metadataRepairCursorPath(), cursor.serialise());
		} catch (IOException e) {
			LOGGER.debug("Unable to persist metadata repair cursor: {}", e.getMessage());
		}
	}

	private void clearPersistedMetadataRepairCursor() {
		try {
			Files.deleteIfExists(metadataRepairCursorPath());
		} catch (IOException e) {
			LOGGER.debug("Unable to clear metadata repair cursor: {}", e.getMessage());
		}
	}

	/**
	 * Finds one batch of resources that advertise a metadata hash but have no metadata cache row.
	 * Reads one page of resources at or before {@code before}.
	 *
	 * @param limit maximum number of resources to return
	 * @param before keyset cursor: only resources before this position, or {@code null}
	 * @return the page, which may be empty when the table is exhausted, or {@code null} if the
	 *         repository could not be read. The distinction matters: an empty page means the sweep
	 *         is done and the cursor may be reset, whereas an error must leave the cursor alone.
	 */
	private List<ArbitraryResourceRepairCandidate> findRepairCandidates(int limit, ArbitraryResourceCursor before) {
		try (final Repository repository = RepositoryManager.getRepository()) {
			return repository.getArbitraryRepository()
					.getResourcesMissingMetadataCacheRow(limit, before);
		} catch (DataException e) {
			LOGGER.error("Repository issue when finding resources missing metadata cache rows", e);
			return null;
		}
	}

	/**
	 * Repairs a missing {@code ArbitraryMetadataCache} row for a single resource whose metadata file
	 * is already present locally.
	 * <p>
	 * This is the burst fetcher's path. It writes just the metadata row, so no resource row or status
	 * rewrite is needed and no network traffic is generated - the same reasoning as
	 * {@link #repairCandidatesInline(List)}.
	 *
	 * @return true if a metadata row was actually written
	 */
	private boolean healMetadataCacheRow(final Repository repository, ArbitraryTransactionDataHashWrapper wrapper) {
		final Service service = Service.valueOf(wrapper.getService());
		if (service == null || wrapper.getName() == null) {
			return false;
		}

		try {
			final byte[] metadataHash = wrapper.getMetadataHash();
			if (metadataHash == null) {
				return false;
			}

			final ArbitraryDataFile metadataFile = ArbitraryDataFile.fromHash(metadataHash, wrapper.getSignature());
			if (metadataFile == null || !metadataFile.exists()) {
				return false;
			}

			final ArbitraryDataTransactionMetadata transactionMetadata =
					new ArbitraryDataTransactionMetadata(metadataFile.getFilePath());
			transactionMetadata.read();

			// Resolve the resource row so the metadata row uses the canonical spelling of the
			// name. The transaction may carry a differently-cased name after a rename, and the
			// metadata table's foreign key only matches the resource row's exact name.
			final ArbitraryResourceData resource = repository.getArbitraryRepository()
					.getArbitraryResource(service, wrapper.getName(), wrapper.getIdentifier());
			if (resource == null) {
				return false;
			}

			final ArbitraryResourceMetadata metadata = new ArbitraryResourceMetadata();
			metadata.setArbitraryResourceData(resource);
			metadata.setMetadataHash(metadataHash);
			metadata.setTitle(transactionMetadata.getTitle());
			metadata.setDescription(transactionMetadata.getDescription());
			metadata.setCategory(transactionMetadata.getCategory());
			metadata.setTags(transactionMetadata.getTags());

			if (!metadata.hasMetadata()) {
				// The latest metadata file is local but carries no searchable fields. Any old row
				// is stale and must go, otherwise the previous title stays in search results.
				// Batch delete checks for an existing row and commits only when it removed one.
				repository.getArbitraryRepository()
						.deleteArbitraryMetadataBatch(Collections.singletonList(metadata));
				return false;
			}

			final int written = repository.getArbitraryRepository()
					.saveArbitraryMetadataBatch(Collections.singletonList(metadata));

			return written > 0;
		} catch (DataException | IOException | RuntimeException e) {
			LOGGER.warn("Unable to repair metadata cache row for resource {}/{}/{}: {}", wrapper.getName(),
					wrapper.getService(), wrapper.getIdentifier(), e.getMessage());
			return false;
		}
	}

	private boolean hasLocalMetadata(byte[] signature, byte[] metadataHash) {
		if (metadataHash == null) {
			return true;
		}
		try {
			ArbitraryDataFile metadataFile = ArbitraryDataFile.fromHash(metadataHash, signature);
			return metadataFile != null && metadataFile.exists();
		} catch (DataException e) {
			LOGGER.error("Repository issue when checking arbitrary transaction's metadata is local", e);
			return true; // Assume true for now, to avoid network spam on error
		}
	}

	private boolean hasLocalMetadata(ArbitraryTransaction arbitraryTransaction) {
		try {
			ArbitraryTransactionData arbitraryTransactionData = (ArbitraryTransactionData) arbitraryTransaction.getTransactionData();
			byte[] signature = arbitraryTransactionData.getSignature();
			byte[] metadataHash = arbitraryTransactionData.getMetadataHash();

			if (metadataHash == null) {
				// This transaction doesn't have metadata associated with it, so return true to indicate that we have everything
				return true;
			}

			ArbitraryDataFile metadataFile = ArbitraryDataFile.fromHash(metadataHash, signature);

			return metadataFile != null && metadataFile.exists();

		} catch (DataException e) {
			LOGGER.error("Repository issue when checking arbitrary transaction's metadata is local", e);
			return true; // Assume true for now, to avoid network spam on error
		}
	}

	// Entrypoint to request new data from peers
	public boolean fetchData(ArbitraryTransactionData arbitraryTransactionData) {
		return ArbitraryDataFileListManager.getInstance().fetchArbitraryDataFileList(arbitraryTransactionData);
	}

	// Entrypoint to request new metadata from peers
	public ArbitraryDataTransactionMetadata fetchMetadata(ArbitraryTransactionData arbitraryTransactionData) {

		if (arbitraryTransactionData.getService() == null) {
			// Can't fetch metadata without a valid service
			return null;
		}

		ArbitraryDataResource resource = new ArbitraryDataResource(
				arbitraryTransactionData.getName(),
				ArbitraryDataFile.ResourceIdType.NAME,
				arbitraryTransactionData.getService(),
				arbitraryTransactionData.getIdentifier()
		);
		return ArbitraryMetadataManager.getInstance().fetchMetadata(resource, true);
	}

	// Entrypoint to request metadata using burst-specific rate limits (separate counter, less restrictive)
	public ArbitraryDataTransactionMetadata fetchMetadataForBurst(ArbitraryTransactionData arbitraryTransactionData) {

		if (arbitraryTransactionData.getService() == null) {
			return null;
		}

		ArbitraryDataResource resource = new ArbitraryDataResource(
				arbitraryTransactionData.getName(),
				ArbitraryDataFile.ResourceIdType.NAME,
				arbitraryTransactionData.getService(),
				arbitraryTransactionData.getIdentifier()
		);
		return ArbitraryMetadataManager.getInstance().fetchMetadataForBurst(resource);
	}

	private ArbitraryDataTransactionMetadata fetchMetadataForBurst(ArbitraryTransactionDataHashWrapper transactionData) {
		Service service = Service.valueOf(transactionData.getService());
		if (service == null)
			return null;

		ArbitraryDataResource resource = new ArbitraryDataResource(
				transactionData.getName(),
				ArbitraryDataFile.ResourceIdType.NAME,
				service,
				transactionData.getIdentifier()
		);
		return ArbitraryMetadataManager.getInstance().fetchMetadataForBurst(resource);
	}


	// Useful methods used by other parts of the app

	public boolean isSignatureRateLimited(byte[] signature) {
		return ArbitraryDataFileListManager.getInstance().isSignatureRateLimited(signature);
	}

	public long lastRequestForSignature(byte[] signature) {
		return ArbitraryDataFileListManager.getInstance().lastRequestForSignature(signature);
	}


	// Arbitrary data resource cache

	public void cleanupRequestCache(Long now) {
		if (now == null) {
			return;
		}

		// Cleanup file list request caches
		ArbitraryDataFileListManager.getInstance().cleanupRequestCache(now);

		// Cleanup file request caches
		ArbitraryDataFileManager.getInstance().cleanupRequestCache(now);

		// Clean up metadata request caches
		ArbitraryMetadataManager.getInstance().cleanupRequestCache(now);

		// Clean up notification manager dedup caches
		NotificationManager.getInstance().cleanupOldEntries(now);
	}

	public boolean isResourceCached(ArbitraryDataResource resource) {
		if (resource == null) {
			return false;
		}
		String key = resource.getUniqueKey();

		// We don't have an entry for this resource ID, it is not cached
		if (this.arbitraryDataCachedResources == null) {
			return false;
		}
		if (!this.arbitraryDataCachedResources.containsKey(key)) {
			return false;
		}
		Long timestamp = this.arbitraryDataCachedResources.get(key);
		if (timestamp == null) {
			return false;
		}

		// If the timestamp has reached the timeout, we should remove it from the cache
		long now = NTP.getTime();
		if (now > timestamp) {
			this.arbitraryDataCachedResources.remove(key);
			return false;
		}

		// Current time hasn't reached the timeout, so treat it as cached
		return true;
	}

	public void addResourceToCache(ArbitraryDataResource resource) {
		if (resource == null) {
			return;
		}
		String key = resource.getUniqueKey();

		// Just in case
		if (this.arbitraryDataCachedResources == null) {
			this.arbitraryDataCachedResources = new HashMap<>();
		}

		Long now = NTP.getTime();
		if (now == null) {
			return;
		}

		// Set the timestamp to now + the timeout
		Long timestamp = NTP.getTime() + ARBITRARY_DATA_CACHE_TIMEOUT;
		this.arbitraryDataCachedResources.put(key, timestamp);
	}

	public void invalidateCache(ArbitraryTransactionData arbitraryTransactionData, boolean hasAllFiles) {
		if (arbitraryTransactionData.getName() != null && arbitraryTransactionData.getService() != null) {
			String resourceId = arbitraryTransactionData.getName().toLowerCase();
			Service service = arbitraryTransactionData.getService();
			String identifier = arbitraryTransactionData.getIdentifier();

			ArbitraryDataResource resource =
					new ArbitraryDataResource(resourceId, ArbitraryDataFile.ResourceIdType.NAME, service, identifier);
			String key = resource.getUniqueKey();
			LOGGER.trace("Clearing cache for {}...", resource);

			if (this.arbitraryDataCachedResources.containsKey(key)) {
				this.arbitraryDataCachedResources.remove(key);
			}

			// Also remove from the failed builds queue in case it previously failed due to missing chunks
			ArbitraryDataBuildManager buildManager = ArbitraryDataBuildManager.getInstance();
			if (buildManager.arbitraryDataFailedBuilds.containsKey(key)) {
				buildManager.arbitraryDataFailedBuilds.remove(key);
			}

			if( hasAllFiles ) {
				String signature58 = Base58.encode(arbitraryTransactionData.getSignature());

				// Remove from the signature requests list now that we have all files for this signature
				ArbitraryDataFileListManager.getInstance().removeFromSignatureRequests(signature58);
			}

			// Delete cached files themselves
			try {
				resource.deleteCache();
			} catch (IOException e) {
				LOGGER.info("Unable to delete cache for resource {}: {}", resource, e.getMessage());
			}
		}
	}

	private boolean createDataDirectory() {
		// Create the data directory if it doesn't exist
		String dataPath = Settings.getInstance().getDataPath();
		Path dataDirectory = Paths.get(dataPath);
		try {
			Files.createDirectories(dataDirectory);
		} catch (IOException e) {
			LOGGER.error("Unable to create data directory");
			return false;
		}
		return true;
	}

	public void onExpiredArbitraryTransaction(ArbitraryTransactionData arbitraryTransactionData) {
		if (arbitraryTransactionData.getName() == null) {
			// No name, so we don't care about this transaction
			return;
		}

		// Add to queue for update/deletion
		ArbitraryDataCacheManager.getInstance().addToUpdateQueue(arbitraryTransactionData,
				ArbitraryResourceDirtyData.ALL_DIRTY | ArbitraryResourceDirtyData.RESOURCE_EXPIRED);

	}

	public int getPowDifficulty() {
		return this.powDifficulty;
	}

}
