package org.qortal.controller.arbitrary;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.qortal.data.transaction.ArbitraryTransactionData;
import org.qortal.repository.Repository;
import org.qortal.repository.RepositoryManager;
import org.qortal.settings.Settings;
import org.qortal.utils.ListUtils;
import org.qortal.utils.NamedThreadFactory;

import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class MirroringWorker {

    private static final Logger LOGGER = LogManager.getLogger(MirroringWorker.class);

    private ScheduledExecutorService service
            = Executors.newScheduledThreadPool(2, new NamedThreadFactory("MirroringWorker", Thread.NORM_PRIORITY));

    private MirroringWorker() {

    }

    private static MirroringWorker instance;

    public static MirroringWorker getInstance() {

        if( instance == null ) {
            instance = new MirroringWorker();
        }

        return instance;
    }

    public void start() {

        // fetch arbitrary transactions from mirrored names from the last 100 blocks every 2 minutes
        service.scheduleWithFixedDelay(() -> fetch(OptionalInt.of(100)), 10, 2, TimeUnit.MINUTES);

        // fetch arbitrary transaction from mirrored names from any block every 24 hours
        service.scheduleWithFixedDelay(() -> fetch(OptionalInt.empty()), 4, 24, TimeUnit.HOURS);
    }

    private void fetch(OptionalInt limit) {

        try {
            // for each mirrored name, get arbitrary transactions, then examine those transactions before fetching
            for (String name : ListUtils.mirroredNames()) {
                if (!Settings.getInstance().getMirroringManager().shouldScan(name, Settings.getInstance().getStoragePolicy()))
                    continue;

                List<ArbitraryTransactionData> transactionsInReverseOrder;
                MirroringPlan plan;
                var manager = Settings.getInstance().getMirroringManager();
                boolean selective = Settings.getInstance().getStoragePolicy() != ArbitraryDataStorageManager.StoragePolicy.ALL;

                try {
                    List<ArbitraryTransactionData> latestArbitraryTransactionsByName;
                    final int blockHeightThreshold;
                    try (final Repository repository = RepositoryManager.getRepository()) {
                        latestArbitraryTransactionsByName = repository.getArbitraryRepository()
                                .getLatestArbitraryTransactionsByName(name);
                        blockHeightThreshold = limit.isPresent()
                                ? repository.getBlockRepository().getBlockchainHeight() - limit.getAsInt() : 0;
                    }

                    plan = selective ? manager.budgetPlan(name, latestArbitraryTransactionsByName) : null;
                    if (plan != null)
                        latestArbitraryTransactionsByName = latestArbitraryTransactionsByName.stream()
                                .filter(plan::selected).toList();

                    if (limit.isPresent()) {
                        transactionsInReverseOrder
                                = latestArbitraryTransactionsByName.stream()
                                .filter(tx -> tx.getBlockHeight() != null && tx.getBlockHeight() > blockHeightThreshold)
                                .collect(Collectors.toList());
                    } else {
                        transactionsInReverseOrder = latestArbitraryTransactionsByName;
                    }

                } catch (Exception e) {
                    LOGGER.error(e.getMessage(), e);
                    continue;
                }

                // collect process transaction hashes, so we don't fetch outdated transactions
                Set<ArbitraryTransactionDataHashWrapper> processedTransactions = new HashSet<>();

                ArbitraryDataStorageManager storageManager = ArbitraryDataStorageManager.getInstance();

                // for each arbitrary transaction for the mirrored name process, evaluate, fetch
                for (ArbitraryTransactionData arbitraryTransaction : transactionsInReverseOrder) {

                    if (manager.stale(name, plan))
                        break;
                    boolean examined = false;

                    try (final Repository repository = RepositoryManager.getRepository()) {

                        // if not processed
                        if (!processedTransactions.contains(new ArbitraryTransactionDataHashWrapper(arbitraryTransaction))) {
                            boolean isLocal = repository.getArbitraryRepository().isDataLocal(arbitraryTransaction.getSignature());

                            // if not local, then continue to evaluate
                            if (!isLocal) {

                                // evaluate fetching status for this transaction on this node
                                ArbitraryDataExamination examination = storageManager.shouldPreFetchData(repository, arbitraryTransaction);

                                // if the evaluation passed, then fetch
                                examined = examination.isPass();
                            }
                            // if locally stored, then nothing needs to be done

                            // add to processed transactions
                            processedTransactions.add(new ArbitraryTransactionDataHashWrapper(arbitraryTransaction));
                        }
                    }

                    // if passed examination for fetching, then fetch
                    if (examined && (!selective || manager.reserve(arbitraryTransaction, plan))) {
                        LOGGER.info("for {} on {}, fetching {}", name, arbitraryTransaction.getService(), arbitraryTransaction.getIdentifier());
                        boolean fetched = ArbitraryDataFileListManager.getInstance().fetchArbitraryDataFileList(arbitraryTransaction);

                        LOGGER.info("fetched = " + fetched);
                    }

                    // pause a second before moving on to another transaction
                    Thread.sleep(1000);
                }
            }
        } catch (Exception e) {
            LOGGER.error(e.getMessage(), e);
        }
    }
}
