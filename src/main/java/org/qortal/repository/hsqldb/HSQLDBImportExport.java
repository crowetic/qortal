package org.qortal.repository.hsqldb;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.qortal.data.account.MintingAccountData;
import org.qortal.data.crosschain.TradeBotData;
import org.qortal.repository.DataException;
import org.qortal.repository.Repository;
import org.qortal.settings.Settings;
import org.qortal.utils.Base58;
import org.qortal.utils.Triple;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

public class HSQLDBImportExport {

    private static final Logger LOGGER = LogManager.getLogger(HSQLDBImportExport.class);

    // Sequence snapshots without holding a file lock during database reads.
    private static final AtomicLong EXPORT_SEQUENCE = new AtomicLong();
    private static final Object TRADE_BACKUP_LOCK = new Object();
    private static final Object MINTING_BACKUP_LOCK = new Object();
    private static long lastCurrentExport;
    // Only retain per-trade ordering while snapshots overlap.
    private static final Map<String, Long> archiveVersions = new HashMap<>();
    private static int activeTradeExports;
    private static long lastMintingExport;

    public static void backupTradeBotStates(Repository repository, List<TradeBotData> additional) throws DataException {
        long sequence;
        synchronized (TRADE_BACKUP_LOCK) {
            sequence = EXPORT_SEQUENCE.incrementAndGet();
            activeTradeExports++;
        }
        try {
            Path directory = getExportDirectory(true);
            JSONArray current = new JSONArray();
            for (TradeBotData state : repository.getCrossChainRepository().getAllTradeBotData())
                current.put(state.toJson());
            if (additional != null) {
                for (TradeBotData state : additional)
                    current.put(state.toJson());
            }

            synchronized (TRADE_BACKUP_LOCK) {
                if (sequence > lastCurrentExport) {
                    writeBackup(directory.resolve("TradeBotStates.json"), "tradeBotStates", "current", current);
                    lastCurrentExport = sequence;
                }

                // An older export may still contain a trade that was never stored in the database.
                Path archive = directory.resolve("TradeBotStatesArchive.json");
                updateArchive(archive, current, sequence);
            }
        } catch (IOException e) {
            throw new DataException("Unable to export trade bot states from repository", e);
        } finally {
            synchronized (TRADE_BACKUP_LOCK) {
                if (--activeTradeExports == 0)
                    archiveVersions.clear();
            }
        }
        LOGGER.info("Exported sensitive/node-local data: trade bot states");
    }

    private static void writeBackup(Path path, String type, String dataset, JSONArray data) throws IOException {
        JSONObject wrapper = new JSONObject();
        wrapper.put("type", type);
        wrapper.put("dataset", dataset);
        wrapper.put("data", data);
        // Match the existing importer and legacy FileWriter encoding.
        AtomicBackup.replace(path, wrapper.toString(2).getBytes(Charset.defaultCharset()));
    }

    private static void updateArchive(Path archive, JSONArray current, long sequence) throws IOException {
        JSONArray previous = readArchive(archive);
        JSONArray merged = new JSONArray();
        Set<String> updated = new HashSet<>();
        for (int i = 0; i < current.length(); i++) {
            JSONObject state = current.getJSONObject(i);
            String key = state.getString("tradePrivateKey");
            if (sequence > archiveVersions.getOrDefault(key, 0L)) {
                updated.add(key);
                merged.put(state);
            }
        }
        for (int i = 0; i < previous.length(); i++) {
            JSONObject state = previous.getJSONObject(i);
            if (!updated.contains(state.getString("tradePrivateKey")))
                merged.put(state);
        }

        writeBackup(archive, "tradeBotStates", "archive", merged);
        if (activeTradeExports > 1)
            for (String key : updated)
                archiveVersions.put(key, sequence);
    }

    private static JSONArray readArchive(Path archive) throws IOException {
        byte[] original;
        try {
            original = Files.readAllBytes(archive);
        } catch (NoSuchFileException missing) {
            return new JSONArray();
        }

        try {
            String json = Charset.defaultCharset().newDecoder().decode(ByteBuffer.wrap(original)).toString();
            Triple<String, String, JSONArray> parsed = parseJSONString(json);
            if (!"tradeBotStates".equals(parsed.getA()) || !"archive".equals(parsed.getB()))
                throw new DataException("Unexpected trade archive format");

            JSONArray previous = parsed.getC();
            for (int i = 0; i < previous.length(); i++)
                previous.getJSONObject(i).getString("tradePrivateKey");
            return previous;
        } catch (CharacterCodingException | DataException | JSONException invalid) {
            // Keep the exact bytes for manual recovery. Never log the JSON or its values.
            Path preserved = archive.resolveSibling("TradeBotStatesArchive.damaged-" + UUID.randomUUID() + ".json");
            AtomicBackup.replace(preserved, original);
            LOGGER.warn("Invalid trade archive preserved at {}. Rebuilding from current states only.", preserved);
            return new JSONArray();
        }
    }

    public static void backupMintingAccounts(Repository repository) throws DataException {
        long sequence = EXPORT_SEQUENCE.incrementAndGet();
        Path directory = getExportDirectory(true);
        JSONArray current = new JSONArray();
        for (MintingAccountData account : repository.getAccountRepository().getMintingAccounts())
            current.put(account.toJson());

        try {
            synchronized (MINTING_BACKUP_LOCK) {
                if (sequence <= lastMintingExport)
                    return;
                writeBackup(directory.resolve("MintingAccounts.json"), "mintingAccounts", "current", current);
                lastMintingExport = sequence;
            }
        } catch (IOException e) {
            throw new DataException("Unable to export minting accounts from repository", e);
        }
        LOGGER.info("Exported sensitive/node-local data: minting accounts");
    }

    /* Utils */

    /**
     * Imports data from supplied file
     * Data type is loaded from the file itself, and if missing, TradeBotStates is assumed
     *
     * @param filename
     * @param repository
     * @throws DataException
     * @throws IOException
     */
    public static void importDataFromFile(String filename, Repository repository) throws DataException, IOException {
        importDataFromFile(filename, repository, false);
    }

    public static void reconcileDataFromFile(String filename, Repository repository) throws DataException, IOException {
        importDataFromFile(filename, repository, true);
    }

    private static void importDataFromFile(String filename, Repository repository, boolean reconcile) throws DataException, IOException {
        Path path = Paths.get(filename);
        if (!path.toFile().exists()) {
            throw new FileNotFoundException(String.format("File doesn't exist: %s", filename));
        }
        byte[] fileContents = Files.readAllBytes(path);
        if (fileContents == null) {
            throw new FileNotFoundException(String.format("Unable to read file contents: %s", filename));
        }

        LOGGER.info(String.format("Importing %s into repository ...", filename));

        String jsonString = new String(fileContents);
        Triple<String, String, JSONArray> parsedJSON = HSQLDBImportExport.parseJSONString(jsonString);
        if (parsedJSON.getA() == null || parsedJSON.getC() == null) {
            throw new DataException(String.format("Missing data when importing %s into repository", filename));
        }
        String type = parsedJSON.getA();
        JSONArray data = parsedJSON.getC();

        Iterator<Object> iterator = data.iterator();
        while(iterator.hasNext()) {
            JSONObject dataJsonObject = (JSONObject)iterator.next();

            if (type.equals("tradeBotStates")) {
                if (reconcile) {
                    byte[] key = Base58.decode(dataJsonObject.getString("tradePrivateKey"));
                    if (repository.getCrossChainRepository().getTradeBotData(key) != null
                            || repository.getCrossChainRepository().wasTradeBotDeleted(key)) continue;
                }
                HSQLDBImportExport.importTradeBotDataJSON(dataJsonObject, repository);
            }
            else if (type.equals("mintingAccounts")) {
                HSQLDBImportExport.importMintingAccountDataJSON(dataJsonObject, repository);
            }
            else {
                throw new DataException(String.format("Unrecognized data type when importing %s into repository", filename));
            }

        }
        LOGGER.info(String.format("Imported %s into repository from %s", type, filename));
    }

    private static void importTradeBotDataJSON(JSONObject tradeBotDataJson, Repository repository) throws DataException {
        TradeBotData tradeBotData = TradeBotData.fromJson(tradeBotDataJson);
        repository.getCrossChainRepository().save(tradeBotData);
    }

    private static void importMintingAccountDataJSON(JSONObject mintingAccountDataJson, Repository repository) throws DataException {
        MintingAccountData mintingAccountData = MintingAccountData.fromJson(mintingAccountDataJson);
        repository.getAccountRepository().save(mintingAccountData);
    }

    public static Path getExportDirectory(boolean createIfNotExists) throws DataException {
        Path backupPath = Paths.get(Settings.getInstance().getExportPath());

        if (createIfNotExists) {
            // Create the qortal-backup folder if it doesn't exist
            try {
                Files.createDirectories(backupPath);
            } catch (IOException e) {
                LOGGER.info(String.format("Unable to create %s folder", backupPath.toString()));
                throw new DataException(String.format("Unable to create %s folder", backupPath.toString()));
            }
        }

        return backupPath;
    }

    /**
     * Parses a JSON string and returns "data", "type", and "dataset" fields.
     * In the case of legacy JSON files with no type, they are assumed to be TradeBotStates archives,
     * as we had never implemented this for any other types.
     *
     * @param jsonString
     * @return Triple<String, String, JSONArray> (type, dataset, data)
     */
    public static Triple<String, String, JSONArray> parseJSONString(String jsonString) throws DataException {
        String type = null;
        String dataset = null;
        JSONArray data = null;

        try {
            // Firstly try importing the new format
            JSONObject jsonData = new JSONObject(jsonString);
            if (jsonData != null && jsonData.getString("type") != null) {

                type = jsonData.getString("type");
                dataset = jsonData.getString("dataset");
                data = jsonData.getJSONArray("data");
            }

        } catch (JSONException e) {
            // Could be a legacy format which didn't contain a type or any other outer keys, so try importing that
            // Treat these as TradeBotStates archives, given that this was the only type previously implemented
            try {
                type = "tradeBotStates";
                dataset = "archive";
                data = new JSONArray(jsonString);

            } catch (JSONException e2) {
                // Still failed, so give up
                throw new DataException("Couldn't import JSON file");
            }
        }

        return new Triple(type, dataset, data);
    }

}
