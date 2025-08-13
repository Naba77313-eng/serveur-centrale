package com.university.network.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.university.network.exception.SerializationException;
import com.university.network.model.LogEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Implémentation JSON de la sérialisation des logs
 * Utilise Jackson pour une sérialisation haute performance
 */
public class JsonLogSerializer implements LogSerializer {

    private static final Logger logger = LoggerFactory.getLogger(JsonLogSerializer.class);

    private final ObjectMapper objectMapper;
    private final boolean prettyPrint;

    // Statistiques
    private final AtomicLong totalSerialized = new AtomicLong(0);
    private final AtomicLong totalDeserialized = new AtomicLong(0);
    private final AtomicLong serializationErrors = new AtomicLong(0);
    private final AtomicLong deserializationErrors = new AtomicLong(0);

    // Cache pour améliorer les performances
    private final ConcurrentHashMap<Class<?>, String> typeCache = new ConcurrentHashMap<>();

    public JsonLogSerializer() {
        this(false);
    }

    public JsonLogSerializer(boolean prettyPrint) {
        this.prettyPrint = prettyPrint;
        this.objectMapper = createObjectMapper();

        logger.info("JsonLogSerializer initialisé (prettyPrint: {})", prettyPrint);
    }

    /**
     * Configure l'ObjectMapper Jackson avec les modules nécessaires
     */
    private ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();

        // Support des types Java 8+ (LocalDateTime, etc.)
        mapper.registerModule(new JavaTimeModule());

        // Configuration de la sérialisation
        mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);

        if (prettyPrint) {
            mapper.enable(SerializationFeature.INDENT_OUTPUT);
        }

        // Configuration custom pour les dates
        mapper.setDateFormat(new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS"));

        return mapper;
    }

    @Override
    public byte[] serialize(LogEntry logEntry) throws SerializationException {
        if (logEntry == null) {
            throw new SerializationException("LogEntry ne peut pas être null");
        }

        try {
            // Validation avant sérialisation
            if (!logEntry.isValid()) {
                throw new SerializationException("LogEntry invalide: " + logEntry.getId());
            }

            // Ajout de métadonnées de sérialisation
            logEntry.getMetadata().put("serialization_format", "json");
            logEntry.getMetadata().put("serialization_timestamp",
                    java.time.Instant.now().toString());

            byte[] jsonBytes = objectMapper.writeValueAsBytes(logEntry);

            totalSerialized.incrementAndGet();

            logger.trace("LogEntry sérialisé: {} ({} bytes)",
                    logEntry.getId(), jsonBytes.length);

            return jsonBytes;

        } catch (JsonProcessingException e) {
            serializationErrors.incrementAndGet();
            logger.error("Erreur de sérialisation JSON pour LogEntry {}: {}",
                    logEntry.getId(), e.getMessage());
            throw new SerializationException("Échec de sérialisation JSON", e);
        }
    }

    @Override
    public LogEntry deserialize(byte[] data) throws SerializationException {
        if (data == null || data.length == 0) {
            throw new SerializationException("Données vides pour la désérialisation");
        }

        try {
            LogEntry logEntry = objectMapper.readValue(data, LogEntry.class);

            // Validation après désérialisation
            if (!logEntry.isValid()) {
                throw new SerializationException("LogEntry désérialisé invalide");
            }

            // Marquer comme reçu
            logEntry.markAsReceived();

            totalDeserialized.incrementAndGet();

            logger.trace("LogEntry désérialisé: {} ({} bytes)",
                    logEntry.getId(), data.length);

            return logEntry;

        } catch (IOException e) {
            deserializationErrors.incrementAndGet();
            logger.error("Erreur de désérialisation JSON: {}", e.getMessage());
            throw new SerializationException("Échec de désérialisation JSON", e);
        }
    }

    @Override
    public byte[] serializeBatch(List<LogEntry> logEntries) throws SerializationException {
        if (logEntries == null || logEntries.isEmpty()) {
            throw new SerializationException("Liste de LogEntries vide");
        }

        try {
            // Validation de tous les logs
            for (LogEntry logEntry : logEntries) {
                if (!logEntry.isValid()) {
                    throw new SerializationException("LogEntry invalide dans le batch: " + logEntry.getId());
                }
            }

            // Création d'un objet wrapper pour le batch
            LogBatch batch = new LogBatch(logEntries);
            byte[] jsonBytes = objectMapper.writeValueAsBytes(batch);

            totalSerialized.addAndGet(logEntries.size());

            logger.debug("Batch de {} LogEntries sérialisé ({} bytes)",
                    logEntries.size(), jsonBytes.length);

            return jsonBytes;

        } catch (JsonProcessingException e) {
            serializationErrors.incrementAndGet();
            logger.error("Erreur de sérialisation JSON du batch: {}", e.getMessage());
            throw new SerializationException("Échec de sérialisation du batch JSON", e);
        }
    }

    @Override
    public List<LogEntry> deserializeBatch(byte[] data) throws SerializationException {
        if (data == null || data.length == 0) {
            throw new SerializationException("Données vides pour la désérialisation du batch");
        }

        try {
            LogBatch batch = objectMapper.readValue(data, LogBatch.class);
            List<LogEntry> logEntries = batch.getLogEntries();

            // Validation et marquage des logs reçus
            for (LogEntry logEntry : logEntries) {
                if (!logEntry.isValid()) {
                    throw new SerializationException("LogEntry invalide dans le batch désérialisé");
                }
                logEntry.markAsReceived();
            }

            totalDeserialized.addAndGet(logEntries.size());

            logger.debug("Batch de {} LogEntries désérialisé ({} bytes)",
                    logEntries.size(), data.length);

            return logEntries;

        } catch (IOException e) {
            deserializationErrors.incrementAndGet();
            logger.error("Erreur de désérialisation JSON du batch: {}", e.getMessage());
            throw new SerializationException("Échec de désérialisation du batch JSON", e);
        }
    }

    @Override
    public String getFormat() {
        return "JSON";
    }

    @Override
    public boolean isCompact() {
        return !prettyPrint;
    }

    /**
     * Sérialise un LogEntry en String JSON (pour debug/logs)
     */
    public String serializeToString(LogEntry logEntry) throws SerializationException {
        try {
            return objectMapper.writeValueAsString(logEntry);
        } catch (JsonProcessingException e) {
            throw new SerializationException("Échec de sérialisation en String JSON", e);
        }
    }

    /**
     * Désérialise une String JSON en LogEntry
     */
    public LogEntry deserializeFromString(String jsonString) throws SerializationException {
        if (jsonString == null || jsonString.trim().isEmpty()) {
            throw new SerializationException("String JSON vide");
        }

        try {
            LogEntry logEntry = objectMapper.readValue(jsonString, LogEntry.class);
            logEntry.markAsReceived();
            return logEntry;
        } catch (IOException e) {
            throw new SerializationException("Échec de désérialisation depuis String JSON", e);
        }
    }

    /**
     * Valide si une string est un JSON valide
     */
    public boolean isValidJson(String jsonString) {
        try {
            objectMapper.readTree(jsonString);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Calcule la taille approximative en bytes d'un LogEntry une fois sérialisé
     */
    public int estimateSerializedSize(LogEntry logEntry) {
        try {
            return serialize(logEntry).length;
        } catch (SerializationException e) {
            // Estimation basée sur les champs principaux
            int size = 0;
            size += estimateStringSize(logEntry.getId());
            size += estimateStringSize(logEntry.getApplicationName());
            size += estimateStringSize(logEntry.getMessage());
            size += estimateStringSize(logEntry.getLevel().toString());
            size += 50; // Métadonnées et autres champs
            return size;
        }
    }

    private int estimateStringSize(String str) {
        return str != null ? str.length() * 2 : 0; // UTF-8 approximation
    }

    // Statistiques
    public long getTotalSerialized() {
        return totalSerialized.get();
    }

    public long getTotalDeserialized() {
        return totalDeserialized.get();
    }

    public long getSerializationErrors() {
        return serializationErrors.get();
    }

    public long getDeserializationErrors() {
        return deserializationErrors.get();
    }

    public double getErrorRate() {
        long total = totalSerialized.get() + totalDeserialized.get();
        long errors = serializationErrors.get() + deserializationErrors.get();
        return total > 0 ? (double) errors / total : 0.0;
    }

    /**
     * Réinitialise les statistiques
     */
    public void resetStatistics() {
        totalSerialized.set(0);
        totalDeserialized.set(0);
        serializationErrors.set(0);
        deserializationErrors.set(0);
        logger.info("Statistiques de sérialisation réinitialisées");
    }

    /**
     * Retourne un rapport des statistiques
     */
    public SerializationStats getStatistics() {
        return new SerializationStats(
                totalSerialized.get(),
                totalDeserialized.get(),
                serializationErrors.get(),
                deserializationErrors.get(),
                getErrorRate());
    }

    /**
     * Classe wrapper pour la sérialisation de batches
     */
    private static class LogBatch {
        private List<LogEntry> logEntries;
        private String batchId;
        private java.time.Instant timestamp;

        public LogBatch() {
        } // Pour Jackson

        public LogBatch(List<LogEntry> logEntries) {
            this.logEntries = logEntries;
            this.batchId = java.util.UUID.randomUUID().toString();
            this.timestamp = java.time.Instant.now();
        }

        // Getters/Setters
        public List<LogEntry> getLogEntries() {
            return logEntries;
        }

        public void setLogEntries(List<LogEntry> logEntries) {
            this.logEntries = logEntries;
        }

        public String getBatchId() {
            return batchId;
        }

        public void setBatchId(String batchId) {
            this.batchId = batchId;
        }

        public java.time.Instant getTimestamp() {
            return timestamp;
        }

        public void setTimestamp(java.time.Instant timestamp) {
            this.timestamp = timestamp;
        }
    }

    /**
     * Classe pour les statistiques de sérialisation
     */
    public static class SerializationStats {
        private final long totalSerialized;
        private final long totalDeserialized;
        private final long serializationErrors;
        private final long deserializationErrors;
        private final double errorRate;

        public SerializationStats(long totalSerialized, long totalDeserialized,
                long serializationErrors, long deserializationErrors,
                double errorRate) {
            this.totalSerialized = totalSerialized;
            this.totalDeserialized = totalDeserialized;
            this.serializationErrors = serializationErrors;
            this.deserializationErrors = deserializationErrors;
            this.errorRate = errorRate;
        }

        // Getters
        public long getTotalSerialized() {
            return totalSerialized;
        }

        public long getTotalDeserialized() {
            return totalDeserialized;
        }

        public long getSerializationErrors() {
            return serializationErrors;
        }

        public long getDeserializationErrors() {
            return deserializationErrors;
        }

        public double getErrorRate() {
            return errorRate;
        }

        @Override
        public String toString() {
            return String.format(
                    "SerializationStats{serialized=%d, deserialized=%d, errors=%d/%d, errorRate=%.2f%%}",
                    totalSerialized, totalDeserialized, serializationErrors, deserializationErrors, errorRate * 100);
        }
    }

    @Override
    public String toString() {
        return String.format("JsonLogSerializer{format=%s, prettyPrint=%s, serialized=%d, errors=%.2f%%}",
                getFormat(), prettyPrint, totalSerialized.get(), getErrorRate() * 100);
    }
}