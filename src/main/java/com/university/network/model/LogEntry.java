package com.university.network.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Représente une entrée de log avec toutes ses métadonnées
 * Classe centrale du système de logs
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class LogEntry implements Serializable {
    
    private static final long serialVersionUID = 1L;
    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    
    @JsonProperty("id")
    private String id;
    
    @JsonProperty("applicationName")
    private String applicationName;
    
    @JsonProperty("level")
    private LogLevel level;
    
    @JsonProperty("message")
    private String message;
    
    @JsonProperty("timestamp")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss.SSS")
    private LocalDateTime timestamp;
    
    @JsonProperty("metadata")
    private Map<String, String> metadata;
    
    @JsonProperty("threadName")
    private String threadName;
    
    @JsonProperty("className")
    private String className;
    
    @JsonProperty("methodName")
    private String methodName;
    
    @JsonProperty("lineNumber")
    private Integer lineNumber;
    
    @JsonProperty("exception")
    private String exception;
    
    @JsonProperty("stackTrace")
    private String stackTrace;
    
    @JsonProperty("clientId")
    private String clientId;
    
    @JsonProperty("sessionId")
    private String sessionId;
    
    @JsonProperty("userId")
    private String userId;
    
    @JsonProperty("requestId")
    private String requestId;
    
    // Métadonnées techniques ajoutées par le serveur
    @JsonProperty("receivedAt")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss.SSS")
    private LocalDateTime receivedAt;
    
    @JsonProperty("processedAt")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss.SSS")
    private LocalDateTime processedAt;
    
    @JsonProperty("serverInstance")
    private String serverInstance;

    // Constructeur par défaut pour Jackson
    public LogEntry() {
        this.id = UUID.randomUUID().toString();
        this.timestamp = LocalDateTime.now();
        this.metadata = new HashMap<>();
    }

    // Constructeur principal
    public LogEntry(String applicationName, LogLevel level, String message) {
        this();
        this.applicationName = applicationName;
        this.level = level;
        this.message = message;
    }

    // Builder pattern pour faciliter la création
    public static class Builder {
        private final LogEntry logEntry;

        public Builder() {
            this.logEntry = new LogEntry();
        }

        public Builder applicationName(String applicationName) {
            logEntry.applicationName = applicationName;
            return this;
        }

        public Builder level(LogLevel level) {
            logEntry.level = level;
            return this;
        }

        public Builder message(String message) {
            logEntry.message = message;
            return this;
        }

        public Builder className(String className) {
            logEntry.className = className;
            return this;
        }

        public Builder methodName(String methodName) {
            logEntry.methodName = methodName;
            return this;
        }

        public Builder threadName(String threadName) {
            logEntry.threadName = threadName;
            return this;
        }

        public Builder clientId(String clientId) {
            logEntry.clientId = clientId;
            return this;
        }

        public Builder exception(String exception) {
            logEntry.exception = exception;
            return this;
        }

        public Builder addMetadata(String key, String value) {
            logEntry.metadata.put(key, value);
            return this;
        }

        public Builder addMetadata(Map<String, String> metadata) {
            logEntry.metadata.putAll(metadata);
            return this;
        }

        public LogEntry build() {
            return logEntry;
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    // Méthodes utilitaires
    public void markAsReceived() {
        this.receivedAt = LocalDateTime.now();
    }

    public void markAsProcessed() {
        this.processedAt = LocalDateTime.now();
    }

    public void setServerInstance(String serverInstance) {
        this.serverInstance = serverInstance;
    }

    /**
     * Calcule le temps de traitement en millisecondes
     */
    public long getProcessingTimeMs() {
        if (receivedAt == null || processedAt == null) {
            return -1;
        }
        return java.time.Duration.between(receivedAt, processedAt).toMillis();
    }

    /**
     * Retourne une représentation textuelle formatée du log
     */
    public String getFormattedMessage() {
        StringBuilder sb = new StringBuilder();
        sb.append("[").append(timestamp.format(FORMATTER)).append("] ");
        sb.append("[").append(level.getColoredName()).append("] ");
        sb.append("[").append(threadName != null ? threadName : "unknown").append("] ");
        sb.append(className != null ? className : applicationName).append(" - ");
        sb.append(message);
        
        if (exception != null) {
            sb.append(" | Exception: ").append(exception);
        }
        
        return sb.toString();
    }

    /**
     * Vérifie si l'entrée de log est valide
     */
    public boolean isValid() {
        return applicationName != null && !applicationName.trim().isEmpty()
                && level != null
                && message != null && !message.trim().isEmpty()
                && timestamp != null;
    }

    /**
     * Retourne la taille approximative en bytes de cette entrée
     */
    public int getApproximateSize() {
        int size = 0;
        size += stringSize(id);
        size += stringSize(applicationName);
        size += stringSize(message);
        size += stringSize(threadName);
        size += stringSize(className);
        size += stringSize(exception);
        size += stringSize(stackTrace);
        size += stringSize(clientId);
        
        // Métadonnées
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            size += stringSize(entry.getKey());
            size += stringSize(entry.getValue());
        }
        
        return size;
    }

    private int stringSize(String str) {
        return str != null ? str.length() * 2 : 0; // Approximation UTF-16
    }

    // Getters et Setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getApplicationName() { return applicationName; }
    public void setApplicationName(String applicationName) { this.applicationName = applicationName; }

    public LogLevel getLevel() { return level; }
    public void setLevel(LogLevel level) { this.level = level; }

    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }

    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }

    public Map<String, String> getMetadata() { return metadata; }
    public void setMetadata(Map<String, String> metadata) { 
        this.metadata = metadata != null ? metadata : new HashMap<>(); 
    }

    public String getThreadName() { return threadName; }
    public void setThreadName(String threadName) { this.threadName = threadName; }

    public String getClassName() { return className; }
    public void setClassName(String className) { this.className = className; }

    public String getMethodName() { return methodName; }
    public void setMethodName(String methodName) { this.methodName = methodName; }

    public Integer getLineNumber() { return lineNumber; }
    public void setLineNumber(Integer lineNumber) { this.lineNumber = lineNumber; }

    public String getException() { return exception; }
    public void setException(String exception) { this.exception = exception; }

    public String getStackTrace() { return stackTrace; }
    public void setStackTrace(String stackTrace) { this.stackTrace = stackTrace; }

    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }

    public String getSessionId() { return sessionId; }
    public void setSessionId(String sessionId) { this.sessionId = sessionId; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getRequestId() { return requestId; }
    public void setRequestId(String requestId) { this.requestId = requestId; }

    public LocalDateTime getReceivedAt() { return receivedAt; }
    public void setReceivedAt(LocalDateTime receivedAt) { this.receivedAt = receivedAt; }

    public LocalDateTime getProcessedAt() { return processedAt; }
    public void setProcessedAt(LocalDateTime processedAt) { this.processedAt = processedAt; }

    public String getServerInstance() { return serverInstance; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        LogEntry logEntry = (LogEntry) o;
        return Objects.equals(id, logEntry.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override
    public String toString() {
        return "LogEntry{" +
                "id='" + id + '\'' +
                ", applicationName='" + applicationName + '\'' +
                ", level=" + level +
                ", message='" + message + '\'' +
                ", timestamp=" + timestamp +
                ", clientId='" + clientId + '\'' +
                '}';
    }
}