package com.university.network.buffer;

import com.university.network.model.LogEntry;
import com.university.network.model.LogLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Gestionnaire de back-pressure pour contrôler la charge du système
 * Implémente différentes stratégies de gestion de surcharge
 */
public class BackPressureManager {
    
    private static final Logger logger = LoggerFactory.getLogger(BackPressureManager.class);
    
    // Configuration des seuils
    private volatile double warningThreshold = 0.7;   // 70% d'utilisation
    private volatile double criticalThreshold = 0.9;  // 90% d'utilisation
    private volatile double emergencyThreshold = 0.95; // 95% d'utilisation
    
    // État du back-pressure
    private final AtomicBoolean backPressureActive = new AtomicBoolean(false);
    private final AtomicBoolean emergencyMode = new AtomicBoolean(false);
    
    // Statistiques
    private final AtomicLong totalLogsProcessed = new AtomicLong(0);
    private final AtomicLong totalLogsRejected = new AtomicLong(0);
    private final AtomicLong totalLogsPrioritized = new AtomicLong(0);
    private final AtomicLong emergencyModeActivations = new AtomicLong(0);
    
    // Timestamps pour les changements d'état
    private volatile LocalDateTime lastThresholdChange = LocalDateTime.now();
    private volatile LocalDateTime emergencyModeStart = null;
    
    // Synchronisation pour les changements d'état
    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();
    
    // Référence au buffer pour monitoring
    private final CircularBuffer<LogEntry> buffer;
    
    // Stratégie de back-pressure
    public enum BackPressureStrategy {
        DROP_OLDEST,        // Abandonne les plus anciens logs
        DROP_LOWEST_PRIORITY, // Abandonne les logs de faible priorité
        REJECT_NEW,         // Rejette les nouveaux logs
        PRIORITIZE_CRITICAL // N'accepte que les logs critiques
    }
    
    private volatile BackPressureStrategy strategy = BackPressureStrategy.PRIORITIZE_CRITICAL;

    public BackPressureManager(CircularBuffer<LogEntry> buffer) {
        this.buffer = buffer;
        logger.info("BackPressureManager initialisé avec la stratégie: {}", strategy);
    }

    /**
     * Détermine si un log doit être accepté selon l'état du back-pressure
     * @param logEntry Le log à évaluer
     * @return true si le log doit être accepté, false sinon
     */
    public boolean shouldAcceptLog(LogEntry logEntry) {
        totalLogsProcessed.incrementAndGet();
        
        double currentUtilization = buffer.utilization();
        
        // Mise à jour de l'état du back-pressure
        updateBackPressureState(currentUtilization);
        
        stateLock.readLock().lock();
        try {
            // Mode normal : accepter tous les logs
            if (!backPressureActive.get()) {
                return true;
            }
            
            // Mode back-pressure : appliquer la stratégie
            boolean shouldAccept = applyBackPressureStrategy(logEntry, currentUtilization);
            
            if (!shouldAccept) {
                totalLogsRejected.incrementAndGet();
                logger.debug("Log rejeté par back-pressure: {} [{}] - Utilisation: {:.2f}%", 
                           logEntry.getLevel(), logEntry.getMessage(), currentUtilization * 100);
            } else {
                totalLogsPrioritized.incrementAndGet();
            }
            
            return shouldAccept;
            
        } finally {
            stateLock.readLock().unlock();
        }
    }

    /**
     * Met à jour l'état du back-pressure selon l'utilisation du buffer
     */
    private void updateBackPressureState(double utilization) {
        stateLock.writeLock().lock();
        try {
            boolean wasActive = backPressureActive.get();
            boolean wasEmergency = emergencyMode.get();
            
            // Détermination du nouvel état
            if (utilization >= emergencyThreshold) {
                if (!wasEmergency) {
                    emergencyMode.set(true);
                    emergencyModeStart = LocalDateTime.now();
                    emergencyModeActivations.incrementAndGet();
                    logger.error("MODE D'URGENCE ACTIVÉ - Utilisation: {:.2f}%", utilization * 100);
                }
                backPressureActive.set(true);
                
            } else if (utilization >= criticalThreshold) {
                emergencyMode.set(false);
                backPressureActive.set(true);
                
                if (!wasActive) {
                    lastThresholdChange = LocalDateTime.now();
                    logger.warn("Back-pressure ACTIVÉ - Utilisation: {:.2f}%", utilization * 100);
                }
                
            } else if (utilization <= warningThreshold) {
                // Désactivation du back-pressure avec hystérésis
                if (wasActive) {
                    backPressureActive.set(false);
                    emergencyMode.set(false);
                    lastThresholdChange = LocalDateTime.now();
                    logger.info("Back-pressure DÉSACTIVÉ - Utilisation: {:.2f}%", utilization * 100);
                }
            }
            
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    /**
     * Applique la stratégie de back-pressure pour un log donné
     */
    private boolean applyBackPressureStrategy(LogEntry logEntry, double utilization) {
        switch (strategy) {
            case PRIORITIZE_CRITICAL:
                // En mode d'urgence, seuls ERROR et FATAL passent
                if (emergencyMode.get()) {
                    return logEntry.getLevel().isCritical();
                }
                // En back-pressure normal, ERROR, FATAL et WARN passent
                return logEntry.getLevel().getPriority() >= LogLevel.WARN.getPriority();
                
            case REJECT_NEW:
                // Rejeter tous les nouveaux logs
                return false;
                
            case DROP_LOWEST_PRIORITY:
                // Seuls les logs de priorité élevée passent
                return logEntry.getLevel().getPriority() >= LogLevel.WARN.getPriority();
                
            case DROP_OLDEST:
                // Cette stratégie est gérée au niveau du CircularBuffer
                return true;
                
            default:
                return logEntry.getLevel().isCritical();
        }
    }

    /**
     * Calcule la priorité d'un log (plus haut = plus prioritaire)
     */
    public int calculateLogPriority(LogEntry logEntry) {
        int priority = logEntry.getLevel().getPriority() * 100;
        
        // Bonus pour les logs avec exception
        if (logEntry.getException() != null) {
            priority += 50;
        }
        
        // Bonus pour certaines applications critiques
        if (isFromCriticalApplication(logEntry.getApplicationName())) {
            priority += 25;
        }
        
        // Malus pour les logs très récents (éviter le spam)
        if (isRecentDuplicate(logEntry)) {
            priority -= 30;
        }
        
        return priority;
    }

    /**
     * Vérifie si l'application est considérée comme critique
     */
    private boolean isFromCriticalApplication(String appName) {
        if (appName == null) return false;
        
        String app = appName.toLowerCase();
        return app.contains("payment") || 
               app.contains("security") || 
               app.contains("auth") || 
               app.contains("database") ||
               app.contains("critical");
    }

    /**
     * Détecte les doublons récents pour éviter le spam
     * (Implémentation simplifiée)
     */
    private boolean isRecentDuplicate(LogEntry logEntry) {
        // TODO: Implémenter une cache des messages récents
        // Pour l'instant, retourne false
        return false;
    }

    /**
     * Force l'activation du back-pressure (pour tests ou maintenance)
     */
    public void forceBackPressure(boolean active) {
        stateLock.writeLock().lock();
        try {
            backPressureActive.set(active);
            lastThresholdChange = LocalDateTime.now();
            
            logger.warn("Back-pressure forcé à: {}", active ? "ACTIVÉ" : "DÉSACTIVÉ");
            
        } finally {
            stateLock.writeLock().unlock();
        }
    }

    /**
     * Réinitialise toutes les statistiques
     */
    public void resetStatistics() {
        totalLogsProcessed.set(0);
        totalLogsRejected.set(0);
        totalLogsPrioritized.set(0);
        emergencyModeActivations.set(0);
        
        logger.info("Statistiques de back-pressure réinitialisées");
    }

    // Getters pour monitoring
    public boolean isBackPressureActive() {
        return backPressureActive.get();
    }

    public boolean isEmergencyMode() {
        return emergencyMode.get();
    }

    public long getTotalLogsProcessed() {
        return totalLogsProcessed.get();
    }

    public long getTotalLogsRejected() {
        return totalLogsRejected.get();
    }

    public long getTotalLogsPrioritized() {
        return totalLogsPrioritized.get();
    }

    public double getRejectionRate() {
        long processed = totalLogsProcessed.get();
        return processed > 0 ? (double) totalLogsRejected.get() / processed : 0.0;
    }

    public long getEmergencyModeActivations() {
        return emergencyModeActivations.get();
    }

    public LocalDateTime getLastThresholdChange() {
        return lastThresholdChange;
    }

    public long getEmergencyModeDurationSeconds() {
        if (!emergencyMode.get() || emergencyModeStart == null) {
            return 0;
        }
        return ChronoUnit.SECONDS.between(emergencyModeStart, LocalDateTime.now());
    }

    // Configuration des seuils
    public void setWarningThreshold(double threshold) {
        if (threshold < 0 || threshold > 1) {
            throw new IllegalArgumentException("Le seuil doit être entre 0 et 1");
        }
        this.warningThreshold = threshold;
        logger.info("Seuil d'avertissement défini à {:.2f}%", threshold * 100);
    }

    public void setCriticalThreshold(double threshold) {
        if (threshold < 0 || threshold > 1) {
            throw new IllegalArgumentException("Le seuil doit être entre 0 et 1");
        }
        this.criticalThreshold = threshold;
        logger.info("Seuil critique défini à {:.2f}%", threshold * 100);
    }

    public void setEmergencyThreshold(double threshold) {
        if (threshold < 0 || threshold > 1) {
            throw new IllegalArgumentException("Le seuil doit être entre 0 et 1");
        }
        this.emergencyThreshold = threshold;
        logger.info("Seuil d'urgence défini à {:.2f}%", threshold * 100);
    }

    public void setBackPressureStrategy(BackPressureStrategy strategy) {
        this.strategy = strategy;
        logger.info("Stratégie de back-pressure changée pour: {}", strategy);
    }

    // Getters pour configuration
    public double getWarningThreshold() { return warningThreshold; }
    public double getCriticalThreshold() { return criticalThreshold; }
    public double getEmergencyThreshold() { return emergencyThreshold; }
    public BackPressureStrategy getStrategy() { return strategy; }

    /**
     * Retourne un rapport détaillé de l'état du back-pressure
     */
    public BackPressureReport getStatusReport() {
        double currentUtilization = buffer.utilization();
        
        return new BackPressureReport(
            backPressureActive.get(),
            emergencyMode.get(),
            currentUtilization,
            strategy,
            totalLogsProcessed.get(),
            totalLogsRejected.get(),
            getRejectionRate(),
            emergencyModeActivations.get(),
            lastThresholdChange
        );
    }

    /**
     * Classe pour le rapport d'état du back-pressure
     */
    public static class BackPressureReport {
        private final boolean active;
        private final boolean emergencyMode;
        private final double currentUtilization;
        private final BackPressureStrategy strategy;
        private final long totalProcessed;
        private final long totalRejected;
        private final double rejectionRate;
        private final long emergencyActivations;
        private final LocalDateTime lastChange;

        public BackPressureReport(boolean active, boolean emergencyMode, double currentUtilization,
                                BackPressureStrategy strategy, long totalProcessed, long totalRejected,
                                double rejectionRate, long emergencyActivations, LocalDateTime lastChange) {
            this.active = active;
            this.emergencyMode = emergencyMode;
            this.currentUtilization = currentUtilization;
            this.strategy = strategy;
            this.totalProcessed = totalProcessed;
            this.totalRejected = totalRejected;
            this.rejectionRate = rejectionRate;
            this.emergencyActivations = emergencyActivations;
            this.lastChange = lastChange;
        }

        // Getters
        public boolean isActive() { return active; }
        public boolean isEmergencyMode() { return emergencyMode; }
        public double getCurrentUtilization() { return currentUtilization; }
        public BackPressureStrategy getStrategy() { return strategy; }
        public long getTotalProcessed() { return totalProcessed; }
        public long getTotalRejected() { return totalRejected; }
        public double getRejectionRate() { return rejectionRate; }
        public long getEmergencyActivations() { return emergencyActivations; }
        public LocalDateTime getLastChange() { return lastChange; }

        @Override
        public String toString() {
            return String.format(
                "BackPressureReport{active=%s, emergency=%s, utilization=%.2f%%, " +
                "strategy=%s, processed=%d, rejected=%d, rejectionRate=%.2f%%}",
                active, emergencyMode, currentUtilization * 100, 
                strategy, totalProcessed, totalRejected, rejectionRate * 100
            );
        }
    }

    @Override
    public String toString() {
        return String.format(
            "BackPressureManager{active=%s, strategy=%s, processed=%d, rejected=%d}",
            backPressureActive.get(), strategy, totalLogsProcessed.get(), totalLogsRejected.get()
        );
    }
}