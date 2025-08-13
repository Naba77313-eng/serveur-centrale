package com.university.network.model;

/**
 * Énumération des niveaux de logs avec priorités
 * Utilisée pour filtrer et prioriser les messages de log
 */
public enum LogLevel {
    TRACE(0, "TRACE", "\u001B[37m"),    // Blanc
    DEBUG(1, "DEBUG", "\u001B[36m"),    // Cyan
    INFO(2, "INFO", "\u001B[32m"),      // Vert
    WARN(3, "WARN", "\u001B[33m"),      // Jaune
    ERROR(4, "ERROR", "\u001B[31m"),    // Rouge
    FATAL(5, "FATAL", "\u001B[35m");    // Magenta

    private final int priority;
    private final String name;
    private final String colorCode;
    private static final String RESET = "\u001B[0m";

    LogLevel(int priority, String name, String colorCode) {
        this.priority = priority;
        this.name = name;
        this.colorCode = colorCode;
    }

    public int getPriority() {
        return priority;
    }

    public String getName() {
        return name;
    }

    /**
     * Retourne le niveau coloré pour l'affichage console
     */
    public String getColoredName() {
        return colorCode + name + RESET;
    }

    /**
     * Vérifie si ce niveau est supérieur ou égal au niveau donné
     */
    public boolean isEnabledFor(LogLevel level) {
        return this.priority >= level.priority;
    }

    /**
     * Parse un string vers un LogLevel
     */
    public static LogLevel fromString(String level) {
        if (level == null) return INFO;
        
        try {
            return LogLevel.valueOf(level.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return INFO; // Niveau par défaut
        }
    }

    /**
     * Retourne true si c'est un niveau critique (ERROR ou FATAL)
     */
    public boolean isCritical() {
        return this == ERROR || this == FATAL;
    }

    @Override
    public String toString() {
        return name;
    }
}