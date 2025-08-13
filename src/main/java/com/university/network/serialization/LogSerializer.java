package com.university.network.serialization;

import com.university.network.exception.SerializationException;
import com.university.network.model.LogEntry;

import java.util.List;

/**
 * Interface pour la sérialisation/désérialisation des logs
 * Permet d'implémenter différents formats (JSON, binaire, XML, etc.)
 */
public interface LogSerializer {

    /**
     * Sérialise une entrée de log en tableau de bytes
     * 
     * @param logEntry L'entrée de log à sérialiser
     * @return Données sérialisées
     * @throws SerializationException En cas d'erreur de sérialisation
     */
    byte[] serialize(LogEntry logEntry) throws SerializationException;

    /**
     * Désérialise un tableau de bytes en entrée de log
     * 
     * @param data Données sérialisées
     * @return L'entrée de log désérialisée
     * @throws SerializationException En cas d'erreur de désérialisation
     */
    LogEntry deserialize(byte[] data) throws SerializationException;

    /**
     * Sérialise un batch de logs pour optimiser les performances
     * 
     * @param logEntries Liste des entrées de log
     * @return Données sérialisées du batch
     * @throws SerializationException En cas d'erreur de sérialisation
     */
    byte[] serializeBatch(List<LogEntry> logEntries) throws SerializationException;

    /**
     * Désérialise un batch de logs
     * 
     * @param data Données sérialisées du batch
     * @return Liste des entrées de log désérialisées
     * @throws SerializationException En cas d'erreur de désérialisation
     */
    List<LogEntry> deserializeBatch(byte[] data) throws SerializationException;

    /**
     * Retourne le format de sérialisation (JSON, BINARY, XML, etc.)
     * 
     * @return Format de sérialisation
     */
    String getFormat();

    /**
     * Indique si la sérialisation produit un format compact
     * 
     * @return true si compact, false sinon
     */
    boolean isCompact();
}