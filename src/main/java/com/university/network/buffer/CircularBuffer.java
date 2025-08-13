package com.university.network.buffer;

import com.university.network.exception.BufferOverflowException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Buffer circulaire thread-safe avec support du back-pressure
 * Implémentation haute performance pour le stockage temporaire des logs
 * 
 * @param <T> Type des éléments stockés dans le buffer
 */
public class CircularBuffer<T> {

    private static final Logger logger = LoggerFactory.getLogger(CircularBuffer.class);

    private final T[] buffer;
    private final int capacity;

    // Pointeurs circulaires
    private volatile int head = 0; // Position d'écriture
    private volatile int tail = 0; // Position de lecture

    // Compteurs thread-safe
    private final AtomicInteger size = new AtomicInteger(0);
    private final AtomicLong totalAdded = new AtomicLong(0);
    private final AtomicLong totalRemoved = new AtomicLong(0);
    private final AtomicLong totalDropped = new AtomicLong(0);

    // Synchronisation
    private final ReentrantLock lock = new ReentrantLock(true); // Fair lock
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();

    // Configuration
    private volatile boolean dropOnOverflow = false;
    private volatile long maxWaitTimeMs = 5000; // 5 secondes par défaut

    @SuppressWarnings("unchecked")
    public CircularBuffer(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("La capacité doit être positive");
        }

        this.capacity = capacity;
        this.buffer = (T[]) new Object[capacity];

        logger.info("Buffer circulaire créé avec une capacité de {} éléments", capacity);
    }

    /**
     * Ajoute un élément au buffer avec timeout
     * 
     * @param item    L'élément à ajouter
     * @param timeout Temps d'attente maximum
     * @param unit    Unité de temps
     * @return true si ajouté avec succès, false sinon
     */
    public boolean put(T item, long timeout, TimeUnit unit) throws InterruptedException {
        if (item == null) {
            throw new IllegalArgumentException("L'élément ne peut pas être null");
        }

        lock.lock();
        try {
            // Attendre qu'il y ait de la place
            while (size.get() == capacity) {
                if (dropOnOverflow) {
                    // Mode drop: abandonner l'élément le plus ancien
                    T dropped = buffer[tail];
                    tail = (tail + 1) % capacity;
                    size.decrementAndGet();
                    totalDropped.incrementAndGet();

                    logger.debug("Élément abandonné pour faire de la place: {}", dropped);
                    break;
                }

                // Mode back-pressure: attendre
                if (!notFull.await(timeout, unit)) {
                    logger.warn("Timeout lors de l'ajout d'un élément au buffer ({}ms)",
                            unit.toMillis(timeout));
                    return false;
                }
            }

            // Ajouter l'élément
            buffer[head] = item;
            head = (head + 1) % capacity;
            size.incrementAndGet();
            totalAdded.incrementAndGet();

            // Notifier les consommateurs
            notEmpty.signal();

            if (logger.isTraceEnabled()) {
                logger.trace("Élément ajouté au buffer. Taille: {}/{}", size.get(), capacity);
            }

            return true;

        } finally {
            lock.unlock();
        }
    }

    /**
     * Ajoute un élément avec timeout par défaut
     */
    public boolean put(T item) throws InterruptedException {
        return put(item, maxWaitTimeMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Ajoute un élément de manière non-bloquante
     * 
     * @param item L'élément à ajouter
     * @return true si ajouté, false si buffer plein
     */
    public boolean offer(T item) {
        if (item == null) {
            throw new IllegalArgumentException("L'élément ne peut pas être null");
        }

        lock.lock();
        try {
            if (size.get() == capacity) {
                if (dropOnOverflow) {
                    // Abandonner l'élément le plus ancien
                    T dropped = buffer[tail];
                    tail = (tail + 1) % capacity;
                    size.decrementAndGet();
                    totalDropped.incrementAndGet();

                    logger.debug("Élément abandonné: {}", dropped);
                } else {
                    return false; // Buffer plein
                }
            }

            buffer[head] = item;
            head = (head + 1) % capacity;
            size.incrementAndGet();
            totalAdded.incrementAndGet();

            notEmpty.signal();
            return true;

        } finally {
            lock.unlock();
        }
    }

    /**
     * Retire un élément du buffer avec timeout
     */
    public T take(long timeout, TimeUnit unit) throws InterruptedException {
        lock.lock();
        try {
            while (size.get() == 0) {
                if (!notEmpty.await(timeout, unit)) {
                    return null; // Timeout
                }
            }

            T item = buffer[tail];
            buffer[tail] = null; // Éviter les fuites mémoire
            tail = (tail + 1) % capacity;
            size.decrementAndGet();
            totalRemoved.incrementAndGet();

            notFull.signal();

            if (logger.isTraceEnabled()) {
                logger.trace("Élément retiré du buffer. Taille: {}/{}", size.get(), capacity);
            }

            return item;

        } finally {
            lock.unlock();
        }
    }

    /**
     * Retire un élément avec timeout par défaut
     */
    public T take() throws InterruptedException {
        return take(maxWaitTimeMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Retire un élément de manière non-bloquante
     */
    public T poll() {
        lock.lock();
        try {
            if (size.get() == 0) {
                return null;
            }

            T item = buffer[tail];
            buffer[tail] = null;
            tail = (tail + 1) % capacity;
            size.decrementAndGet();
            totalRemoved.incrementAndGet();

            notFull.signal();
            return item;

        } finally {
            lock.unlock();
        }
    }

    /**
     * Retire plusieurs éléments d'un coup (batch)
     * 
     * @param maxElements Nombre maximum d'éléments à retirer
     * @return Liste des éléments retirés
     */
    public List<T> drainTo(int maxElements) {
        List<T> result = new ArrayList<>();

        lock.lock();
        try {
            int elementsToTake = Math.min(maxElements, size.get());

            for (int i = 0; i < elementsToTake; i++) {
                T item = buffer[tail];
                buffer[tail] = null;
                tail = (tail + 1) % capacity;
                result.add(item);
            }

            size.addAndGet(-elementsToTake);
            totalRemoved.addAndGet(elementsToTake);

            if (elementsToTake > 0) {
                notFull.signalAll();
            }

            logger.debug("Batch de {} éléments retirés du buffer", elementsToTake);

        } finally {
            lock.unlock();
        }

        return result;
    }

    /**
     * Vide complètement le buffer
     */
    public List<T> drainAll() {
        return drainTo(Integer.MAX_VALUE);
    }

    /**
     * Retourne le nombre d'éléments dans le buffer
     */
    public int size() {
        return size.get();
    }

    /**
     * Vérifie si le buffer est vide
     */
    public boolean isEmpty() {
        return size.get() == 0;
    }

    /**
     * Vérifie si le buffer est plein
     */
    public boolean isFull() {
        return size.get() == capacity;
    }

    /**
     * Retourne la capacité totale du buffer
     */
    public int capacity() {
        return capacity;
    }

    /**
     * Retourne le taux d'utilisation du buffer (0.0 à 1.0)
     */
    public double utilization() {
        return (double) size.get() / capacity;
    }

    /**
     * Retourne les espaces libres dans le buffer
     */
    public int remainingCapacity() {
        return capacity - size.get();
    }

    // Configuration
    public void setDropOnOverflow(boolean dropOnOverflow) {
        this.dropOnOverflow = dropOnOverflow;
        logger.info("Mode drop-on-overflow: {}", dropOnOverflow);
    }

    public void setMaxWaitTime(long maxWaitTimeMs) {
        this.maxWaitTimeMs = maxWaitTimeMs;
        logger.info("Temps d'attente maximum défini à {}ms", maxWaitTimeMs);
    }

    // Statistiques
    public long getTotalAdded() {
        return totalAdded.get();
    }

    public long getTotalRemoved() {
        return totalRemoved.get();
    }

    public long getTotalDropped() {
        return totalDropped.get();
    }

    public long getPendingCount() {
        return totalAdded.get() - totalRemoved.get() - totalDropped.get();
    }

    /**
     * Nettoie le buffer et libère les ressources
     */
    public void clear() {
        lock.lock();
        try {
            for (int i = 0; i < capacity; i++) {
                buffer[i] = null;
            }
            head = 0;
            tail = 0;
            size.set(0);

            notFull.signalAll();
            logger.info("Buffer circulaire vidé");

        } finally {
            lock.unlock();
        }
    }

    /**
     * Retourne les statistiques détaillées du buffer
     */
    public BufferStatistics getStatistics() {
        return new BufferStatistics(
                capacity,
                size.get(),
                totalAdded.get(),
                totalRemoved.get(),
                totalDropped.get(),
                utilization(),
                dropOnOverflow);
    }

    /**
     * Classe pour les statistiques du buffer
     */
    public static class BufferStatistics {
        private final int capacity;
        private final int currentSize;
        private final long totalAdded;
        private final long totalRemoved;
        private final long totalDropped;
        private final double utilization;
        private final boolean dropOnOverflow;

        public BufferStatistics(int capacity, int currentSize, long totalAdded,
                long totalRemoved, long totalDropped, double utilization,
                boolean dropOnOverflow) {
            this.capacity = capacity;
            this.currentSize = currentSize;
            this.totalAdded = totalAdded;
            this.totalRemoved = totalRemoved;
            this.totalDropped = totalDropped;
            this.utilization = utilization;
            this.dropOnOverflow = dropOnOverflow;
        }

        // Getters
        public int getCapacity() {
            return capacity;
        }

        public int getCurrentSize() {
            return currentSize;
        }

        public long getTotalAdded() {
            return totalAdded;
        }

        public long getTotalRemoved() {
            return totalRemoved;
        }

        public long getTotalDropped() {
            return totalDropped;
        }

        public double getUtilization() {
            return utilization;
        }

        public boolean isDropOnOverflow() {
            return dropOnOverflow;
        }

        @Override
        public String toString() {
            return String.format(
                    "BufferStats{capacity=%d, size=%d, added=%d, removed=%d, dropped=%d, utilization=%.2f%%}",
                    capacity, currentSize, totalAdded, totalRemoved, totalDropped, utilization * 100);
        }
    }

    @Override
    public String toString() {
        return String.format("CircularBuffer{capacity=%d, size=%d, utilization=%.2f%%}",
                capacity, size.get(), utilization() * 100);
    }
}