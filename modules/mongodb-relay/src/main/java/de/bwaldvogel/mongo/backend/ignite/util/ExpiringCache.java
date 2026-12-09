package de.bwaldvogel.mongo.backend.ignite.util;

import java.util.concurrent.ConcurrentHashMap;

public class ExpiringCache<K, V> {
    private record Entry<V>(V value, long expireAt) {}

    private final ConcurrentHashMap<K, Entry<V>> cache = new ConcurrentHashMap<>();
    private final long ttlMillis;
    private final int capacity;

    public ExpiringCache(long ttlMillis,int capacity) {
        this.ttlMillis = ttlMillis;
        this.capacity = capacity;
    }

    public V get(K key) {
        Entry<V> e = cache.get(key);
        if (e == null) return null;
        if (System.currentTimeMillis() > e.expireAt()) {
            cache.remove(key);
            return null;
        }
        return e.value();
    }

    public void put(K key, V value) {
        cache.put(key, new Entry<>(value, System.currentTimeMillis() + ttlMillis));
        if(cache.size()>capacity){
            cleanUp();
        }
    }

    private void cleanUp() {
        long now = System.currentTimeMillis();
        cache.entrySet().removeIf(en -> now > en.getValue().expireAt());
    }
}
