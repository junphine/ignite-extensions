package de.bwaldvogel.mongo.backend;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

import de.bwaldvogel.mongo.exception.CursorNotFoundException;

public class CursorRegistry {

    private final ConcurrentMap<Long, Cursor> cursors = new ConcurrentHashMap<>();
    private final AtomicLong cursorIdCounter = new AtomicLong();

    public long generateCursorId() {
        return cursorIdCounter.incrementAndGet();
    }

    public Cursor getCursor(long cursorId) {
        Cursor cursor = cursors.get(cursorId);
        if (cursor == null) {
            throw new CursorNotFoundException(cursorId);
        }
        return cursor;
    }

    public boolean remove(Cursor cursor) {
        return remove(cursor.getId());
    }

    public boolean remove(long cursorId) {
        Cursor cursor = cursors.remove(cursorId);
        if(cursor!=null){
            cursor.close();
            return true;
        }
        return false;
    }

    public void add(Cursor cursor) {
        Cursor previousValue = cursors.put(cursor.getId(), cursor);
        Assert.isNull(previousValue);
    }

    public int size() {
        return cursors.size();
    }

    public List<Long> clear(){
        List<Long> cursorsKilled = new ArrayList<>();
        for(Map.Entry<Long, Cursor> ent: cursors.entrySet()){
            if(ent.getValue()!=null){
                cursorsKilled.add(ent.getKey());
                ent.getValue().close();
            }
        }
        cursors.clear();
        return cursorsKilled;
    }

}
