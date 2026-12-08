package de.bwaldvogel.mongo.backend;

import java.io.Closeable;
import java.util.List;

import de.bwaldvogel.mongo.bson.Document;

public interface Cursor extends Closeable {
    long getId();

    boolean isEmpty();

    List<Document> takeDocuments(int numberToReturn);

    @Override
    default void close() {
        // do nothing by default
    }
}
