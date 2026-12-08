package de.bwaldvogel.mongo.backend;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;


import de.bwaldvogel.mongo.bson.Document;

public class InMemoryCursor extends AbstractCursor {

    private Iterator<Document> remainingDocuments;

    public InMemoryCursor(long cursorId, Iterator<Document> remainingDocuments) {
        super(cursorId);
        //Assert.notEmpty(remainingDocuments);
        this.remainingDocuments = remainingDocuments;
    }

    @Override
    public boolean isEmpty() {
        return !remainingDocuments.hasNext();
    }

    @Override
    public List<Document> takeDocuments(int numberToReturn) {
        Assert.isTrue(numberToReturn > 0, () -> "Illegal number to return: " + numberToReturn);
        List<Document> documents = new ArrayList<>(numberToReturn);
        while(remainingDocuments.hasNext()){
            documents.add(remainingDocuments.next());
            if(documents.size()>=numberToReturn){
                break;
            }
        }
        return documents;
    }

    @Override
    public void close() {
        if(remainingDocuments instanceof AutoCloseable){
            try {
                ((AutoCloseable)remainingDocuments).close();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

    }
}
