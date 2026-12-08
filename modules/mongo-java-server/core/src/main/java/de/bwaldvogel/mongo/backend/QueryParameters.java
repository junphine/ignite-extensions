package de.bwaldvogel.mongo.backend;

import de.bwaldvogel.mongo.bson.Document;

import java.util.List;

public class QueryParameters {
    private final Document querySelector;
    private final int numberToSkip;
    private final int limit;
    private final int batchSize;
    private final Document projection;
    private final Document sort;

    public QueryParameters(Document querySelector, int numberToSkip, int limit, int batchSize, Document projection) {
        this.querySelector = querySelector;
        this.numberToSkip = numberToSkip;
        this.limit = limit;
        this.batchSize = batchSize;
        this.projection = projection;
        this.sort = null;
    }

    public QueryParameters(Document querySelector, int numberToSkip, int limit) {
        this(querySelector, numberToSkip, limit, 0, null);
    }

    public QueryParameters(Document querySelector, int numberToSkip, int limit, int batchSize, Document projection,Document sort) {
        this.querySelector = querySelector;
        this.numberToSkip = numberToSkip;
        this.limit = limit;
        this.batchSize = batchSize;
        this.projection = projection;
        this.sort = sort;
    }

    public Document getQuerySelector() {
        return querySelector;
    }

    public int getNumberToSkip() {
        return numberToSkip;
    }

    public int getLimit() {
        return limit;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public Document getProjection() {
        return projection;
    }

    public Document getSort() {   return sort;    }
}
