package de.bwaldvogel.mongo.backend.aggregation.stage;

import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.backend.IndexKey;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.Document;

public class IndexStatsStage extends AbstractLookupStage {

    private final MongoCollection<?> collection;

    public IndexStatsStage(MongoCollection<?> collection) {
        this.collection = collection;
    }

    @Override
    public String name() {
        return "$indexStats";
    }


    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        throw new IllegalArgumentException("$indexStats must be the first stage in an aggregation pipeline!");
    }

    @Override
    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        return collection.getIndexes().stream()
            .map(index -> {
                Document indexStats = new Document();
                indexStats.append("name", index.getName());
                String type = null;
                Document key = new Document();
                for (IndexKey indexKey : index.getKeys()) {
                    key.append(indexKey.getKey(), indexKey.isAscending() ? 1 : -1);
                    type = indexKey.getType();
                }
                indexStats.append("key", key);
                indexStats.append("host", Utils.getHostName());
                indexStats.append("spec",
                    new Document("key", key)
                        .append("name", index.getName())
                        .append("type", type)
                        .append("v", 2)
                );
                indexStats.append("accesses", new Document()
                    .append("ops", index.getOps())
                    .append("since", Instant.now()));
                return indexStats;
            });
    }

}
