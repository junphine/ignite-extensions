package de.bwaldvogel.mongo.backend.aggregation.stage;

import de.bwaldvogel.mongo.MongoCollection;

import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.Document;

import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;

/**
 * $collStats must be the first stage in an aggregation pipeline, or else the pipeline returns an error.
 */
public class CollectionStatsStage extends AbstractLookupStage {

    private final MongoCollection<?> collection;

    private Document project;

    public CollectionStatsStage(MongoCollection<?> collection,Document project) {
        this.collection = collection;
        this.project = project;
    }

    @Override
    public String name() {
        return "$collStats";
    }

    @Override
    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        Document stat = new Document();
        stat.put("ns",collection.getFullName());
        stat.put("host",Utils.getHostName());
        stat.put("localTime",Instant.now());

        if(project.containsKey("storageStats")) {
            stat.put("storageStats", collection.getStats());
        }
        if(project.containsKey("count ")) {
            stat.put("count ", collection.count());
        }
        if(project.containsKey("latencyStats ")) {
            Document latencyStats = new Document();

            Document reads = new Document("latency",1L);
            reads.append("ops",1L);
            Document writes = new Document("latency",1L);
            writes.append("ops",1L);
            Document commands = new Document("latency",1L);
            commands.append("ops",1L);
            Document transactions = new Document("latency",1L);
            transactions.append("ops",1L);


            latencyStats.put("reads",reads);
            latencyStats.put("writes",writes);
            latencyStats.put("commands",commands);
            latencyStats.put("transactions",transactions);
            stat.put("latencyStats ", latencyStats);
        }
        return Stream.of(stat);
    }

    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        throw new IllegalArgumentException("$collStats must be the first stage in an aggregation pipeline!");
    }
}
