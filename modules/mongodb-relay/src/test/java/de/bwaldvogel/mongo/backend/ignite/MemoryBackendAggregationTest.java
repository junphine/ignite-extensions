package de.bwaldvogel.mongo.backend.ignite;

import de.bwaldvogel.mongo.MongoBackend;
import de.bwaldvogel.mongo.backend.AbstractAggregationTest;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.List;

import static de.bwaldvogel.mongo.backend.TestUtils.json;
import static de.bwaldvogel.mongo.backend.TestUtils.jsonList;

class MemoryBackendAggregationTest extends AbstractAggregationTest {

    @Override
    protected MongoBackend createBackend() throws Exception {
        return IgniteBackend.inMemory(0);
    }

    @Test
    void testAggregateWithUnionWithDocuments() {
        collection.insertOne(json("_id: 1"));

        List<Document> pipeline = jsonList(
            "$unionWith: {coll: '$documents', pipeline: [{$documents: [{_id: 2}, {_id: 3}]}]}");

        assertThat(collection.aggregate(pipeline))
            .containsExactly(
                json("_id: 1"),
                json("_id: 2"),
                json("_id: 3")
            );
    }

}
