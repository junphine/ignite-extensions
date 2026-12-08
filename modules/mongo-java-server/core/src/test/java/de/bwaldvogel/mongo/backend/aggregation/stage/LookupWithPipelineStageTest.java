package de.bwaldvogel.mongo.backend.aggregation.stage;

import static de.bwaldvogel.mongo.TestUtils.json;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import de.bwaldvogel.mongo.backend.DatabaseResolver;
import de.bwaldvogel.mongo.exception.MongoServerException;
import de.bwaldvogel.mongo.oplog.NoopOplog;

public class LookupWithPipelineStageTest extends AbstractLookupStageTest {

    @Test
    void testUnexpectedConfigurationField() {
        assertThatThrownBy(() -> buildLookupStage("from: 'authors', pipeline: [], as: 'author', unknown: 'hello'"))
            .isInstanceOf(MongoServerException.class)
            .hasMessage("[Error 9] unknown argument to $lookup: unknown");
    }

    private void buildLookupStage(String jsonDocument) {
        DatabaseResolver databaseResolver = databaseName -> {
            throw new UnsupportedOperationException();
        };
        var collectoin = database.resolveCollection("authors", false);
        new LookupWithPipelineStage(json(jsonDocument), collectoin, database, databaseResolver, NoopOplog.get());
    }

}
