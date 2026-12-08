package de.bwaldvogel.mongo.backend.ignite;

import de.bwaldvogel.mongo.MongoBackend;
import de.bwaldvogel.mongo.backend.AbstractBackendSpringDataTest;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.ContextConfiguration;

@ContextConfiguration(classes = MemoryBackendSpringDataTest.TestConfig.class)
class MemoryBackendSpringDataTest extends AbstractBackendSpringDataTest {

    static class TestConfig {

        @Bean
        MongoBackend backend() {
            return IgniteBackend.inMemory(0);
        }

    }

}
