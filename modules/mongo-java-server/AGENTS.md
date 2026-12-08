# AGENTS.md

Fake MongoDB server in Java: implements the MongoDB wire protocol over Netty for use in integration tests. This is a fork of `bwaldvogel/mongo-java-server`; `README.md` still contains upstream content for H2/PostgreSQL backends that do not exist here.

## Build and test

- Build with the Maven wrapper (pins Maven 3.9.16): `./mvnw clean verify` (Windows: `mvnw.cmd clean verify`). Requires JDK 17+.
- **Tests are skipped by default** via `<skipTests>true</skipTests>` in the root `pom.xml`, so `verify` compiles test sources but Surefire reports `Tests are skipped`. Run tests with `-DskipTests=false`.
- Focused test examples:
  - `./mvnw -pl core test -DskipTests=false -Dtest=NumericUtilsTest`
  - `./mvnw -pl memory-backend -am test "-DskipTests=false" "-Dtest=DocumentIterableTest" "-Dsurefire.failIfNoSpecifiedTests=false"`
  On PowerShell, `-D` arguments containing dots must be quoted (as above), otherwise PowerShell mangles them.
- Maven modules/artifacts: `core` → `mongo-java-server-core`, `memory-backend` → `mongo-java-server-memory-backend`, `test-common` → `mongo-java-server-test-common`, `gmongo` (group `com.gmongo`, version `4.2.0`), and `bundle` → the published `mongo-java-server` aggregate plus the `-all` shaded jar.
- `test-common/src/test` contains Testcontainers-based comparisons against a real MongoDB; those need Docker.
- `gmongo` uses Groovy/JUnit 4 and its integration tests (e.g. `IntegrationTestCase`) expect a real MongoDB at `localhost:2701`.
- There are no lint/formatter/typecheck tasks. Follow `.editorconfig`: UTF-8, LF, 4-space indent, 120 columns. Import order is static, `java`, `javax`, `org`, `com`, then everything else, with blank lines between groups.
- CI (`.github/workflows/maven.yml`) runs `mvn verify` on JDK 17 and 21; tests are skipped there too.
- README's H2/PostgreSQL backend sections are upstream leftovers; only `core`, `memory-backend`, `test-common`, and `gmongo` exist.

## Layout

- `core/` — wire protocol, custom BSON, backend abstraction, commands, aggregation; no storage. `MongoServer` wires the Netty pipeline.
- `memory-backend/` — `MemoryBackend` plus its `MemoryDatabase`/`MemoryCollection`; the default implementation.
- `test-common/` — shared abstract test suites and fixtures in `src/main/java` (e.g. `AbstractBackendTest`, `AbstractAggregationTest`, `MongoServerTest`, Spring Data entities), consumed by backend test modules. Backend tests usually only implement `createBackend()`.
- `gmongo/` — separate Groovy wrapper around the MongoDB Java driver, versioned independently (`4.2.0`).
- `bundle/` — empty jar aggregating `core` + `memory-backend`; also builds `bundle/target/mongo-java-server-<version>-all.jar` via Maven Shade.

## Implementation notes

- Production code uses `de.bwaldvogel.mongo.bson.Document` (ordered map, custom BSON), **not** `org.bson.Document` or `com.mongodb.*`. The official driver is only used by tests and `test-common`.
- Server-level commands are an if/else chain in `AbstractMongoBackend.handleCommand`; database-level CRUD/collection commands are in `AbstractMongoDatabase.handleCommand`, which delegates to `MongoCollection` implementations. Add new commands to the appropriate chain.
- Aggregation stages are constructed explicitly in `Aggregation.fromPipeline`; add stage classes under `backend/aggregation/stage` and expressions under `backend/aggregation`.
- Wire changes touch `MongoWireProtocolHandler` (decodes only `OP_QUERY`/`OP_MSG`), `MongoDatabaseHandler` (dispatch), and `MongoWireReplyEncoder`/`MongoWireMessageEncoder` (replies).
- Most backend behavior tests are inherited from the very large `AbstractBackendTest`; update shared expectations in `test-common` rather than duplicating tests per backend.
- This fork already adds session/transaction commands, search-index commands, `$search`/`$vectorSearch`/`$listSearchIndexes`, and `$collStats`/`$indexStats`; inspect existing code before assuming upstream behavior.
