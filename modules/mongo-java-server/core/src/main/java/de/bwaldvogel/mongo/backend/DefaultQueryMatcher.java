package de.bwaldvogel.mongo.backend;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.bwaldvogel.mongo.backend.aggregation.Expression;
import de.bwaldvogel.mongo.bson.BsonRegularExpression;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.bson.MaxKey;
import de.bwaldvogel.mongo.bson.MinKey;
import de.bwaldvogel.mongo.exception.BadValueException;
import de.bwaldvogel.mongo.exception.ErrorCode;
import de.bwaldvogel.mongo.exception.FailedToParseException;
import de.bwaldvogel.mongo.exception.MongoServerError;
import de.bwaldvogel.mongo.exception.MongoServerException;
import de.bwaldvogel.mongo.exception.MongoServerNotYetImplementedException;

public class DefaultQueryMatcher implements QueryMatcher {

    private static final Logger log = LoggerFactory.getLogger(DefaultQueryMatcher.class);

    private Integer lastPosition;

    @Override
    public boolean matches(Document document, Document query) {
        for (Map.Entry<String, Object> kv : query.entrySet()) {
            Object queryValue = kv.getValue();
            String key = kv.getKey();
            validateQueryValue(queryValue, key);
            if (!this.checkMatch(queryValue,key,document)) {
                return false;
            }
        }
        return true;
    }

    protected void validateQueryValue(Object queryValue, String key) {
        if (!(queryValue instanceof Document)) {
            return;
        }
        if (BsonRegularExpression.isRegularExpression(queryValue)) {
            return;
        }
        if (BsonRegularExpression.isTextSearchExpression(queryValue)) {
            return;
        }
        Document queryObject = (Document) queryValue;
        if (!queryObject.keySet().isEmpty() && queryObject.keySet().iterator().next().startsWith("$")) {
            for (String operator : queryObject.keySet()) {
                if (Constants.REFERENCE_KEYS.contains(operator)) {
                    continue;
                }
                if (operator.equals(QueryOperator.TYPE.getValue())) {
                    Object value = queryObject.get(operator);
                    if (value instanceof Collection) {
                        Collection<?> values = (Collection<?>) value;
                        if (values.isEmpty()) {
                            throw new FailedToParseException(key + " must match at least one type");
                        }
                    }
                }
            }
        }
    }

    @Override
    public synchronized Integer matchPosition(Document document, Document query) {
        lastPosition = null;
        for (String key : query.keySet()) {
            if (!checkMatch(query.get(key), key, document)) {
                return null;
            }
        }
        return lastPosition;
    }

    protected List<String> splitKey(String key) {
        List<String> keys = List.of(key.split("\\.", -1));
        for (int i = 0; i < keys.size(); i++) {
            if (keys.get(i).isEmpty() && i != keys.size() - 1) {
                log.warn("Illegal key: '{}'", key);
                return List.of(key);
            }
        }
        return keys;
    }

    private boolean checkMatch(Object queryValue, String key, Object document) {
        return checkMatch(queryValue, splitKey(key), document);
    }

    private boolean checkMatch(Object queryValue, List<String> keys, Object value) {
        if (keys.isEmpty()) {
            throw new MongoServerException("illegal keys: " + keys);
        }

        String firstKey = keys.get(0);

        List<String> subKeys = Collections.emptyList();
        if (keys.size() > 1) {
            subKeys = keys.subList(1, keys.size());
        }

        if (firstKey.equals("$comment")) {
            log.debug("query comment: '{}'", queryValue);
            return true;
        }

        if (QueryFilter.isQueryFilter(firstKey)) {
            QueryFilter filter = QueryFilter.fromValue(firstKey);
            return checkMatch(queryValue, filter, value);
        } else if (firstKey.equals("$text") || firstKey.equals("$search") || firstKey.equals("$sql")){  // add@byron
            return true;
        } else if (firstKey.startsWith("$") && !Constants.REFERENCE_KEYS.contains(firstKey)) {
            throw new BadValueException("unknown top level operator: " + firstKey + ". If you have a field name that starts with a '$' symbol, consider using $getField or $setField.");
        }

        if (value instanceof List<?>) {
            if (firstKey.matches("\\d+")) {
                Object listValue = Utils.getFieldValueListSafe(value, firstKey);
                if (subKeys.isEmpty()) {
                    return checkMatchesValue(queryValue, listValue);
                } else {
                    return checkMatch(queryValue, subKeys, listValue);
                }
            } else if (firstKey.isEmpty()) {
                Assert.isEmpty(subKeys);
                return checkMatchesValue(queryValue, value);
            }
            Collection<?> documentValues = (Collection<?>) value;
            return checkMatchesAnyDocument(queryValue, keys, documentValues);
        }

        if (!subKeys.isEmpty()) {
            Object subObject = Utils.getFieldValueListSafe(value, firstKey);
            return checkMatch(queryValue, subKeys, subObject);
        }

        final Document document;
        final Object documentValue;
        if (Missing.isNullOrMissing(value)) {
            document = null;
            documentValue = Missing.getInstance();
        } else if (value instanceof Document) {
            document = (Document) value;
            documentValue = document.getOrMissing(firstKey);
        } else {
            return checkMatchesValue(queryValue, Missing.getInstance());
        }

        if (documentValue instanceof Collection<?>) {
            Collection<?> documentValues = (Collection<?>) documentValue;

            if (queryValue instanceof Document) {
                Document queryDocument = (Document) queryValue;
                boolean matches = checkMatchesAnyValue(queryDocument, keys, document, documentValues);
                if (matches) {
                    return true;
                }
                if (isInQuery(queryDocument)) {
                    return checkMatchesValue(queryValue, documentValue);
                } else {
                    return false;
                }
            } else if (queryValue instanceof Collection<?>) {
                return checkMatchesValue(queryValue, documentValues);
            } else if (checkMatchesAnyValue(queryValue, documentValues)) {
                return true;
            }
        }

        // final step: value match
        if (queryValue instanceof Collection<?>) { // ['a','b']
            Collection queryAny = (Collection) queryValue;
            for (Object queryOne : queryAny) {
                if (checkMatchesValue(queryOne, documentValue)) {
                    return true;
                }
            }
            return false;
        }

        return checkMatchesValue(queryValue, documentValue);
    }

    protected static boolean isInQuery(Document queryDocument) {
        return queryDocument.keySet().equals(Set.of(QueryOperator.IN.getValue()));
    }

    protected boolean checkMatchesAnyValue(Document queryValue, List<String> keys, Document document, Collection<?> value) {
        Set<String> keySet = queryValue.keySet();

        // clone first
        Document queryValueClone = queryValue.clone();

        for (String queryOperator : keySet) {

            Object subQuery = queryValueClone.remove(queryOperator);

            if (queryOperator.equals(QueryOperator.ALL.getValue())) {
                if (!checkMatchesAllValues(subQuery, value)) {
                    return false;
                }
            } else if (queryOperator.equals(QueryOperator.IN.getValue())) {
                Document inQuery = new Document(queryOperator, subQuery);
                if (!checkMatchesAnyValue(inQuery, value)) {
                    return false;
                }
            } else if (queryOperator.equals(QueryOperator.NOT_IN.getValue())) {
                Document inQuery = new Document(QueryOperator.IN.getValue(), subQuery);
                if (checkMatchesAnyValue(inQuery, value)) {
                    return false;
                }
            } else if (queryOperator.equals(QueryOperator.NOT.getValue())) {
            	if (document == null) {
            		return true; // for ignite backend
            	}
                if (checkMatch(subQuery, keys, document)) {
                    return false;
                }
            } else if (queryOperator.equals(QueryOperator.NOT_EQUALS.getValue())) {
                Document equalQuery = new Document(QueryOperator.EQUAL.getValue(), subQuery);
                if (subQuery instanceof Collection) {
                    if (checkMatchesValue(subQuery, value)) {
                        return false;
                    }
                } else if (checkMatchesAnyValue(equalQuery, value)) {
                    return false;
                }
            } else if (queryOperator.equals(QueryOperator.SIZE.getValue())) {
                Document sizeQuery = new Document(QueryOperator.SIZE.getValue(), subQuery);
                if (!checkMatchesValue(sizeQuery, value)) {
                    return false;
                }
            } else {
                if (!checkMatchesAnyValue(queryValue, value) && !checkMatchesValue(queryValue, value)) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean checkMatch(Object queryValue, QueryFilter filter, Object document) {
        if (filter == QueryFilter.EXPR) {
            Object result = Expression.evaluateDocument(queryValue, (Document) document);
            return Utils.isTrue(result);
        }

        if (!(queryValue instanceof List<?>)) {
            throw new BadValueException("$and/$or/$nor must be a nonempty array");
        }

        @SuppressWarnings("unchecked")
        List<Object> list = (List<Object>) queryValue;
        if (list.isEmpty()) {
            throw new BadValueException("$and/$or/$nor must be a nonempty array");
        }

        for (Object subqueryValue : list) {
            if (!(subqueryValue instanceof Document)) {
                throw new MongoServerError(14817, filter + " elements must be objects");
            }
        }

        switch (filter) {
            case AND:
                for (Object subqueryValue : list) {
                    if (!matches((Document) document, (Document) subqueryValue)) {
                        return false;
                    }
                }
                return true;
            case OR:
                for (Object subqueryValue : list) {
                    if (matches((Document) document, (Document) subqueryValue)) {
                        return true;
                    }
                }
                return false;
            case NOR:
                return !checkMatch(queryValue, QueryFilter.OR, document);
            default:
                throw new MongoServerException("illegal query filter: " + filter + ". must not happen");
        }
    }

    @SuppressWarnings("unchecked")
    private boolean checkMatchesAnyDocument(Object queryValue, List<String> keys, Collection values) {
        if (queryValue instanceof Document) {
            Document queryDocument = (Document) queryValue;
            for (String queryOperator : queryDocument.keySet()) {

                Object subQuery = queryDocument.get(queryOperator);

                if (queryOperator.equals(QueryOperator.ALL.getValue())) {
                    if (!checkMatchesAllValues(subQuery, values)) {
                        return false;
                    }
                }
                else if (queryOperator.equals(QueryOperator.NOT_IN.getValue())) {
                    Document inQuery = new Document(QueryOperator.IN.getValue(), subQuery);
                    if (checkMatchesAnyValue(inQuery, values)) {
                        return false;
                    }
                } else if (queryOperator.equals(QueryOperator.NOT.getValue())) {
                    if (checkMatch(subQuery, keys, values)) {
                        return false;
                    }
                } else if (queryOperator.equals(QueryOperator.NOT_EQUALS.getValue())) {
                    Document equalQuery = new Document(QueryOperator.EQUAL.getValue(), subQuery);
                    if (subQuery instanceof Collection) {
                        if (checkMatchesValue(subQuery, values)) {
                            return false;
                        }
                    } else if (checkMatchesAnyDocument(equalQuery,keys,values)) {
                        return false;
                    }
                } else if (queryOperator.equals(QueryOperator.SIZE.getValue())) {
                    Document sizeQuery = new Document(QueryOperator.SIZE.getValue(), subQuery);
                    if (!checkMatchesValue(sizeQuery, values)) {
                        return false;
                    }
                }
            }
        }
        int i = 0;
        for (Object object : values) {
            if (checkMatch(queryValue, keys, object)) {
                if (lastPosition == null) {
                    lastPosition = Integer.valueOf(i);
                }
                return true;
            }
            i++;
        }
        return false;
    }

    @Override
    public boolean matchesValue(Object queryValue, Object value) {
        return checkMatchesValue(queryValue, value, false);
    }

    protected boolean checkMatchesValue(Object queryValue, Object value) {
        return checkMatchesValue(queryValue, value, true);
    }

    private boolean checkMatchesValue(Object queryValue, Object value, boolean requireExactMatch) {
        if (BsonRegularExpression.isRegularExpression(queryValue)) {
            if (Missing.isNullOrMissing(value)) {
                return false;
            } else {
                BsonRegularExpression pattern = BsonRegularExpression.convertToRegularExpression(queryValue);
                Matcher matcher = pattern.matcher(value.toString());
                return matcher.find();
            }
        }
        if (BsonRegularExpression.isTextSearchExpression(queryValue)) {
            if (Missing.isNullOrMissing(value)) {
                return false;
            } else if(requireExactMatch){
                BsonRegularExpression pattern = BsonRegularExpression.convertToTextSearchExpression(queryValue);
                return  pattern.textSearchMatcher(value.toString());
            } else{
                return true;
            }
        }

        if (queryValue instanceof Document) {
            Document queryObject = (Document) queryValue;

            if (queryObject.keySet().equals(Constants.REFERENCE_KEYS)) {
                if (value instanceof Document) {
                    return matches((Document) value, queryObject);
                } else {
                    return false;
                }
            }

            if (requireExactMatch && value instanceof Document) {
                if (queryObject.keySet().stream().noneMatch(key -> key.startsWith("$"))) {
                    return Utils.nullAwareEquals(value, queryValue);
                }
            }

            for (String key : queryObject.keySet()) {
                Object querySubvalue = queryObject.get(key);
                if (key.startsWith("$")) {
                    if (!checkExpressionMatch(value, querySubvalue, key)) {
                        return false;
                    }
                } else if (Missing.isNullOrMissing(value) && querySubvalue == null) {
                    return false;
                } else if (!checkMatch(querySubvalue, key, value)) {
                    // the value of the query itself can be a complex query
                    return false;
                }
            }
            return true;
        }

        return Utils.nullAwareEquals(value, queryValue);
    }

    private boolean checkMatchesAllValues(Object queryValue, Object values) {
        if (!(queryValue instanceof Collection)) {
            return false;
        }

        Collection<?> list = (Collection<?>) values;
        Collection<?> queryValues = (Collection<?>) queryValue;

        if (queryValues.isEmpty()) {
            return false;
        }

        for (Object query : queryValues) {
            if (!checkMatchesAnyValue(query, list)) {
                return false;
            }
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private boolean checkMatchesElemValues(Object queryValue, Object values) {
        if (!(queryValue instanceof Document)) {
            throw new BadValueException(QueryOperator.ELEM_MATCH.getValue() + " needs an Object");
        }
        if (!(values instanceof Collection)) {
            return false;
        }
        Collection<Object> list = (Collection<Object>) values;
        for (Object value : list) {
            if (checkMatchesValue(queryValue, value, false)) {
                return true;
            }
        }
        return false;
    }

    protected boolean checkMatchesAnyValue(Object queryValue, Collection<?> values) {
        if (queryValue instanceof Document) {
            Document queryDocument = (Document) queryValue;
            if (queryDocument.keySet().equals(Set.of(QueryOperator.ELEM_MATCH.getValue()))) {
                queryValue = queryDocument.get(QueryOperator.ELEM_MATCH.getValue());
            }
        }

        int i = 0;
        for (Object value : values) {
            if (checkMatchesValue(queryValue, value)) {
                if (lastPosition == null) {
                    lastPosition = Integer.valueOf(i);
                }
                return true;
            }
            i++;
        }
        return false;
    }

    private boolean checkExpressionMatch(Object value, Object expressionValue, String operator) {

        if (QueryFilter.isQueryFilter(operator)) {
            QueryFilter filter = QueryFilter.fromValue(operator);
            return checkMatch(expressionValue, filter, value);
        }

        QueryOperator queryOperator = QueryOperator.fromValue(operator);

        switch (queryOperator) {
            case ALL: // modify@byron
                Collection<?> queriedAllObjects = (Collection<?>) expressionValue;
                for (Object o : queriedAllObjects) {
                    if (o instanceof BsonRegularExpression && value instanceof String) {
                        BsonRegularExpression pattern = (BsonRegularExpression) o;
                        if (!pattern.matcher((String) value).find()) {
                            return false;
                        }
                    } else if (value instanceof Collection && !(o instanceof Collection)) {
                        Collection<?> values = (Collection<?>) value;
                        return values.stream().allMatch(v -> Utils.nullAwareEquals(o, v));
                    } else if (!Utils.nullAwareEquals(o, value)) {
                        return false;
                    }
                }
                return true;
            case IN:
                Collection<?> queriedObjects = (Collection<?>) expressionValue;
                for (Object o : queriedObjects) {
                    if (o instanceof BsonRegularExpression && value instanceof String) {
                        BsonRegularExpression pattern = (BsonRegularExpression) o;
                        if (pattern.matcher((String) value).find()) {
                            return true;
                        }
                    } else if (value instanceof Collection && !(o instanceof Collection)) {
                        Collection<?> values = (Collection<?>) value;
                        return values.stream().anyMatch(v -> Utils.nullAwareEquals(o, v));
                    } else if (Utils.nullAwareEquals(o, value)) {
                        return true;
                    }
                }
                return false;
            case NOT:
                return !checkMatchesValue(expressionValue, value);
            case EQUAL:
                return Utils.nullAwareEquals(value, expressionValue);
            case NOT_EQUALS:
                return !Utils.nullAwareEquals(value, expressionValue);
            case NOT_IN:
                return !checkExpressionMatch(value, expressionValue, "$in");
            case EXISTS:
                return ((value instanceof Missing) != Utils.isTrue(expressionValue));
            case GREATER_THAN:
                if (!comparableTypes(value, expressionValue)) {
                    return false;
                }
                return ValueComparator.desc().compare(value, expressionValue) < 0;
            case GREATER_THAN_OR_EQUAL:
                if (!comparableTypes(value, expressionValue)) {
                    return false;
                }
                return ValueComparator.desc().compare(value, expressionValue) <= 0;
            case LESS_THAN:
                if (!comparableTypes(value, expressionValue)) {
                    return false;
                }
                return ValueComparator.asc().compare(value, expressionValue) < 0;
            case LESS_THAN_OR_EQUAL:
                if (!comparableTypes(value, expressionValue)) {
                    return false;
                }
                return ValueComparator.asc().compare(value, expressionValue) <= 0;
            case MOD: {
                if (!(value instanceof Number)) {
                    return false;
                }

                @SuppressWarnings("unchecked")
                List<Number> modValue = (List<Number>) expressionValue;
                return (((Number) value).intValue() % modValue.get(0).intValue() == modValue.get(1).intValue());
            }
            case SIZE: {
                if (!(expressionValue instanceof Number)) {
                    throw new BadValueException("$size needs a number");
                }
                if (!(value instanceof Collection<?>)) {
                    return false;
                }
                int listSize = ((Collection<?>) value).size();
                double matchingSize = ((Number) expressionValue).doubleValue();
                return listSize == matchingSize;
            }
            case TYPE:
                return matchTypes(value, expressionValue);
            case ELEM_MATCH:
                return checkMatchesElemValues(expressionValue, value);
            case NEAR_SPHERE:
                return checkNearSphere(expressionValue, value);
            case GEO_WITHIN:
                return checkGeoWithin(expressionValue, value);
            case SCORE: // todo@byron
                return true;
            case KNN_VECTOR: // todo@byron
                return true;
            case ANN_VECTOR: // todo@byron
                return true;
            case LIMIT:
                return true;
            default:
                throw new IllegalArgumentException("unhandled query operator: " + queryOperator);
        }
    }

    static boolean matchTypes(Object value, Object expressionValue) {
        if (Objects.equals(expressionValue, "number")) {
            List<String> types = Stream.of(BsonType.INT, BsonType.LONG, BsonType.DOUBLE, BsonType.DECIMAL128)
                .map(BsonType::getAlias)
                .collect(Collectors.toList());
            return matchTypes(value, types);
        } else if (expressionValue instanceof String) {
            return matchTypes(value, BsonType.forString((String) expressionValue));
        } else if (expressionValue instanceof Number) {
            return matchTypes(value, BsonType.forNumber((Number) expressionValue));
        } else if (expressionValue instanceof Collection) {
            Collection<?> values = (Collection<?>) expressionValue;
            for (Object type : values) {
                if (matchTypes(value, type)) {
                    return true;
                }
            }
            return false;
        } else {
            throw new MongoServerError(ErrorCode.TypeMismatch, "type must be represented as a number or a string");
        }
    }

    private static boolean matchTypes(Object value, BsonType type) {
        return type.matches(value);
    }

    private boolean comparableTypes(Object value, Object expressionValue) {
        if (expressionValue instanceof MinKey || expressionValue instanceof MaxKey) {
            return true;
        }
        value = Utils.normalizeValue(value);
        expressionValue = Utils.normalizeValue(expressionValue);
        if (value == null || expressionValue == null) {
            return false;
        }

        if (value instanceof Number && expressionValue instanceof Number) {
            return true;
        }

        return value.getClass().equals(expressionValue.getClass());
    }

    private boolean checkNearSphere(Object expressionValue, Object value) {
        log.debug("Expression value: {}, value: {}", expressionValue, value);
        throw new MongoServerNotYetImplementedException(132, QueryOperator.NEAR_SPHERE.getValue());
    }

    private boolean checkGeoWithin(Object expressionValue, Object value) {
        log.debug("Expression value: {}, value: {}", expressionValue, value);
        throw new MongoServerNotYetImplementedException(132, QueryOperator.GEO_WITHIN.getValue());
    }

}
