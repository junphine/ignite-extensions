package de.bwaldvogel.mongo.backend.aggregation.stage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.bson.Json;
import de.bwaldvogel.mongo.exception.FailedToParseException;

abstract public class AbstractLookupStage implements AggregationStage {

    static final String FROM = "from";
    static final String AS = "as";

    @Override
    public String name() {
        return "$lookup";
    }

    protected Boolean hasVariables = null;

    String readStringConfigurationProperty(Document configuration, String name) {
        Object value = configuration.get(name);
        if (value == null) {
            throw new FailedToParseException("missing '" + name + "' option to " + name() + " stage specification: " + configuration);
        }
        if (value instanceof String string) {
            return string;
        }
        throw new FailedToParseException("'" + name + "' option to " + name() + " must be a string, but was type " + Utils.describeType(value));
    }

    Document readOptionalDocumentArgument(Document configuration, String name) {
        Object value = configuration.get(name);
        if (value == null) {
            return new Document();
        }
        if (value instanceof Document document) {
            return document;
        }
        throw new FailedToParseException(name() + " argument '" + name + ": " + Json.toJsonValue(value) + "' must be an object, is type " + Utils.describeType(value));
    }

    Integer readOptionalIntegerConfigurationProperty(Document configuration, String name) {
        Object value = configuration.get(name);
        if (value == null) {
            return null;
        }
        if (value instanceof Integer) {
            return (Integer) value;
        }
        if (value instanceof String) {
            return Integer.parseInt(value.toString());
        }
        throw new FailedToParseException("'" + name + "' option to \" + stageName + \" must be a integer, but was type " + Utils.describeType(value));
    }

    Integer readIntegerConfigurationProperty(Document configuration, String name, Integer defaultValue) {
        Object value = configuration.get(name);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Integer) {
            return (Integer) value;
        }
        if (value instanceof String) {
            return Integer.parseInt(value.toString());
        }
        throw new FailedToParseException("'" + name + "' option to \" + stageName + \" must be a integer, but was type " + Utils.describeType(value));
    }

    void ensureAllConfigurationPropertiesAreKnown(Document configuration, Set<String> configurationKeys) {
        for (String name : configuration.keySet()) {
            if (!configurationKeys.contains(name)) {
                String message = "unknown argument to " + name() + ": " + name;
                throw new FailedToParseException(message);
            }
        }
    }

    public abstract Stream<Document> findMatchedDocuments(Map<String, Object> variables);

    protected Document fillVariables(Document doc,Map<String, Object> variables) {
        if(hasVariables!=null && !hasVariables){
            return doc;
        }
        hasVariables = false;
        for(Map.Entry<String,Object> ent: doc.entrySet()){
            if(ent.getValue() instanceof Document){
                ent.setValue(fillVariables((Document)ent.getValue(),variables));
            }
            else if(ent.getValue() instanceof List){
                List<Object> list = (List<Object>) ent.getValue();
                List<Object> list2 = null;
                for(int i=0;i<list.size();i++){
                    Object item = list.get(i);
                    if(item instanceof Document){
                        list.set(i,fillVariables((Document)item,variables));
                    }
                    else if(item instanceof String && item.toString().startsWith("$$")){
                        hasVariables = true;
                        Object value = variables.get(item.toString().substring(1));
                        if(value==null){
                            list.set(i,value);
                            //- throw new IllegalArgumentException("unknown variable: "+item);
                        }
                        else {
                            if(list2==null) {
                                list2 = new ArrayList<Object>(list);
                            }
                            list2.set(i,value);
                        }
                    }
                }
                if(list2!=null){
                    ent.setValue(list2);
                }
            }
            else if(ent.getValue() instanceof String && ((String)ent.getValue()).startsWith("$$")){
                hasVariables = true;
                Object value = variables.get(ent.getValue().toString().substring(1));
                if(value==null){
                    ent.setValue(value);
                    //- throw new IllegalArgumentException("unknown variable: "+ent.getKey());
                }
                else {
                    ent.setValue(value);
                }
            }
        }
        return doc;
    }

}
