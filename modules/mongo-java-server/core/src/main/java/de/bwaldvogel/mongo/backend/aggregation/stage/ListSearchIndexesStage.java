package de.bwaldvogel.mongo.backend.aggregation.stage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.backend.Index;
import de.bwaldvogel.mongo.backend.IndexKey;
import de.bwaldvogel.mongo.backend.IndexStatus;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.Document;

public class ListSearchIndexesStage extends AbstractLookupStage {

    private final MongoCollection<?> collection;

    private final String name;

    public ListSearchIndexesStage(MongoCollection<?> collection,Document queryParams) {
        this.collection = collection;
        this.name = (String)queryParams.get("name");
    }

    @Override
    public String name() {
        return "$listSearchIndexes";
    }


    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        throw new IllegalArgumentException("$listSearchIndexes must be the first stage in an aggregation pipeline!");
    }

    @Override
    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        return collection.getIndexes().stream().filter(index-> {
                 if(index.isUnique() || !index.isSparse() || !index.isTextIndex() ) return false;
                 if(this.name!=null && index.getName()!=null && !index.getName().equalsIgnoreCase(this.name)){
                     return false;
                 }
                 return true;
            })
            .map(index -> {
                Document indexStats = new Document();
                indexStats.append("name", index.getName());
                indexStats.append("status",index.getStatus().name());
                if(index.getStatus()== IndexStatus.READY){
                    indexStats.append("queryable",true);
                }
                else{
                    indexStats.append("queryable",false);
                }
                Document latestDefinition = convertIndexToAtlasOption(index);
                indexStats.append("latestDefinition", latestDefinition);
                return indexStats;
            });
    }

    public Document convertIndexToAtlasOption(Index<?> index){
        Document definition = new Document();
        Document key = new Document();
        String type = "text";
        for (IndexKey indexKey : index.getKeys()) {
            if(indexKey.textOptions()!=null){
                type = (String)indexKey.textOptions().get("type");
                key.put(indexKey.getKey(),indexKey.textOptions());
            }
        }
        if(type.equals("text")){
            Document mappings = new Document("dynamic",false);
            definition.append("mappings",mappings);
            Document fields = new Document();
            mappings.append("fields",fields);

            key.forEach((f,v)->{
                Document opt = new Document((Document)v);
                fields.append(f,opt);
            });

        }
        else {
            List<Document> fields = new ArrayList<>();
            definition.append("fields",fields);
            key.forEach((field,v)->{
                Document opt = new Document((Document)v);
                opt.append("path",field);
                if(!opt.containsKey("numDimensions"))
                    opt.append("numDimensions",opt.getOrDefault("dimensions",1024));
                fields.add(opt);
            });
        }
        return definition;
    }

}
