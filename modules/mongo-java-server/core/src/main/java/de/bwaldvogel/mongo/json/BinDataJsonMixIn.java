package de.bwaldvogel.mongo.json;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

abstract class BinDataJsonMixIn {

    @JsonCreator
    BinDataJsonMixIn(@JsonProperty("data") byte[] data) {}

}
