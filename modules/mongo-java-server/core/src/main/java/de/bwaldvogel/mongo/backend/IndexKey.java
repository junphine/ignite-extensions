package de.bwaldvogel.mongo.backend;

import de.bwaldvogel.mongo.bson.Document;

public class IndexKey {

    private final String key;
    private final boolean ascending;
    private final Document textOptions;

    public IndexKey(String key, boolean ascending) {
        this.key = key;
        this.ascending = ascending;
        this.textOptions = null;
    }

    public IndexKey(String key, boolean ascending, Document textOptions) {
        this.key = key;
        this.ascending = ascending;
        this.textOptions = textOptions;
    }

    public String getKey() {
        return key;
    }

    public String getType() {
        if(textOptions==null)
            return null;
        return textOptions.getString("type");
    }

    public boolean isAscending() {
        return ascending;
    }

    @Override
    public String toString() {
        String type = "";
        if(isText()){
            type = ",type="+getType();
        }
        else{
            type = (ascending ? "ASC" : "DESC");
        }
        return getClass().getSimpleName() + "[key=" + key + " " + type+"]";
    }

	public boolean isText() {
		return textOptions!=null;
	}

    public Document textOptions() {
        return textOptions;
    }
}
