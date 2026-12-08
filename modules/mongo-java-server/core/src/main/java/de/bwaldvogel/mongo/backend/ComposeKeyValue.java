package de.bwaldvogel.mongo.backend;

import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class ComposeKeyValue extends KeyValue implements Externalizable {

	private static final long serialVersionUID = 1L;

	private Object[] getValues(){
        return (Object[]) this.values;
    }
	private int hashCode = 0;

    private ComposeKeyValue() {
	}

	public ComposeKeyValue(Object... values) {
		super(values);
		this.values = values;
	}


	public int size() {
		return getValues().length;
	}

	public Object get(int index) {
		return getValues()[index];
	}

    public KeyValue copyFrom(int index, Object value){
        ComposeKeyValue kv = new ComposeKeyValue(getValues());
        kv.getValues()[index] = value;
        return kv;
    }

	public Object[] iterator() {
		return getValues();
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		ComposeKeyValue keyValue = (ComposeKeyValue) o;
		return Arrays.equals(getValues(), keyValue.getValues());
	}

	@Override
	public int hashCode() {
		if (hashCode == 0) {
			hashCode = Arrays.hashCode(getValues());
		}
		return hashCode;
	}

	public Stream<Object> stream() {
		return Arrays.stream(getValues());
	}

	public KeyValue normalized() {
		Object[] normalValue = Arrays.copyOf(getValues(), getValues().length);
		for (int i = 0; i < normalValue.length; i++) {
			normalValue[i] = Utils.normalizeValue(getValues()[i]);
		}
		return new ComposeKeyValue(normalValue);
	}

	@Override
	public void writeExternal(ObjectOutput out) throws IOException {
		// TODO Auto-generated method stub
		out.writeObject(getValues());
	}

	@Override
	public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
		// TODO Auto-generated method stub
		this.values = (Object[]) in.readObject();
	}

}
