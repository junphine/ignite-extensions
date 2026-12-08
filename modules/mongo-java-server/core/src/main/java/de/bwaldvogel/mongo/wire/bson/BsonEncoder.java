package de.bwaldvogel.mongo.wire.bson;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.lang.reflect.Array;

import de.bwaldvogel.mongo.backend.CloseableIterator;
import de.bwaldvogel.mongo.backend.Missing;
import de.bwaldvogel.mongo.bson.BinData;
import de.bwaldvogel.mongo.bson.BsonJavaScript;
import de.bwaldvogel.mongo.bson.BsonRegularExpression;
import de.bwaldvogel.mongo.bson.BsonTimestamp;
import de.bwaldvogel.mongo.bson.Decimal128;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.bson.MaxKey;
import de.bwaldvogel.mongo.bson.MinKey;
import de.bwaldvogel.mongo.bson.ObjectId;
import de.bwaldvogel.mongo.wire.BsonConstants;
import io.netty.buffer.ByteBuf;

public class BsonEncoder {

    private BsonEncoder() {
    }

    public static void encodeDocument(Map<String, ?> document, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (String key : document.keySet()) {
            encodeValue(key, document.get(key), out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }


    private static void encodeCString(String data, ByteBuf buffer) {
        byte[] bytes = data.getBytes(StandardCharsets.UTF_8);
        buffer.writeBytes(bytes);
        buffer.writeByte(BsonConstants.STRING_TERMINATION);
    }

    private static void encodeString(String data, ByteBuf buffer) {
        byte[] bytes = data.getBytes(StandardCharsets.UTF_8);
        buffer.writeIntLE(bytes.length + 1);
        buffer.writeBytes(bytes);
        buffer.writeByte(BsonConstants.STRING_TERMINATION);
    }

    private static void encodeValue(String key, Object value, ByteBuf buffer) {
        byte type = determineType(value);
        buffer.writeByte(type);
        encodeCString(key, buffer);
        encodeValue(type, value, buffer);
    }

    private static void encodeValue(String key, double value, ByteBuf buffer) {
        byte type = BsonConstants.TYPE_DOUBLE;
        buffer.writeByte(type);
        encodeCString(key, buffer);
        buffer.writeLongLE(Double.doubleToRawLongBits(value));
    }

    private static void encodeValue(String key, int value, ByteBuf buffer) {
        byte type = BsonConstants.TYPE_INT32;
        buffer.writeByte(type);
        encodeCString(key, buffer);
        buffer.writeIntLE(value);
    }

    private static void encodeValue(String key, long value, ByteBuf buffer) {
        byte type = BsonConstants.TYPE_INT64;
        buffer.writeByte(type);
        encodeCString(key, buffer);
        buffer.writeLongLE(value);
    }

    public static void encodeValue(byte type, Object value, ByteBuf buffer) {
        switch (type) {
            case BsonConstants.TYPE_DOUBLE:
                buffer.writeLongLE(Double.doubleToRawLongBits(((Number) value).doubleValue()));
                break;
            case BsonConstants.TYPE_UTF8_STRING:
                encodeString(value.toString(), buffer);
                break;
            case BsonConstants.TYPE_EMBEDDED_DOCUMENT:
                @SuppressWarnings("unchecked")
                Map<String, ?> valueAsMap = (Map<String, ?>) value;
                encodeDocument(valueAsMap, buffer);
                break;
            case BsonConstants.TYPE_ARRAY:
                List<?> array = collectionToList(value);
                if(array==null){ // is vector
                    encodeArrayToVec(value,buffer);
                }
                else {
                    encodeArray(array, buffer);
                }
                break;
            case BsonConstants.TYPE_DATA:
                if (value instanceof BinData) {
                    byte[] data = ((BinData) value).getData();
                    buffer.writeIntLE(data.length);
                    buffer.writeByte(BsonConstants.BINARY_SUBTYPE_GENERIC);
                    buffer.writeBytes(data);
                }
                else if (value instanceof byte[]) {
                    byte[] data = ((byte[]) value);
                    buffer.writeIntLE(data.length);
                    buffer.writeByte(BsonConstants.BINARY_SUBTYPE_GENERIC);
                    buffer.writeBytes(data);
                }
                else if (value instanceof UUID) {
                    UUID uuid = (UUID) value;
                    buffer.writeIntLE(BsonConstants.LENGTH_UUID);
                    buffer.writeByte(BsonConstants.BINARY_SUBTYPE_UUID);
                    buffer.writeLong(uuid.getMostSignificantBits());
                    buffer.writeLong(uuid.getLeastSignificantBits());
                } else {
                    throw new IllegalArgumentException("Unknown data: " + value.getClass());
                }
                break;
            case BsonConstants.TYPE_OBJECT_ID:
                byte[] bytes = ((ObjectId) value).toByteArray();
                if (bytes.length != BsonConstants.LENGTH_OBJECTID) {
                    throw new IllegalArgumentException("Illegal ObjectId: " + value);
                }
                buffer.writeBytes(bytes);
                break;
            case BsonConstants.TYPE_BOOLEAN:
                if (((Boolean) value).booleanValue()) {
                    buffer.writeByte(BsonConstants.BOOLEAN_VALUE_TRUE);
                } else {
                    buffer.writeByte(BsonConstants.BOOLEAN_VALUE_FALSE);
                }
                break;
            case BsonConstants.TYPE_UTC_DATETIME:
            	if(value instanceof Instant) {
            		Instant instant = (Instant) value;
            		buffer.writeLongLE(instant.toEpochMilli());
            	}
            	else {
            		Date instant = (Date) value;
            		buffer.writeLongLE(instant.getTime());
            	}
                break;
            case BsonConstants.TYPE_REGEX:
                BsonRegularExpression pattern = (BsonRegularExpression) value;
                encodeCString(pattern.getPattern(), buffer);
                encodeCString(pattern.getOptions(), buffer);
                break;
            case BsonConstants.TYPE_INT32:
                buffer.writeIntLE(((Number) value).intValue());
                break;
            case BsonConstants.TYPE_TIMESTAMP:
                if(value instanceof Timestamp) {
                    Timestamp instant = (Timestamp) value;
                    buffer.writeLongLE(instant.getTime());
                }
                else {
                    BsonTimestamp timestamp = (BsonTimestamp) value;
                    buffer.writeLongLE(timestamp.getValue());
                }
                break;
            case BsonConstants.TYPE_INT64:
                buffer.writeLongLE(((Number) value).longValue());
                break;
            case BsonConstants.TYPE_DECIMAL128:
                Decimal128 decimal128 = (Decimal128) value;
                buffer.writeLongLE(decimal128.getLow());
                buffer.writeLongLE(decimal128.getHigh());
                break;
            case BsonConstants.TYPE_MAX_KEY:
            case BsonConstants.TYPE_MIN_KEY:
            case BsonConstants.TYPE_UNDEFINED:
            case BsonConstants.TYPE_NULL:
                // empty
                break;
            case BsonConstants.TYPE_JAVASCRIPT_CODE:
                BsonJavaScript javaScript = (BsonJavaScript) value;
                encodeString(javaScript.getCode(), buffer);
                break;
            case BsonConstants.TYPE_JAVASCRIPT_CODE_WITH_SCOPE:
                throw new IllegalArgumentException("unhandled type: " + value.getClass());
            default:
                throw new IllegalArgumentException("unknown type: " + value.getClass());
        }
    }


    public static byte determineType(Object value) {
        if (value == null) {
            return BsonConstants.TYPE_NULL;
        } else if (value instanceof Map) {
            return BsonConstants.TYPE_EMBEDDED_DOCUMENT;
        } else if (value instanceof ObjectId) {
            return BsonConstants.TYPE_OBJECT_ID;
        } else if (value instanceof Integer || value instanceof Short) {
            return BsonConstants.TYPE_INT32;
        } else if (value instanceof Long) {
            return BsonConstants.TYPE_INT64;
        } else if (value instanceof Decimal128) {
            return BsonConstants.TYPE_DECIMAL128;
        } else if (value instanceof Double || value instanceof Float) {
            return BsonConstants.TYPE_DOUBLE;
        } else if (value instanceof String || value instanceof CharSequence) {
            return BsonConstants.TYPE_UTF8_STRING;
        } else if (value instanceof Boolean) {
            return BsonConstants.TYPE_BOOLEAN;
        } else if (value instanceof BinData || value instanceof UUID || value.getClass()== byte[].class) {
            return BsonConstants.TYPE_DATA;
        } else if (value instanceof Collection<?> || value.getClass().isArray() || value instanceof Iterator<?>) {
            return BsonConstants.TYPE_ARRAY;
        } else if (value instanceof Instant) {
            return BsonConstants.TYPE_UTC_DATETIME;
        } else if (value instanceof BsonTimestamp || value instanceof Timestamp) {
            return BsonConstants.TYPE_TIMESTAMP;
        } else if (value instanceof Instant || value instanceof Date) {
            return BsonConstants.TYPE_UTC_DATETIME;
        } else if (value instanceof BsonRegularExpression) {
            return BsonConstants.TYPE_REGEX;
        } else if (value instanceof MaxKey) {
            return BsonConstants.TYPE_MAX_KEY;
        } else if (value instanceof MinKey) {
            return BsonConstants.TYPE_MIN_KEY;
        } else if (value instanceof BsonJavaScript) {
            return BsonConstants.TYPE_JAVASCRIPT_CODE;
        } else if (value instanceof Missing) {
            throw new IllegalArgumentException("Unexpected missing value. This must not happen. Please report a bug.");
        } else {
            throw new IllegalArgumentException("Unknown type: " + value.getClass());
        }
    }

    public static void encodeArray(List<?> document, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<document.size();i++) {
            String key = String.valueOf(i);
            encodeValue(key, document.get(i), out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    public static void encodeVec(float[] vec, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<vec.length;i++) {
            String key = String.valueOf(i);
            encodeValue(key, vec[i], out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    public static void encodeVec(double[] vec, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<vec.length;i++) {
            String key = String.valueOf(i);
            encodeValue(key, vec[i], out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    public static void encodeVec(int[] vec, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<vec.length;i++) {
            String key = String.valueOf(i);
            encodeValue(key, vec[i], out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    public static void encodeVec(long[] vec, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<vec.length;i++) {
            String key = String.valueOf(i);
            encodeValue(key, vec[i], out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    public static void encodeVec(short[] vec, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<vec.length;i++) {
            String key = String.valueOf(i);
            encodeValue(key, vec[i], out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    public static <T> void encodeVec(T[] vec, ByteBuf out) {
        int indexBefore = out.writerIndex();
        out.writeIntLE(0); // total number of bytes will be written later

        for (int i=0;i<vec.length;i++) {
            String key = String.valueOf(i);
            encodeValue(key, vec[i], out);
        }

        out.writeByte(BsonConstants.TERMINATING_BYTE);
        int indexAfter = out.writerIndex();
        out.writerIndex(indexBefore);
        out.writeIntLE(indexAfter - indexBefore);
        out.writerIndex(indexAfter);
    }

    private static List<?> collectionToList(Object value) {
        if (value instanceof String[]) {
            return Arrays.asList((String[]) value);
        } else if (value instanceof List<?>) {
            return (List<?>) value;
        } else if (value instanceof Collection<?>) {
            return new ArrayList<>((Collection<?>) value);
        } else if (value instanceof Iterator<?>) {
            Iterator documents = (Iterator) value;
            List firstBatch = new ArrayList<>(10);
            while (documents.hasNext()) {
                firstBatch.add(documents.next());
            }
            if(value instanceof CloseableIterator){
                ((CloseableIterator) value).close();
            }
            return firstBatch;
        }
        return null;
    }

    private static void encodeArrayToVec(Object value,ByteBuf out) {
        if (value.getClass().isArray()) {
            int length = Array.getLength(value);
            if(length==0){
                encodeVec(new Object[]{},out);
                return ;
            }
            if(value.getClass().getComponentType()==float.class){
                float[] vec = (float[]) value;
                encodeVec(vec,out);
            }
            else if(value.getClass().getComponentType()==double.class){
                double[] vec = (double[]) value;
                encodeVec(vec,out);
            }
            else if(value.getClass().getComponentType()==int.class){
                int[] vec = (int[]) value;
                encodeVec(vec,out);
            }
            else if(value.getClass().getComponentType()==long.class){
                long[] vec = (long[]) value;
                encodeVec(vec,out);
            }
            else if(value.getClass().getComponentType()==short.class){
                short[] vec = (short[]) value;
                encodeVec(vec,out);
            }
            else if(value.getClass().getComponentType()==char.class){
                char[] data = (char[]) value;
                String str = String.valueOf(data);
                encodeString(str,out);
            }
            else{
                Object[] vec = (Object[]) value;
                encodeVec(vec,out);
            }
        }
    }

}
