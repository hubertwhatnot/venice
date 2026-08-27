package com.linkedin.venice.hadoop.input.recordreader;

import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.serializer.FastSerializerDeserializerFactory;
import com.linkedin.venice.serializer.RecordSerializer;
import org.apache.avro.Schema;


/**
 * An abstraction for a record reader that reads records from the configured input into Avro-serialized keys and values.
 * @param <INPUT_KEY> The format of the key as controlled by the input format
 * @param <INPUT_VALUE> The format of the value as controlled by the input format
 */
public abstract class AbstractVeniceRecordReader<INPUT_KEY, INPUT_VALUE> {
  private Schema keySchema;
  private Schema valueSchema;

  private Schema rmdSchema;

  private RecordSerializer<Object> keySerializer;
  private RecordSerializer<Object> valueSerializer;

  private RecordSerializer<Object> rmdSerializer;

  public Schema getKeySchema() {
    return keySchema;
  }

  public Schema getValueSchema() {
    return valueSchema;
  }

  public Schema getRmdSchema() {
    return rmdSchema;
  }

  /**
   * Configure the record serializers
   */
  protected void configure(Schema keySchema, Schema valueSchema) {
    configure(keySchema, valueSchema, null);
  }

  protected void configure(Schema keySchema, Schema valueSchema, Schema rmdSchema) {
    this.keySchema = keySchema;
    this.valueSchema = valueSchema;
    this.rmdSchema = rmdSchema;
    keySerializer = FastSerializerDeserializerFactory.getFastAvroGenericSerializer(keySchema);
    valueSerializer = FastSerializerDeserializerFactory.getFastAvroGenericSerializer(valueSchema);
    if (rmdSchema != null) {
      rmdSerializer = FastSerializerDeserializerFactory.getFastAvroGenericSerializer(rmdSchema);
    } else {
      rmdSerializer = null;
    }
  }

  /**
   * Whether this record is a DELETE tombstone, as signalled by an explicit marker in the input
   * (see {@link com.linkedin.venice.vpj.VenicePushJobConstants#DELETE_FIELD_PROP}). Base
   * implementation: no marker support.
   */
  protected boolean isDeleted(INPUT_KEY inputKey, INPUT_VALUE inputValue) {
    return false;
  }

  /**
   * Whether an explicit delete marker field is configured. When true, a null value datum is a REAL
   * null value (serialized through the value schema, or rejected if the schema does not permit
   * null) rather than being passed through as a tombstone.
   */
  protected boolean hasDeleteField() {
    return false;
  }

  /**
   * Return an Avro output key
   */
  public abstract Object getAvroKey(INPUT_KEY inputKey, INPUT_VALUE inputValue);

  /**
   * return an Avro output value
   */
  public abstract Object getAvroValue(INPUT_KEY inputKey, INPUT_VALUE inputValue);

  public abstract Object getRmdValue(INPUT_KEY inputKey, INPUT_VALUE inputValue);

  /**
   * Return a serialized output key
   */
  public byte[] getKeyBytes(INPUT_KEY inputKey, INPUT_VALUE inputValue) {
    if (keySerializer == null) {
      throw new VeniceException("Record reader must be configured before calling getKeyBytes");
    }

    Object avroKey = getAvroKey(inputKey, inputValue);

    if (avroKey == null) {
      return null;
    }

    return keySerializer.serialize(avroKey);
  }

  /**
   * Return a serialized output value
   */
  public byte[] getValueBytes(INPUT_KEY inputKey, INPUT_VALUE inputValue) {
    if (valueSerializer == null) {
      throw new VeniceException("Record reader must be configured before calling getValueBytes");
    }

    if (isDeleted(inputKey, inputValue)) {
      // Explicit tombstone: null value bytes, without ever touching the value field
      return null;
    }

    Object avroValue = getAvroValue(inputKey, inputValue);

    if (avroValue == null) {
      if (hasDeleteField()) {
        /**
         * With an explicit delete marker configured, a null datum is a real null value, not a
         * tombstone. Serialize it through the value schema when the schema permits null (the null
         * union branch is real bytes on the wire), and fail loudly otherwise: null in a
         * non-nullable field is corrupt input, and silently treating it as a delete (or a skip)
         * would hide it.
         */
        if (schemaPermitsNull(valueSchema)) {
          return valueSerializer.serialize(null);
        }
        throw new VeniceException(
            "Record has a null value but is not marked as deleted, and the value schema does not permit"
                + " null. Value schema: " + valueSchema);
      }
      return null;
    }

    return valueSerializer.serialize(avroValue);
  }

  private static boolean schemaPermitsNull(Schema schema) {
    if (schema.getType() == Schema.Type.NULL) {
      return true;
    }
    return schema.getType() == Schema.Type.UNION
        && schema.getTypes().stream().anyMatch(branch -> branch.getType() == Schema.Type.NULL);
  }

  public byte[] getRmdBytes(INPUT_KEY inputKey, INPUT_VALUE inputValue) {
    if (rmdSerializer == null) {
      return null;
    }

    Object rmdValue = getRmdValue(inputKey, inputValue);

    if (rmdValue == null) {
      return null;
    }

    return rmdSerializer.serialize(rmdValue);
  }
}
