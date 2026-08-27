package com.linkedin.venice.hadoop.task.datawriter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.venice.hadoop.input.recordreader.AbstractVeniceRecordReader;
import com.linkedin.venice.utils.VeniceProperties;
import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicReference;
import org.testng.annotations.Test;


public class AbstractInputRecordProcessorTest {
  private static final byte[] KEY_BYTES = "test-key".getBytes();

  @Test
  public void testNullValueSkippedByDefault() throws Exception {
    TestableInputRecordProcessor processor = createProcessor(false);
    DataWriterTaskTracker tracker = mock(DataWriterTaskTracker.class);

    AtomicReference<byte[]> keyRef = new AtomicReference<>();
    AtomicReference<byte[]> valueRef = new AtomicReference<>();
    AtomicReference<byte[]> rmdRef = new AtomicReference<>();

    boolean emitted = processor.testProcess("key", null, keyRef, valueRef, rmdRef, tracker);

    assertFalse(emitted);
    verify(tracker).trackEmptyRecord();
  }

  @Test
  public void testNullValueEmittedAsDeleteWhenInputDeletesEnabled() throws Exception {
    TestableInputRecordProcessor processor = createProcessor(true);
    DataWriterTaskTracker tracker = mock(DataWriterTaskTracker.class);

    AtomicReference<byte[]> keyRef = new AtomicReference<>();
    AtomicReference<byte[]> valueRef = new AtomicReference<>();
    AtomicReference<byte[]> rmdRef = new AtomicReference<>();

    boolean emitted = processor.testProcess("key", null, keyRef, valueRef, rmdRef, tracker);

    assertTrue(emitted);
    assertEquals(keyRef.get(), KEY_BYTES);
    assertNull(valueRef.get());
    assertNull(rmdRef.get());
    verify(tracker, never()).trackEmptyRecord();
    verify(tracker).trackKeySize(KEY_BYTES.length);
    // Deletes carry no value, so no value-size metrics should be recorded
    verify(tracker, never()).trackUncompressedValueSize(anyInt());
  }

  @Test
  public void testNullValueDeletePassesIncomingRmdThrough() throws Exception {
    // Forward compatibility with logical-timestamp reconciliation (timestamp.field): the
    // SparkLogicalTimestampProcessor runs BEFORE this processor and attaches RMD carrying the record's
    // event-time. The delete branch must pass that RMD through untouched, so the partition writer can
    // route the record to the RMD-delete path instead of the plain wall-clock delete.
    TestableInputRecordProcessor processor = createProcessor(true);
    DataWriterTaskTracker tracker = mock(DataWriterTaskTracker.class);
    byte[] incomingRmd = "rmd-with-logical-timestamp".getBytes();

    AtomicReference<byte[]> keyRef = new AtomicReference<>();
    AtomicReference<byte[]> valueRef = new AtomicReference<>();
    AtomicReference<byte[]> rmdRef = new AtomicReference<>();

    boolean emitted = processor.testProcess("key", null, incomingRmd, keyRef, valueRef, rmdRef, tracker);

    assertTrue(emitted);
    assertEquals(keyRef.get(), KEY_BYTES);
    assertNull(valueRef.get());
    assertEquals(rmdRef.get(), incomingRmd);
  }

  /**
   * Minimal concrete subclass exposing the protected {@link AbstractInputRecordProcessor#process} method.
   * The record reader is mocked so a null input value surfaces as a null value byte array, mirroring how
   * a null value field in the input data behaves.
   */
  private static class TestableInputRecordProcessor extends AbstractInputRecordProcessor<String, String> {
    @Override
    protected AbstractVeniceRecordReader<String, String> getRecordReader(VeniceProperties props) {
      throw new UnsupportedOperationException("Not used in tests: the record reader is injected directly");
    }

    @Override
    protected void configureTask(VeniceProperties props) {
      // No-op for testing: fields are injected via reflection
    }

    boolean testProcess(
        String inputKey,
        String inputValue,
        AtomicReference<byte[]> keyRef,
        AtomicReference<byte[]> valueRef,
        AtomicReference<byte[]> rmdRef,
        DataWriterTaskTracker tracker) {
      return testProcess(inputKey, inputValue, null, keyRef, valueRef, rmdRef, tracker);
    }

    boolean testProcess(
        String inputKey,
        String inputValue,
        byte[] inputRmd,
        AtomicReference<byte[]> keyRef,
        AtomicReference<byte[]> valueRef,
        AtomicReference<byte[]> rmdRef,
        DataWriterTaskTracker tracker) {
      return process(inputKey, inputValue, inputRmd, keyRef, valueRef, rmdRef, tracker);
    }
  }

  @SuppressWarnings("unchecked")
  private TestableInputRecordProcessor createProcessor(boolean inputDeletesEnabled) throws Exception {
    TestableInputRecordProcessor processor = new TestableInputRecordProcessor();

    AbstractVeniceRecordReader<String, String> recordReader = mock(AbstractVeniceRecordReader.class);
    when(recordReader.getKeyBytes(any(), any())).thenReturn(KEY_BYTES);
    when(recordReader.getValueBytes(any(), any())).thenReturn(null);
    processor.veniceRecordReader = recordReader;

    Field field = AbstractInputRecordProcessor.class.getDeclaredField("inputDeletesEnabled");
    field.setAccessible(true);
    field.set(processor, inputDeletesEnabled);

    return processor;
  }
}
