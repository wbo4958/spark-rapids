package com.nvidia.spark.rapids;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Base64;

import com.nvidia.spark.rapids.jni.CudaIPC;

class SerializedColumn {
  public static final int SIZE_OF_SERIALIZED_COLUMN = (Integer.SIZE * 6 + Long.SIZE * 2) / 8;
  private final int typeId;
  private final int scale;
  private final int size;
  private final int null_count;
  private final long dataOffset;      // offset into contiguous data buffer, or -1 if column data is null
  private final long nullMaskOffset;  // offset into contiguous data buffer, or -1 if column data is null
  private final int numChildren;
  // Explicitly pad to avoid uninitialized padding bits, allowing `serialized_column` to be bit-wise
  // comparable
  private final int pad;

  public SerializedColumn(int typeId, int scale, int size, int null_count, long dataOffset,
                          long nullMaskOffset, int numChildren, int pad) {
    this.typeId = typeId;
    this.scale = scale;
    this.size = size;
    this.null_count = null_count;
    this.dataOffset = dataOffset;
    this.nullMaskOffset = nullMaskOffset;
    this.numChildren = numChildren;
    this.pad = pad;
  }

  public int getTypeId() {
    return typeId;
  }

  public int getScale() {
    return scale;
  }

  public int getSize() {
    return size;
  }

  public int getNull_count() {
    return null_count;
  }

  public long getDataOffset() {
    return dataOffset;
  }

  public long getNullMaskOffset() {
    return nullMaskOffset;
  }

  public int getNumChildren() {
    return numChildren;
  }

  public int getPad() {
    return pad;
  }
}

public class PackedColumns {
  private ArrayList<SerializedColumn> serializedColumns;
  private final long rowCount;
  private final int numColumns;
  private final long gpuDataPtr;

  private String json;

  PackedColumns(long gpuDataPtr, long rowCount, int numColumns) {
    serializedColumns = new ArrayList<>();
    this.gpuDataPtr = gpuDataPtr;
    this.rowCount = rowCount;
    this.numColumns = numColumns;
  }

  public String getJson() {
    if (json == null) {
      json = getJsonInternal();
    }
    return json;
  }

  private String getJsonInternal() {
    StringBuilder sb = new StringBuilder();
    sb.append("{");
    sb.append("\"rowCount\":");
    sb.append(rowCount);
    sb.append(",\"numColumns\":");
    sb.append(numColumns);
    sb.append(",\"gpuDataPtr\":");
    byte[] bytes = CudaIPC.getCudaIpcMemHandle(gpuDataPtr);
    String cudaIpcInfo = Base64.getEncoder().encodeToString(bytes);
    sb.append("\"" + cudaIpcInfo + "\"");
    sb.append(",\"serializedColumns\":[");
    for (int i = 0; i < serializedColumns.size(); i++) {
      SerializedColumn serializedColumn = serializedColumns.get(i);
      sb.append("{");
      sb.append("\"typeId\":");
      sb.append(serializedColumn.getTypeId());
      sb.append(",\"scale\":");
      sb.append(serializedColumn.getScale());
      sb.append(",\"size\":");
      sb.append(serializedColumn.getSize());
      sb.append(",\"null_count\":");
      sb.append(serializedColumn.getNull_count());
      sb.append(",\"dataOffset\":");
      sb.append(serializedColumn.getDataOffset());
      sb.append(",\"nullMaskOffset\":");
      sb.append(serializedColumn.getNullMaskOffset());
      sb.append(",\"numChildren\":");
      sb.append(serializedColumn.getNumChildren());
      sb.append(",\"pad\":");
      sb.append(serializedColumn.getPad());
      sb.append("}");
      if (i < serializedColumns.size() - 1) {
        sb.append(",");
      }
    }
    sb.append("]}");
    return sb.toString();
  }

  private void addSerializedColumn(SerializedColumn serializedColumn) {
    serializedColumns.add(serializedColumn);
  }

  private static SerializedColumn parseSingleSerializedColumn(ByteBuffer byteBuffer) {
    int typeId = byteBuffer.getInt();
    int scale = byteBuffer.getInt();
    int size = byteBuffer.getInt();
    int null_count = byteBuffer.getInt();
    long dataOffset = byteBuffer.getLong();
    long nullMaskOffset = byteBuffer.getLong();
    int numChildren = byteBuffer.getInt();
    int pad = byteBuffer.getInt();
    return new SerializedColumn(typeId, scale, size, null_count, dataOffset, nullMaskOffset,
        numChildren, pad);
  }

  public static PackedColumns parseSerializedColumns(ByteBuffer byteBuffer,
                                                     long gpuDataPtr,
                                                     long rows) {
    byteBuffer.order(ByteOrder.nativeOrder());
    byteBuffer.position(0);
    SerializedColumn first = parseSingleSerializedColumn(byteBuffer);

    PackedColumns serializedColumns = new PackedColumns(gpuDataPtr, rows, first.getSize());

    for (int i = 0; i < first.getSize(); i++) {
      byteBuffer.position((i+1) * SerializedColumn.SIZE_OF_SERIALIZED_COLUMN);
      SerializedColumn serializedColumn = parseSingleSerializedColumn(byteBuffer);
      serializedColumns.addSerializedColumn(serializedColumn);
    }

    byteBuffer.rewind();
    return serializedColumns;
  }
}