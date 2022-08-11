/*
 * Copyright (c) 2022, NVIDIA CORPORATION.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.rapids.execution.python

import java.io.{DataOutputStream, File, FileOutputStream}
import java.net.Socket

import ai.rapids.cudf._
import com.nvidia.spark.rapids._
import com.nvidia.spark.rapids.jni.CudaIPC
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.api.python.{ChainedPythonFunctions, PythonRDD}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.python.PythonUDFRunner
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

object GpuCudaIpcUtils {

  def debug(batch: ColumnarBatch): Unit = {
    val table = GpuColumnVector.from(batch)
    debug(table)
  }

  def debug(table: Table): Unit = {
    val debug_flag = new File("/tmp/debug-cuda-ipc")
    if (!debug_flag.exists()) {
      return
    }

    val cv = table.getColumn(0)
    println(s"---------------------- for column 0")
    val ptr = cv.getDeviceBufferFor(BufferType.DATA).getAddress();
    CudaIPC.checkGpuMemory(ptr, cv.getRowCount.toInt)
    val handle = CudaIPC.getCudaIpcMemHandle(ptr);
    println("------------- please check /tmp/cuda.ipc")
    val file = new File("/tmp/cuda.ipc")
    if (file.exists) file.delete
    val fileOutputStream = new FileOutputStream(file)
    fileOutputStream.write(handle)
    fileOutputStream.close()

    if (table.getNumberOfColumns > 1) {
      val cv1 = table.getColumn(1)
      println(s"---------------------- for column 1")
      val ptr1 = cv1.getDeviceBufferFor(BufferType.DATA).getAddress();
      CudaIPC.checkGpuMemory(ptr1, cv1.getRowCount.toInt)
      println(s"------------- the distance between ptr and ptr1: ${ptr1 - ptr}")
      println("------------- please check /tmp/cuda.ipc1")
      val handle1 = CudaIPC.getCudaIpcMemHandle(ptr1);
      val file1 = new File("/tmp/cuda.ipc1")
      if (file1.exists) file1.delete
      val fileOutputStream1 = new FileOutputStream(file1)
      fileOutputStream1.write(handle1)
      fileOutputStream1.close()
    }

    Thread.sleep(1000000000)
  }
}

class CudaIpcIterator(
    wrapped: Iterator[ColumnarBatch],
    spillCallback: SpillCallback)
    extends Iterator[ContiguousTable] with Arm {

  override def hasNext: Boolean = wrapped.hasNext

  override def next(): ContiguousTable = {
    GpuSemaphore.acquireIfNecessary(TaskContext.get(), spillCallback.semaphoreWaitTime)
    withResource(wrapped.next()) { batch =>
      withResource(GpuColumnVector.from(batch)) { table =>
        val split = table.contiguousSplit()
        assert(split.length == 1)
        split(0)
      }
    }
  }
}

/**
 * Similar to `PythonUDFRunner`, but exchange data with Python worker via Arrow stream.
 */
class GpuArrowCudaIpcEvalPythonExec(
  funcs: Seq[ChainedPythonFunctions],
  evalType: Int,
  argOffsets: Array[Array[Int]],
  pythonInSchema: StructType,
  timeZoneId: String,
  conf: Map[String, String],
  batchSize: Long,
  semWait: GpuMetric,
  onDataWriteFinished: () => Unit,
  pythonOutSchema: StructType,
  minReadTargetBatchSize: Int = 1,
  spillBack: SpillCallback)
  extends GpuArrowPythonRunner(funcs, evalType, argOffsets, pythonInSchema,
    timeZoneId, conf, batchSize, semWait, onDataWriteFinished,
    pythonOutSchema, minReadTargetBatchSize) {

  //  override val bufferSize: Int = 65536
  //  require(
  //    bufferSize >= 4,
  //    "Pandas execution requires more than 4 bytes. Please set higher buffer. " +
  //      s"Please change '${SQLConf.PANDAS_UDF_BUFFER_SIZE.key}'.")

  protected override def newWriterThread(
    env: SparkEnv,
    worker: Socket,
    inputIterator: Iterator[ColumnarBatch],
    partitionIndex: Int,
    context: TaskContext): WriterThread = {
    new WriterThread(env, worker, inputIterator, partitionIndex, context) {

      protected override def writeCommand(dataOut: DataOutputStream): Unit = {

        // Write config for the worker as a number of key -> value pairs of strings
        dataOut.writeInt(conf.size)
        for ((k, v) <- conf) {
          PythonRDD.writeUTF(k, dataOut)
          PythonRDD.writeUTF(v, dataOut)
        }

        PythonUDFRunner.writeUDFs(dataOut, funcs, argOffsets)
      }

      private def getTableIpcInfo(table: Table): Array[Any] = {
        val columnIpcInfo = new Array[Any](table.getNumberOfColumns)
        for (i <- 0 until table.getNumberOfColumns) {
          columnIpcInfo(i) = CudfColumn.from(table.getColumn(i)).getArrayInterfaceJson
        }
        columnIpcInfo
      }

      protected override def writeIteratorToStream(dataOut: DataOutputStream): Unit = {
        // create schema with all string types
        // TODO, we don't support nested types
        val stringSchema = StructType(
          StructField("in_struct", StructType(
            new StructField("json", StringType, false) :: Nil)) :: Nil)
        val arrowSchema = ArrowUtils.toArrowSchema(stringSchema, timeZoneId)
        val allocator = ArrowUtils.rootAllocator.newChildAllocator(
          s"stdout writer for $pythonExec", 0, Long.MaxValue)
        val root = VectorSchemaRoot.create(arrowSchema, allocator)

        Utils.tryWithSafeFinally {
          val arrowWriter = ArrowWriter.create(root)
          val writer = new ArrowStreamWriter(root, null, dataOut)
          writer.start()

          val itr = new CudaIpcIterator(inputIterator, spillBack)

          while (itr.hasNext) {


//            val table = withResource(inputIterator.next()) { nextBatch =>
//              val table = GpuColumnVector.from(nextBatch)
//              val cv = table.getColumn(0)
//              val hostCv = cv.copyToHost()
//              println(s"xxx = ${hostCv.getInt(0)} ${hostCv.getInt(1)} ${hostCv.getInt(2)}")
//              val cv1 = table.getColumn(1)
//              val hostCv1 = cv1.copyToHost()
//              println(s"xxx = ${hostCv1.getInt(0)} ${hostCv1.getInt(1)} ${hostCv1.getInt(2)}")
//              //              CudaIPC.cudaDeviceSynchronize()
//              table
//            }
//
//            val columnIpcInfo: Array[Any] = getTableIpcInfo(table)
//            val finalIpcs: Array[Any] = columnIpcInfo.map(col =>
//              UTF8String.fromString(col.toString))


            val contiguousTable = itr.next()
            val packedColumns = PackedColumns.parseSerializedColumns(
              contiguousTable.getMetadataDirectBuffer,
              contiguousTable.getBuffer.getAddress,
              contiguousTable.getRowCount)

            val jsons: Array[Any] = Array(UTF8String.fromString(packedColumns.getJson))
            val genericInternalRow = new GenericInternalRow(jsons)
            arrowWriter.write(InternalRow(genericInternalRow))
            arrowWriter.finish()
            writer.writeBatch()
            arrowWriter.reset()
          }
          // end writes footer to the output stream and doesn't clean any resources.
          // It could throw exception if the output stream is closed, so it should be
          // in the try block.
          writer.end()
        } {
          // If we close root and allocator in TaskCompletionListener, there could be a race
          // condition where the writer thread keeps writing to the VectorSchemaRoot while
          // it's being closed by the TaskCompletion listener.
          // Closing root and allocator here is cleaner because root and allocator is owned
          // by the writer thread and is only visible to the writer thread.
          //
          // If the writer thread is interrupted by TaskCompletionListener, it should either
          // (1) in the try block, in which case it will get an InterruptedException when
          // performing io, and goes into the finally block or (2) in the finally block,
          // in which case it will ignore the interruption and close the resources.
          root.close()
          allocator.close()
        }
      }
    }
  }

}
