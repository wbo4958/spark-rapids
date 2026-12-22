/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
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

package com.nvidia.spark.rapids.fileio.hadoop

import java.io.EOFException
import java.nio.file.Files
import java.util.{Arrays, Collections}

import ai.rapids.cudf.HostMemoryBuffer
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.fileio.RapidsInputFile
import com.nvidia.spark.rapids.jni.fileio.RapidsInputFile.CopyRange
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FilterFileSystem, LocalFileSystem, Path}
import org.scalatest.funsuite.AnyFunSuite

class HadoopInputFileSuite extends AnyFunSuite {
  private val allocationKey = "parquet.read.allocation.size"

  test("only Hadoop local files use the smaller staging default") {
    val conf = new Configuration(false)
    val local = new LocalFileSystem()
    val other = new FilterFileSystem()
    assertResult(128 * 1024)(HadoopInputFile.getCopyBufferSize(local, conf))
    assertResult(RapidsInputFile.DEFAULT_READ_VECTORED_COPY_BUFFER_SIZE)(
      HadoopInputFile.getCopyBufferSize(other, conf))
    Seq(8192, 8 * 1024 * 1024).foreach { size =>
      conf.setInt(allocationKey, size)
      assertResult(size)(HadoopInputFile.getCopyBufferSize(local, conf))
      assertResult(size)(HadoopInputFile.getCopyBufferSize(other, conf))
    }
  }

  test("a nonpositive local staging override is rejected") {
    val conf = new Configuration()
    Seq(0, -1).foreach { size =>
      conf.setInt(allocationKey, size)
      intercept[IllegalArgumentException] {
        HadoopInputFile.create(new Path("file:///unused"), conf)
      }
    }
  }

  test("local reads preserve disjoint ranges and detect EOF across staging boundaries") {
    val conf = new Configuration()
    val dir = new Path(Files.createTempDirectory("local-rapids-read").toUri)
    val fs = dir.getFileSystem(conf)
    val path = new Path(dir, "input")
    val chunk = 128 * 1024
    val data = Array.tabulate[Byte](4 * chunk)(i => (i % 251).toByte)
    try {
      withResource(fs.create(path))(_.write(data))
      val file = HadoopInputFile.create(path, conf)
      val ranges = Arrays.asList(
        new CopyRange(3, 2 * chunk + 7, 11),
        new CopyRange(2 * chunk + 43, chunk + 5, 2 * chunk + 29))
      val expected = Array.fill[Byte](data.length)(-1)
      ranges.forEach { r =>
        System.arraycopy(data, r.getInputOffset.toInt, expected, r.getOutputOffset.toInt,
          r.getLength.toInt)
      }
      withResource(HostMemoryBuffer.allocate(data.length, false)) { out =>
        out.setMemory(0, data.length, -1.toByte)
        file.readVectored(out, ranges)
        val actual = new Array[Byte](data.length)
        out.getBytes(actual, 0, 0, actual.length)
        assert(Arrays.equals(expected, actual))
        intercept[EOFException] {
          file.readVectored(out, Collections.singletonList(new CopyRange(1, data.length, 0)))
        }
      }
    } finally {
      fs.delete(dir, true)
    }
  }

  test("copy buffer allocation is capped by the largest range") {
    val allocationSize = HadoopInputFile.getCopyBufferAllocationSize(
      Arrays.asList(new CopyRange(0, 1024, 0), new CopyRange(4096, 2048, 1024)),
      8 * 1024 * 1024)

    assertResult(2048)(allocationSize)
  }

  test("configured copy buffer size still limits large ranges") {
    val allocationSize = HadoopInputFile.getCopyBufferAllocationSize(
      Collections.singletonList(new CopyRange(0, 16 * 1024 * 1024, 0)),
      8 * 1024 * 1024)

    assertResult(8 * 1024 * 1024)(allocationSize)
  }
}
