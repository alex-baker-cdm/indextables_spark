/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.indextables.spark.core

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class RowLocationStreamingStartTest extends AnyFunSuite with Matchers {
  private val split   = "s3a://bucket/companion.split"
  private val failure = "Failed to start streaming retrieval: Failed to load __pq fields for segment 0"

  test("retries an opaque S3 row-location load failure before returning a session") {
    var starts = 0
    val result = RowLocationStreamingStart(split) {
      starts += 1
      if (starts == 1) throw new RuntimeException(failure)
      "session"
    }

    result shouldBe "session"
    starts shouldBe 2
  }

  test("propagates a persistent row-location failure after one retry") {
    var starts = 0
    val last   = new RuntimeException(failure)
    val actual = intercept[RuntimeException] {
      RowLocationStreamingStart(split) {
        starts += 1
        if (starts == 1) throw new RuntimeException(failure)
        throw last
      }
    }

    actual should be theSameInstanceAs last
    starts shouldBe 2
  }

  test("does not retry other startup failures or local split reads") {
    Seq(
      split                         -> "Failed to start streaming retrieval: Warmup failed: access denied",
      split                         -> s"$failure: invalid column type",
      "file:///tmp/companion.split" -> failure
    ).foreach {
      case (path, message) =>
        var starts = 0
        val error  = new RuntimeException(message)
        intercept[RuntimeException] {
          RowLocationStreamingStart(path) {
            starts += 1
            throw error
          }
        } should be theSameInstanceAs error
        starts shouldBe 1
    }
  }
}
