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

import io.indextables.spark.util.ConfigNormalization
import org.scalatest.funsuite.AnyFunSuite

class ColumnarStreamingSessionRetryTest extends AnyFunSuite {
  private val droppedConnection =
    "Failed to start streaming retrieval: Warmup failed: dispatch failure: other: client error (SendRequest): " +
      "connection closed before message completed (DispatchFailure(DispatchFailure { source: ConnectorError { " +
      "kind: Other(Some(TransientError)), source: hyper_util::client::legacy::Error(SendRequest, " +
      "hyper::Error(IncompleteMessage)), connection: Unknown } }))"

  private val connectTimeout =
    "Failed to start streaming retrieval: Warmup failed: dispatch failure: timeout: client error (Connect): " +
      "HTTP connect timeout occurred after 3.1s: timed out"

  test("retries a dropped S3 connection before the streaming session starts") {
    var calls   = 0
    val session = new Object
    val result = ColumnarPartitionReader.startStreamingSession("test.split", Map.empty) {
      calls += 1
      if (calls == 1) throw new RuntimeException(droppedConnection)
      session
    }
    assert(result eq session)
    assert(calls == 2)
  }

  test("retries an S3 connect timeout before the streaming session starts") {
    var calls   = 0
    val session = new Object
    val result = ColumnarPartitionReader.startStreamingSession("test.split", Map.empty) {
      calls += 1
      if (calls == 1) throw new RuntimeException(connectTimeout)
      session
    }
    assert(result eq session)
    assert(calls == 2)
  }

  test("stops retrying after the configured attempt limit") {
    var calls = 0
    val error = new RuntimeException(droppedConnection)
    val thrown = intercept[RuntimeException] {
      ColumnarPartitionReader.startStreamingSession(
        "test.split",
        Map("spark.indextables.read.streamingStart.maxAttempts" -> "2")
      ) {
        calls += 1
        throw error
      }
    }
    assert(thrown eq error)
    assert(calls == 2)
  }

  test("does not retry credentials or other dispatch failures") {
    Seq(
      "Failed to start streaming retrieval: Warmup failed: ExpiredToken",
      droppedConnection.replace("TransientError", "Unknown"),
      connectTimeout.replace("(Connect): HTTP connect timeout", "(SendRequest): HTTP read timeout"),
      "Failed to start streaming retrieval: Warmup failed: dispatch failure: DNS error"
    ).foreach { message =>
      var calls = 0
      val error = new RuntimeException(message)
      val thrown = intercept[RuntimeException] {
        ColumnarPartitionReader.startStreamingSession("test.split", Map.empty) {
          calls += 1
          throw error
        }
      }
      assert(thrown eq error)
      assert(calls == 1)
    }
  }

  test("honors retry attempt precedence across differently cased configuration keys") {
    val key           = "spark.indextables.read.streamingStart.maxAttempts"
    val hadoopOptions = Map("spark.indextables.read.streamingstart.maxattempts" -> "1")
    val sparkOptions  = Map(key -> "2")
    val readOptions   = Map("spark.indextables.read.streamingstart.maxattempts" -> "3")

    Seq(
      ConfigNormalization.mergeWithPrecedence(hadoopOptions, sparkOptions)              -> 2,
      ConfigNormalization.mergeWithPrecedence(hadoopOptions, sparkOptions, readOptions) -> 3
    ).foreach {
      case (config, expectedAttempts) =>
        var calls = 0
        intercept[RuntimeException] {
          ColumnarPartitionReader.startStreamingSession("test.split", config) {
            calls += 1
            throw new RuntimeException(droppedConnection)
          }
        }
        assert(calls == expectedAttempts)
    }
  }
}
