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

package io.indextables.spark.sync

import java.io.File

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.column.statistics.LongStatistics
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.LogicalTypeAnnotation.{TimestampLogicalTypeAnnotation, TimeUnit}
import org.slf4j.LoggerFactory

private[sync] object ParquetTimestampBounds {
  private val logger = LoggerFactory.getLogger(getClass)

  // Earlier values can depend on Spark's calendar/timezone rebasing mode.
  private val FirstUnambiguousMicros = -2208988800000000L // 1900-01-01 UTC

  def collect(localFiles: Seq[String], excluded: Set[String]): Map[String, (Long, Long)] =
    try {
      val conf = new Configuration(false)
      localFiles.iterator
        .flatMap { file =>
          val input  = HadoopInputFile.fromPath(new Path(new File(file).toURI), conf)
          val reader = ParquetFileReader.open(input)
          try
            reader.getFooter.getBlocks.asScala.iterator
              .filter(_.getRowCount > 0)
              .map { group =>
                group.getColumns.asScala.iterator.flatMap { column =>
                  val path = column.getPath.toArray
                  if (path.length == 1 && !excluded.contains(path(0))) bounds(column).map(path(0) -> _)
                  else None
                }.toMap
              }
              .toVector
          finally reader.close()
        }
        .reduceOption { (left, right) =>
          // A bound is usable only if every nonempty row group supplies it.
          left.flatMap {
            case (name, (low, high)) =>
              right.get(name).map { case (min, max) => name -> (math.min(low, min), math.max(high, max)) }
          }
        }
        .getOrElse(Map.empty)
    } catch {
      case NonFatal(e) =>
        logger.debug("Could not collect companion timestamp bounds from Parquet footers", e)
        Map.empty
    }

  private def bounds(column: ColumnChunkMetaData): Option[(Long, Long)] =
    (column.getPrimitiveType.getLogicalTypeAnnotation, column.getStatistics) match {
      case (timestamp: TimestampLogicalTypeAnnotation, stats: LongStatistics)
          if timestamp.isAdjustedToUTC && stats.hasNonNullValue =>
        val multiplier = timestamp.getUnit match {
          case TimeUnit.MICROS => 1L
          case TimeUnit.MILLIS => 1000L
          case _               => return None
        }
        val min = Math.multiplyExact(stats.getMin, multiplier)
        val max = Math.multiplyExact(stats.getMax, multiplier)
        if (min >= FirstUnambiguousMicros && min <= max) Some((min, max)) else None
      case _ => None
    }
}
