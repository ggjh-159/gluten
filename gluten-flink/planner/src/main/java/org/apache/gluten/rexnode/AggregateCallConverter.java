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
package org.apache.gluten.rexnode;

import io.github.zhztheplayer.velox4j.aggregate.Aggregate;
import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.Type;
import io.github.zhztheplayer.velox4j.window.BoundType;
import io.github.zhztheplayer.velox4j.window.Frame;
import io.github.zhztheplayer.velox4j.window.WindowFunction;
import io.github.zhztheplayer.velox4j.window.WindowType;

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.types.logical.RowType;

import org.apache.calcite.rel.core.AggregateCall;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/** Convertor to convert AggregateCall to velox Aggregate */
public class AggregateCallConverter {

  /** Check the streaming group aggregation contract before translating the input. */
  public static void validateGroupDistinctArguments(List<Integer> arguments, RowType inputRowType) {
    if (arguments.size() != 1) {
      throw new TableException("Velox group aggregation requires one DISTINCT argument.");
    }
    switch (inputRowType.getTypeAt(arguments.get(0)).getTypeRoot()) {
      case BOOLEAN:
      case TINYINT:
      case INTEGER:
      case BIGINT:
      case DOUBLE:
      case DECIMAL:
      case CHAR:
      case VARCHAR:
      case DATE:
      case TIME_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        break;
      default:
        throw new TableException(
            "Unsupported Velox DISTINCT argument type for "
                + inputRowType.getTypeAt(arguments.get(0)));
    }
  }

  public static Aggregate toAggregate(
      AggregateCall aggregateCall, io.github.zhztheplayer.velox4j.type.RowType inputType) {
    List<Type> rawTypes = new ArrayList<>();
    for (int arg : aggregateCall.getArgList()) {
      rawTypes.add(inputType.getChildren().get(arg));
    }
    CallTypedExpr call = toCall(aggregateCall, inputType);
    FieldAccessTypedExpr mask = null;
    if (aggregateCall.hasFilter()) {
      int filterArg = aggregateCall.filterArg;
      mask =
          FieldAccessTypedExpr.create(
              inputType.getChildren().get(filterArg), inputType.getNames().get(filterArg));
    }
    return new Aggregate(call, rawTypes, mask, List.of(), List.of(), aggregateCall.isDistinct());
  }

  public static List<Aggregate> toAggregates(
      AggregateCall[] aggregateCalls, io.github.zhztheplayer.velox4j.type.RowType inputType) {
    List<Aggregate> aggregates =
        Arrays.stream(aggregateCalls)
            .map(aggregateCall -> toAggregate(aggregateCall, inputType))
            .collect(Collectors.toList());
    return aggregates;
  }

  public static WindowFunction toFunction(
      AggregateCall aggregateCall, io.github.zhztheplayer.velox4j.type.RowType inputType) {
    CallTypedExpr call = toCall(aggregateCall, inputType);
    Frame frame =
        new Frame(WindowType.KROWS, BoundType.KCURRENTROW, null, BoundType.KCURRENTROW, null);
    return new WindowFunction(call, frame, false);
  }

  public static List<WindowFunction> toFunctions(
      AggregateCall[] aggregateCalls, io.github.zhztheplayer.velox4j.type.RowType inputType) {
    List<WindowFunction> aggregates =
        Arrays.stream(aggregateCalls)
            .map(aggregateCall -> toFunction(aggregateCall, inputType))
            .collect(Collectors.toList());
    return aggregates;
  }

  private static CallTypedExpr toCall(
      AggregateCall aggregateCall, io.github.zhztheplayer.velox4j.type.RowType inputType) {
    List<TypedExpr> args = new ArrayList<>();
    List<Type> rawTypes = new ArrayList<>();
    for (int arg : aggregateCall.getArgList()) {
      args.add(
          FieldAccessTypedExpr.create(
              inputType.getChildren().get(arg), inputType.getNames().get(arg)));
      rawTypes.add(inputType.getChildren().get(arg));
    }
    return convertAggregation(
        aggregateCall.getAggregation().getName(),
        args,
        RexNodeConverter.toType(aggregateCall.getType()));
  }

  private static CallTypedExpr convertAggregation(String name, List<TypedExpr> args, Type outType) {
    return new CallTypedExpr(outType, args, name.toLowerCase());
  }
}
