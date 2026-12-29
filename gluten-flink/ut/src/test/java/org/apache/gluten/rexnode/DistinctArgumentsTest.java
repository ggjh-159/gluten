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

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DistinctArgumentsTest {
  @Test
  void rejectInvalidArityBeforeLookingUpColumns() {
    RowType input = RowType.of(new BigIntType(), new BigIntType());
    for (List<Integer> arguments : List.of(List.<Integer>of(), List.of(0, 1))) {
      assertThatThrownBy(
              () -> AggregateCallConverter.validateGroupDistinctArguments(arguments, input))
          .isInstanceOf(TableException.class)
          .hasMessageContaining("Velox group aggregation requires one DISTINCT argument");
    }
  }
}
