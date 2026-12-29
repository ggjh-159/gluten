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
package org.apache.gluten.table.runtime.stream.custom;

import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import io.github.zhztheplayer.velox4j.aggregate.Aggregate;
import io.github.zhztheplayer.velox4j.plan.GroupAggregationNode;
import io.github.zhztheplayer.velox4j.plan.GroupAggsHandlerNode;

import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableException;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercise native group aggregation through streaming SQL. */
class GroupAggregateGuardTest extends GlutenStreamingTestBase {

  @Override
  @BeforeEach
  public void before() throws Exception {
    super.before();
    createSimpleBoundedValuesTable(
        "agg_input", "k BIGINT, c BIGINT", List.of(Row.of(1L, 10L), Row.of(1L, 10L)));
  }

  @Test
  void testDistinctOffloads() {
    assertThat(offloaded("COUNT(DISTINCT c)"))
        .extracting(Aggregate::isDistinct)
        .containsExactly(true);
  }

  @Test
  void testMixedDistinctOffloads() {
    List<Aggregate> calls = offloaded("COUNT(*), COUNT(DISTINCT c) FILTER (WHERE c > 10)");
    assertThat(calls).extracting(Aggregate::isDistinct).containsExactly(false, true);
    assertThat(calls.get(1).getMask()).isNotNull();
  }

  @Test
  void testFlinkRejectsMultiArgumentCount() {
    assertThatThrownBy(() -> offloaded("COUNT(DISTINCT c, k)"))
        .isInstanceOf(TableException.class)
        .hasRootCauseMessage("We now only support the count of one field.");
  }

  @Test
  void testComplexDistinctRejectedInMixedPlan() {
    assertThatThrownBy(() -> offloaded("COUNT(*), COUNT(DISTINCT ARRAY[c])"))
        .isInstanceOf(TableException.class)
        .hasMessageContaining("Unsupported Velox DISTINCT argument type");
  }

  @Test
  void testPlainCountStillOffloads() {
    assertThat(offloaded("COUNT(c)")).extracting(Aggregate::isDistinct).containsExactly(false);
  }

  @Test
  void testSumIntPreservesFlinkTypeAndOverflow() {
    env().setParallelism(1);
    createSimpleBoundedValuesTable(
        "sum_input",
        "k INT, c INT",
        List.of(Row.of(1, Integer.MAX_VALUE), Row.of(1, 1), Row.of(2, null), Row.of(null, 42)));
    // Keep a native Calc before the keyed exchange for the values source.
    String query = "SELECT k, SUM(c) FROM sum_input WHERE k IS NOT NULL GROUP BY k";
    Table result = tEnv().sqlQuery(query);
    assertThat(result.getResolvedSchema().getColumnDataTypes().get(1)).isEqualTo(DataTypes.INT());
    assertThat(offloaded(result)).extracting(Aggregate::isDistinct).containsExactly(false);

    // Both values for key 1 arrive in one batch, so the first emission is the wrapped sum.
    assertThat(runQuery(query)).containsExactlyInAnyOrder("+I[1, -2147483648]", "+I[2, null]");
  }

  private List<Aggregate> offloaded(String calls) {
    return offloaded(tEnv().sqlQuery("SELECT k, " + calls + " FROM agg_input GROUP BY k"));
  }

  private List<Aggregate> offloaded(Table result) {
    GroupAggregationNode node =
        tEnv()
            .toChangelogStream(result)
            .javaStream()
            .getTransformation()
            .getTransitivePredecessors()
            .stream()
            .filter(OneInputTransformation.class::isInstance)
            .map(t -> ((OneInputTransformation<?, ?>) t).getOperator())
            .filter(GlutenOneInputOperator.class::isInstance)
            .map(op -> ((GlutenOneInputOperator<?, ?>) op).getPlanNode().getNode())
            .filter(GroupAggregationNode.class::isInstance)
            .map(GroupAggregationNode.class::cast)
            .findFirst()
            .orElseThrow();
    return ((GroupAggsHandlerNode) node.getAggregation()).getAggregates();
  }
}
