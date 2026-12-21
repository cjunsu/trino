/*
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
package io.trino.execution;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.operator.DirectExchangeClientStatus;
import io.trino.operator.OperatorStats;
import io.trino.operator.PageBufferClientStatus;
import io.trino.operator.PipelineStats;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLocalExchangeBypass
{
    @Test
    public void testSingleNodeLocalBypassExchanges()
            throws Exception
    {
        Session baseSession = testSessionBuilder().setCatalog("tpch").setSchema("tiny").build();
        try (DistributedQueryRunner queryRunner = createQueryRunner(baseSession, 0)) {
            // Partitioned aggregation
            Session singleDriver = Session.builder(baseSession).setSystemProperty(TASK_CONCURRENCY, "1").build();
            QueryInfo aggInfo = executeAndGetQueryInfo(
                    queryRunner,
                    singleDriver,
                    "SELECT orderstatus, count(*), sum(totalprice) FROM orders GROUP BY orderstatus");
            assertZeroNetworkAndHttp(aggInfo);
            assertThat(aggInfo.getQueryStats().getInternalNetworkInputPositions()).isGreaterThan(0);
            assertThat(collectExchangeClientStates(aggInfo)).isNotEmpty().containsOnly("local");

            // Partitioned join (multi-driver) + Broadcast join + Distributed ORDER BY + CTAS (ArbitraryOutputBuffer)
            Session partitionedJoin = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build();
            MaterializedResultWithPlan joinResult = queryRunner.executeWithPlan(
                    partitionedJoin,
                    "SELECT count(*) FROM orders o JOIN customer c ON o.custkey = c.custkey");
            assertThat(joinResult.result().getOnlyValue()).isEqualTo(15000L);
            assertZeroNetworkAndHttp(queryRunner.getCoordinator().getFullQueryInfo(joinResult.queryId()));

            Session broadcastJoin = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST").build();
            MaterializedResultWithPlan broadcastResult = queryRunner.executeWithPlan(
                    broadcastJoin,
                    "SELECT count(*) FROM orders o JOIN nation n ON o.custkey % 25 = n.nationkey");
            assertThat(broadcastResult.result().getOnlyValue()).isEqualTo(15000L);
            assertZeroNetworkAndHttp(queryRunner.getCoordinator().getFullQueryInfo(broadcastResult.queryId()));

            MaterializedResultWithPlan ordered = queryRunner.executeWithPlan(
                    baseSession,
                    "SELECT orderkey FROM orders ORDER BY orderkey LIMIT 20");
            assertThat(ordered.result().getRowCount()).isEqualTo(20);
            assertZeroNetworkAndHttp(queryRunner.getCoordinator().getFullQueryInfo(ordered.queryId()));

            MaterializedResultWithPlan ctas = queryRunner.executeWithPlan(
                    baseSession,
                    "CREATE TABLE memory.default.local_bypass_orders AS SELECT orderkey, custkey, totalprice FROM orders");
            assertZeroNetworkAndHttp(queryRunner.getCoordinator().getFullQueryInfo(ctas.queryId()));
            assertThat(queryRunner.execute(baseSession, "SELECT count(*) FROM memory.default.local_bypass_orders").getOnlyValue())
                    .isEqualTo(15000L);

            // Replicated NULL keys + Page.compact(), early LIMIT close, and upstream failure propagation
            assertThat(queryRunner.execute(partitionedJoin,
                            "SELECT a.k, b.v FROM (SELECT CASE WHEN orderkey % 3 = 0 THEN NULL ELSE orderkey % 100 END AS k FROM orders) a " +
                                    "LEFT JOIN (SELECT nationkey AS k, name AS v FROM nation) b ON a.k = b.k ORDER BY a.k NULLS LAST, b.v LIMIT 100")
                    .getRowCount()).isEqualTo(100);
            assertThat(queryRunner.execute(baseSession, "SELECT orderkey, linenumber FROM lineitem LIMIT 5").getRowCount()).isEqualTo(5);
            assertTrinoExceptionThrownBy(() -> queryRunner.execute(
                    baseSession,
                    "SELECT orderstatus, count(1 / (orderkey - orderkey)) FROM orders GROUP BY orderstatus"))
                    .hasErrorCode(DIVISION_BY_ZERO);

            // retry_policy = QUERY: worker-to-worker stays local, worker-to-coordinator falls back to HTTP
            Session retryBroadcast = Session.builder(broadcastJoin).setSystemProperty(RETRY_POLICY, "QUERY").build();
            MaterializedResultWithPlan retryJoinResult = queryRunner.executeWithPlan(
                    retryBroadcast,
                    "SELECT count(*) FROM orders o JOIN nation n ON o.custkey % 25 = n.nationkey");
            assertThat(retryJoinResult.result().getOnlyValue()).isEqualTo(15000L);
            assertZeroNetworkAndHttp(queryRunner.getCoordinator().getFullQueryInfo(retryJoinResult.queryId()));

            Session retrySession = Session.builder(baseSession).setSystemProperty(RETRY_POLICY, "QUERY").build();
            QueryInfo retryCtasInfo = executeAndGetQueryInfo(
                    queryRunner,
                    retrySession,
                    "CREATE TABLE memory.default.query_retry_orders AS SELECT orderkey, custkey, totalprice FROM orders");
            assertThat(retryCtasInfo.getQueryStats().getInternalNetworkInputDataSize().toBytes()).isGreaterThan(0);
            assertThat(collectTotalHttpRequests(retryCtasInfo)).isGreaterThan(0);
            assertThat(queryRunner.execute(baseSession, "SELECT count(*) FROM memory.default.query_retry_orders").getOnlyValue())
                    .isEqualTo(15000L);
        }
    }

    @Test
    public void testMultiNodeMixedLocalAndRemoteExchanges()
            throws Exception
    {
        Session baseSession = testSessionBuilder().setCatalog("tpch").setSchema("tiny").build();
        try (DistributedQueryRunner queryRunner = createQueryRunner(baseSession, 2)) {
            Session singleDriver = Session.builder(baseSession).setSystemProperty(TASK_CONCURRENCY, "1").build();
            MaterializedResultWithPlan agg = queryRunner.executeWithPlan(
                    singleDriver,
                    "SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus ORDER BY orderstatus");
            QueryInfo aggInfo = queryRunner.getCoordinator().getFullQueryInfo(agg.queryId());
            assertThat(agg.result().getRowCount()).isEqualTo(3);
            assertThat(collectExchangeClientStates(aggInfo)).contains("local").anyMatch(state -> !state.equals("local"));
            assertThat(collectTotalHttpRequests(aggInfo)).isGreaterThan(0);

            Session broadcastSession = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST").build();
            assertThat(queryRunner.execute(
                    broadcastSession,
                    "SELECT count(*) FROM orders o JOIN nation n ON o.custkey % 25 = n.nationkey").getOnlyValue())
                    .isEqualTo(15000L);
            assertThat(queryRunner.execute(
                    baseSession,
                    "SELECT orderkey FROM orders ORDER BY orderkey DESC LIMIT 50").getRowCount())
                    .isEqualTo(50);

            queryRunner.execute(
                    baseSession,
                    "CREATE TABLE memory.default.mixed_bypass_orders AS SELECT orderkey, custkey, totalprice FROM orders");
            assertThat(queryRunner.execute(baseSession, "SELECT count(*) FROM memory.default.mixed_bypass_orders").getOnlyValue())
                    .isEqualTo(15000L);

            assertTrinoExceptionThrownBy(() -> queryRunner.execute(
                    baseSession,
                    "SELECT orderstatus, count(1 / (orderkey - orderkey)) FROM orders GROUP BY orderstatus"))
                    .hasErrorCode(DIVISION_BY_ZERO);
        }
    }

    private static DistributedQueryRunner createQueryRunner(Session session, int workerCount)
            throws Exception
    {
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session).setWorkerCount(workerCount).build();
        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.installPlugin(new MemoryPlugin());
        queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "4"));
        queryRunner.createCatalog("memory", "memory", ImmutableMap.of());
        return queryRunner;
    }

    private static void assertZeroNetworkAndHttp(QueryInfo queryInfo)
    {
        assertThat(queryInfo.getQueryStats().getInternalNetworkInputDataSize().toBytes()).isZero();
        assertThat(collectTotalHttpRequests(queryInfo)).isZero();
    }

    private static QueryInfo executeAndGetQueryInfo(DistributedQueryRunner queryRunner, Session session, String sql)
    {
        return queryRunner.getCoordinator().getFullQueryInfo(queryRunner.executeWithPlan(session, sql).queryId());
    }

    private static long collectTotalHttpRequests(QueryInfo queryInfo)
    {
        long totalRequests = 0;
        for (StageInfo stageInfo : StagesInfo.getAllStages(queryInfo.getStages())) {
            for (TaskInfo taskInfo : stageInfo.tasks()) {
                for (PipelineStats pipeline : taskInfo.stats().pipelines()) {
                    for (OperatorStats operator : pipeline.getOperatorSummaries()) {
                        if (operator.getInfo() instanceof DirectExchangeClientStatus exchangeStatus) {
                            totalRequests += exchangeStatus.getSuccessfulRequestsCount();
                        }
                    }
                }
            }
        }
        return totalRequests;
    }

    private static List<String> collectExchangeClientStates(QueryInfo queryInfo)
    {
        List<String> states = new ArrayList<>();
        for (StageInfo stageInfo : StagesInfo.getAllStages(queryInfo.getStages())) {
            for (TaskInfo taskInfo : stageInfo.tasks()) {
                for (PipelineStats pipeline : taskInfo.stats().pipelines()) {
                    for (OperatorStats operator : pipeline.getOperatorSummaries()) {
                        if (operator.getInfo() instanceof DirectExchangeClientStatus exchangeStatus) {
                            for (PageBufferClientStatus clientStatus : exchangeStatus.getPageBufferClientStatuses()) {
                                states.add(clientStatus.getHttpRequestState());
                            }
                        }
                    }
                }
            }
        }
        return states;
    }
}
