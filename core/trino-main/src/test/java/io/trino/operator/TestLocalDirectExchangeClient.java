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
package io.trino.operator;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.block.BlockAssertions;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.BaseTestSqlTaskManager.MockLocationFactory;
import io.trino.execution.BaseTestSqlTaskManager.NoConnectorServicesProvider;
import io.trino.execution.NoOpFailureInjector;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.StageId;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagementExecutor;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.buffer.ExchangedPage;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.metadata.LanguageFunctionProvider;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.util.EmbedVersion;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestLocalDirectExchangeClient
{
    private static final OutputBufferId BUFFER_0 = new OutputBufferId(0);
    private static final DataSize MAX_RESPONSE_SIZE = DataSize.of(10, Unit.MEGABYTE);
    private static final DataSize MAX_RESPONSE_CONTENT_LENGTH = DataSize.of(32, Unit.MEGABYTE);

    private final AtomicInteger querySequence = new AtomicInteger();
    private NodeInfo nodeInfo;
    private TaskExecutor taskExecutor;
    private TaskManagementExecutor taskManagementExecutor;
    private SqlTaskManager sqlTaskManager;
    private ScheduledExecutorService scheduler;
    private ExecutorService callbackExecutor;
    private PagesSerdeFactory serdeFactory;

    @BeforeAll
    public void setUp()
    {
        nodeInfo = new NodeInfo("test");
        taskExecutor = new TimeSharingTaskExecutor(8, 16, 3, 4, Ticker.systemTicker());
        taskExecutor.start();
        taskManagementExecutor = new TaskManagementExecutor();
        NodeMemoryConfig nodeMemoryConfig = new NodeMemoryConfig();
        sqlTaskManager = new SqlTaskManager(
                new EmbedVersion("testversion"),
                new NoConnectorServicesProvider(),
                createTestingPlanner(),
                LanguageFunctionProvider.DISABLED,
                new MockLocationFactory(),
                taskExecutor,
                nodeInfo,
                new LocalMemoryManager(nodeMemoryConfig),
                taskManagementExecutor,
                new TaskManagerConfig(),
                nodeMemoryConfig,
                new LocalSpillManager(new NodeSpillConfig()),
                new NodeSpillConfig(),
                new TestingGcMonitor(),
                noopTracer(),
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                new NoOpFailureInjector());
        scheduler = newScheduledThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        callbackExecutor = Executors.newSingleThreadExecutor(daemonThreadsNamed(getClass().getSimpleName() + "-cb-%s"));
        serdeFactory = createTestingPagesSerdeFactory(LZ4);
    }

    @AfterAll
    public void tearDown()
    {
        sqlTaskManager.close();
        taskExecutor.stop();
        taskManagementExecutor.close();
        scheduler.shutdownNow();
        callbackExecutor.shutdownNow();
    }

    @Test
    @Timeout(30)
    public void testLocalTaskDirectPullZeroHttp()
            throws Exception
    {
        TaskId taskId = nextTaskId();
        URI location = taskLocation(taskId);
        HttpClient failingHttpClient = new TestingHttpClient(_ -> {
            throw new AssertionError("HTTP client should not be invoked for local task");
        }, scheduler);

        try (DirectExchangeClient client = createClient(failingHttpClient, (_, _) -> {})) {
            client.addLocation(taskId, location, nodeInfo.getInstanceId());
            client.noMoreLocations();
            assertThat(client.isBlocked().isDone()).isFalse();

            startLocalTask(taskId);

            int rawPages = 0;
            while (!client.isFinished()) {
                ExchangedPage page = client.pollPage();
                if (page != null) {
                    assertThat(page.isSerialized()).isFalse();
                    rawPages++;
                }
                else {
                    client.isBlocked().get(10, SECONDS);
                }
            }
            assertThat(rawPages).isGreaterThan(0);

            DirectExchangeClientStatus status = client.getStatus();
            assertThat(status.getSuccessfulRequestsCount()).isZero();
            PageBufferClientStatus clientStatus = status.getPageBufferClientStatuses().getFirst();
            assertThat(clientStatus.getHttpRequestState()).isEqualTo("local");
            assertThat(clientStatus.getPagesReceived()).isEqualTo(rawPages);
            assertThat(clientStatus.getRequestsScheduled()).isZero();
            assertEventually(() -> assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
        }
    }

    @Test
    @Timeout(30)
    public void testMixedLocalAndRemoteAndNodeInstanceMismatch()
            throws Exception
    {
        TaskId localTaskId = nextTaskId();
        TaskId mismatchedTaskId = nextTaskId();
        URI mismatchedLocation = taskLocation(mismatchedTaskId);

        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(MAX_RESPONSE_SIZE);
        Slice remoteSlice = serdeFactory.createSerializer(Optional.empty())
                .serialize(new Page(BlockAssertions.createLongSequenceBlock(0, 7)));
        processor.addPage(mismatchedLocation, remoteSlice);
        processor.setComplete(mismatchedLocation);

        try (DirectExchangeClient client = createClient(new TestingHttpClient(processor, scheduler), (_, _) -> {})) {
            client.addLocation(localTaskId, taskLocation(localTaskId), nodeInfo.getInstanceId());
            // Same host:port with different nodeInstanceId must fall back to HTTP
            client.addLocation(mismatchedTaskId, mismatchedLocation, "different-node-instance-id");
            client.noMoreLocations();

            startLocalTask(localTaskId);

            int rawPages = 0;
            int serializedPages = 0;
            while (!client.isFinished()) {
                ExchangedPage page = client.pollPage();
                if (page != null) {
                    if (page.isSerialized()) {
                        serializedPages++;
                    }
                    else {
                        rawPages++;
                    }
                }
                else {
                    client.isBlocked().get(10, SECONDS);
                }
            }
            assertThat(rawPages).isGreaterThan(0);
            assertThat(serializedPages).isEqualTo(1);
            List<String> states = client.getStatus().getPageBufferClientStatuses().stream()
                    .map(PageBufferClientStatus::getHttpRequestState)
                    .toList();
            assertThat(states).hasSize(2).contains("local").anyMatch(state -> !state.equals("local"));
        }
    }

    @Test
    @Timeout(30)
    public void testLocalProducerFailureAndEarlyClose()
            throws Exception
    {
        HttpClient failingHttpClient = new TestingHttpClient(_ -> {
            throw new AssertionError("HTTP client should not be invoked for local task");
        }, scheduler);

        // 1. Producer failure reports REMOTE_TASK_FAILED and keeps consumer blocked until closed
        TaskId failedTaskId = nextTaskId();
        AtomicReference<Throwable> reportedFailure = new AtomicReference<>();
        try (DirectExchangeClient client = createClient(failingHttpClient, (_, cause) -> reportedFailure.set(cause))) {
            client.addLocation(failedTaskId, taskLocation(failedTaskId), nodeInfo.getInstanceId());
            client.noMoreLocations();

            ListenableFuture<Void> blocked = client.isBlocked();
            sqlTaskManager.failTask(failedTaskId, new RuntimeException("producer failed"));

            assertEventually(() -> assertThat(reportedFailure.get())
                    .isInstanceOf(TrinoException.class)
                    .extracting(t -> ((TrinoException) t).getErrorCode())
                    .isEqualTo(REMOTE_TASK_FAILED.toErrorCode()));
            assertThat(client.isFinished()).isFalse();
            assertThatThrownBy(() -> blocked.get(50, MILLISECONDS)).isInstanceOf(TimeoutException.class);

            client.close();
            blocked.get(10, SECONDS);
            assertThat(client.isFinished()).isTrue();
        }

        // 2. Early close destroys producer buffer so producer task finishes cleanly
        TaskId earlyCloseTaskId = nextTaskId();
        DirectExchangeClient client = createClient(failingHttpClient, (_, _) -> {});
        client.addLocation(earlyCloseTaskId, taskLocation(earlyCloseTaskId), nodeInfo.getInstanceId());
        startLocalTask(earlyCloseTaskId);
        client.close();
        assertThat(client.isFinished()).isTrue();
        assertEventually(() -> assertThat(sqlTaskManager.getTaskInfo(earlyCloseTaskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
    }

    private void startLocalTask(TaskId taskId)
    {
        sqlTaskManager.updateTask(
                TEST_SESSION,
                taskId,
                Span.getInvalid(),
                Optional.of(PLAN_FRAGMENT),
                ImmutableMap.of(),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(BUFFER_0, 0, Optional.of(nodeInfo.getInstanceId()))
                        .withNoMoreBufferIds(),
                ImmutableMap.of(),
                false);
    }

    private DirectExchangeClient createClient(HttpClient httpClient, TaskFailureListener failureListener)
    {
        return new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE)),
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                1,
                new Duration(1, TimeUnit.MINUTES),
                true,
                httpClient,
                scheduler,
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                callbackExecutor,
                failureListener,
                Optional.of(nodeInfo.getInstanceId()),
                Optional.of(sqlTaskManager));
    }

    private TaskId nextTaskId()
    {
        return new TaskId(new StageId("local_exchange_test_" + querySequence.incrementAndGet(), 1), 0, 0);
    }

    private static URI taskLocation(TaskId taskId)
    {
        return URI.create("http://localhost:8080/v1/task/" + taskId + "/results/0");
    }
}
