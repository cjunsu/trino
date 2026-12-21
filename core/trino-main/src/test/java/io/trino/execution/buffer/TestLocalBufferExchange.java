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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.slice.Slices;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.block.BlockAssertions;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.BufferTestUtils.NO_WAIT;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.getFuture;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BROADCAST_PARTITION_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLocalBufferExchange
{
    private static final String LOCAL_NODE = "node-local";
    private static final String REMOTE_NODE = "node-remote";
    private static final OutputBufferId BUFFER_0 = new OutputBufferId(0);
    private static final OutputBufferId BUFFER_1 = new OutputBufferId(1);
    private static final DataSize ONE_MB = DataSize.of(1, MEGABYTE);
    private static final PagesSerdeFactory SERDE_FACTORY = createTestingPagesSerdeFactory(LZ4);
    private static final Supplier<PageSerializer> FAILING_SERIALIZER = () -> {
        throw new AssertionError("Serializer should not be invoked");
    };

    @Test
    public void testPartitionedUpfrontLocalBypass()
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(BUFFER_0, 0, Optional.of(LOCAL_NODE))
                .withBuffer(BUFFER_1, 1, Optional.of(REMOTE_NODE))
                .withNoMoreBufferIds();

        PartitionedOutputBuffer buffer = createPartitionedBuffer(outputBuffers, ONE_MB);
        Page localPage = createPage(42);
        buffer.enqueuePage(0, localPage, FAILING_SERIALIZER, FAILING_SERIALIZER);

        AtomicInteger serializerCalls = new AtomicInteger();
        buffer.enqueuePage(1, createPage(99), () -> {
            serializerCalls.incrementAndGet();
            return SERDE_FACTORY.createSerializer(Optional.empty());
        }, FAILING_SERIALIZER);
        assertThat(serializerCalls.get()).isEqualTo(1);
        buffer.setNoMorePages();

        List<ExchangedPage> localPages = drainAll(buffer, BUFFER_0, true);
        assertThat(localPages).hasSize(1);
        assertThat(localPages.getFirst().isSerialized()).isFalse();
        assertThat(localPages.getFirst().getPage()).isSameAs(localPage);

        BufferResult remoteResult = getFuture(buffer.get(BUFFER_1, 0, ONE_MB), NO_WAIT);
        assertThat(remoteResult.serializedPages()).hasSize(1);
        buffer.destroy(BUFFER_1);

        assertThat(buffer.getState()).isEqualTo(FINISHED);
        assertThat(buffer.getMemoryManager().getBufferedBytes()).isZero();
    }

    @Test
    public void testBroadcastAllLocalAndCompactSafety()
    {
        BroadcastOutputBuffer buffer = createBroadcastBuffer();
        Page uncompacted = createFilteredDictionaryPage(200, 10);
        assertThat(uncompacted.getRetainedSizeInBytes()).isGreaterThan(uncompacted.getSizeInBytes());

        // Enqueue before any consumers are declared: still zero-serde
        buffer.enqueuePage(uncompacted, FAILING_SERIALIZER, FAILING_SERIALIZER);
        buffer.setNoMorePages();

        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(BROADCAST)
                .withBuffer(BUFFER_0, BROADCAST_PARTITION_ID, Optional.of(LOCAL_NODE))
                .withBuffer(BUFFER_1, BROADCAST_PARTITION_ID, Optional.of(LOCAL_NODE))
                .withNoMoreBufferIds());

        List<ExchangedPage> pages0 = drainAll(buffer, BUFFER_0, true);
        assertThat(pages0).hasSize(1);
        assertThat(pages0.getFirst().isSerialized()).isFalse();
        // Compacting consumer 0's shell must not corrupt consumer 1 or buffer memory accounting
        pages0.getFirst().getPage().compact();

        List<ExchangedPage> pages1 = drainAll(buffer, BUFFER_1, true);
        assertThat(pages1).hasSize(1);
        assertThat(pages1.getFirst().isSerialized()).isFalse();
        assertThat(pages1.getFirst().getPage()).isNotSameAs(pages0.getFirst().getPage());
        assertThat(pages1.getFirst().getPage().getPositionCount()).isEqualTo(10);
        pages1.getFirst().getPage().compact();

        assertThat(buffer.getState()).isEqualTo(FINISHED);
        assertThat(buffer.getMemoryManager().getBufferedBytes()).isZero();
    }

    @Test
    public void testBroadcastPreConsumerRawConvertedWhenRemoteJoins()
    {
        BroadcastOutputBuffer buffer = createBroadcastBuffer();
        AtomicInteger fallbackCalls = new AtomicInteger();
        Supplier<PageSerializer> fallbackSerializer = () -> {
            fallbackCalls.incrementAndGet();
            return SERDE_FACTORY.createSerializer(Optional.empty());
        };

        buffer.enqueuePage(createPage(11), FAILING_SERIALIZER, fallbackSerializer);
        buffer.enqueuePage(createPage(22), FAILING_SERIALIZER, fallbackSerializer);
        assertThat(fallbackCalls.get()).isZero();

        // Declare remote before local in the same setOutputBuffers batch: local still gets raw initial pages
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(BROADCAST)
                .withBuffer(BUFFER_0, BROADCAST_PARTITION_ID, Optional.of(REMOTE_NODE))
                .withBuffer(BUFFER_1, BROADCAST_PARTITION_ID, Optional.of(LOCAL_NODE))
                .withNoMoreBufferIds());
        assertThat(fallbackCalls.get()).isEqualTo(1);

        // Subsequent page once remote exists serializes once and is shared by both buffers
        PageSerializer inlineSerializer = SERDE_FACTORY.createSerializer(Optional.empty());
        buffer.enqueuePage(createPage(33), () -> inlineSerializer, fallbackSerializer);
        buffer.setNoMorePages();

        PageDeserializer deserializer = SERDE_FACTORY.createDeserializer(Optional.empty());
        List<ExchangedPage> localPages = drainAll(buffer, BUFFER_1, true);
        assertThat(localPages).hasSize(3);
        assertThat(localPages.get(0).isSerialized()).isFalse();
        assertThat(localPages.get(1).isSerialized()).isFalse();
        assertThat(localPages.get(2).isSerialized()).isTrue();
        assertThat(extractBigints(localPages, deserializer)).containsExactly(11L, 22L, 33L);

        List<ExchangedPage> remotePages = drainAll(buffer, BUFFER_0, false);
        assertThat(remotePages).hasSize(3).allMatch(ExchangedPage::isSerialized);
        assertThat(extractBigints(remotePages, deserializer)).containsExactly(11L, 22L, 33L);

        assertThat(buffer.getState()).isEqualTo(FINISHED);
        assertThat(buffer.getMemoryManager().getBufferedBytes()).isZero();
    }

    @Test
    public void testArbitraryAllLocalAndRemoteConversion()
    {
        // All-local dynamic arbitrary buffers: zero serialization before and after consumers attach
        ArbitraryOutputBuffer localBuffer = createArbitraryBuffer();
        localBuffer.enqueuePage(createPage(10), FAILING_SERIALIZER, FAILING_SERIALIZER);
        localBuffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(BUFFER_0, 0, Optional.of(LOCAL_NODE))
                .withBuffer(BUFFER_1, 1, Optional.of(LOCAL_NODE)));
        localBuffer.enqueuePage(createPage(20), FAILING_SERIALIZER, FAILING_SERIALIZER);
        localBuffer.setNoMorePages();

        List<ExchangedPage> received = new ArrayList<>();
        received.addAll(drainAll(localBuffer, BUFFER_0, true));
        received.addAll(drainAll(localBuffer, BUFFER_1, true));
        assertThat(received).hasSize(2).noneMatch(ExchangedPage::isSerialized);
        assertThat(extractBigints(received, null)).containsExactlyInAnyOrder(10L, 20L);
        assertThat(localBuffer.getState()).isEqualTo(FINISHED);
        assertThat(localBuffer.getMemoryManager().getBufferedBytes()).isZero();

        // Raw pre-consumer pages convert on demand when a remote consumer joins
        ArbitraryOutputBuffer mixedBuffer = createArbitraryBuffer();
        AtomicInteger fallbackCalls = new AtomicInteger();
        Supplier<PageSerializer> fallbackSerializer = () -> {
            fallbackCalls.incrementAndGet();
            return SERDE_FACTORY.createSerializer(Optional.empty());
        };
        mixedBuffer.enqueuePage(createPage(101), FAILING_SERIALIZER, fallbackSerializer);
        mixedBuffer.enqueuePage(createPage(202), FAILING_SERIALIZER, fallbackSerializer);
        mixedBuffer.setNoMorePages();
        assertThat(fallbackCalls.get()).isZero();

        mixedBuffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(BUFFER_0, 0, Optional.of(REMOTE_NODE))
                .withNoMoreBufferIds());
        assertThat(fallbackCalls.get()).isEqualTo(1);

        PageDeserializer deserializer = SERDE_FACTORY.createDeserializer(Optional.empty());
        List<ExchangedPage> remotePages = drainAll(mixedBuffer, BUFFER_0, false);
        assertThat(remotePages).hasSize(2).allMatch(ExchangedPage::isSerialized);
        assertThat(extractBigints(remotePages, deserializer)).containsExactly(101L, 202L);
        assertThat(mixedBuffer.getState()).isEqualTo(FINISHED);
        assertThat(mixedBuffer.getMemoryManager().getBufferedBytes()).isZero();
    }

    @Test
    public void testLazyOutputBufferPendingLocalReadAndAbort()
    {
        // Pending local read before setOutputBuffers receives raw page after initialization
        LazyOutputBuffer buffer = createLazyBuffer();
        ListenableFuture<BufferResult> pending = buffer.get(BUFFER_0, 0, ONE_MB, true);
        assertThat(pending.isDone()).isFalse();

        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(BUFFER_0, 0, Optional.of(LOCAL_NODE))
                .withNoMoreBufferIds());
        Page page = createPage(7);
        buffer.enqueuePage(0, page, FAILING_SERIALIZER, FAILING_SERIALIZER);

        BufferResult result = getFuture(pending, NO_WAIT);
        assertThat(result.pages()).hasSize(1);
        assertThat(result.pages().getFirst().isSerialized()).isFalse();
        assertThat(result.pages().getFirst().getPage()).isSameAs(page);

        // abort() wakes a waiting local read with empty non-complete result
        ListenableFuture<BufferResult> waitingAfterAck = buffer.get(BUFFER_0, result.nextToken(), ONE_MB, true);
        assertThat(waitingAfterAck.isDone()).isFalse();
        buffer.abort();
        BufferResult abortedResult = getFuture(waitingAfterAck, NO_WAIT);
        assertThat(abortedResult.pages()).isEmpty();
        assertThat(abortedResult.bufferComplete()).isFalse();

        // destroy() before setOutputBuffers completes pending read with bufferComplete = true
        LazyOutputBuffer destroyed = createLazyBuffer();
        ListenableFuture<BufferResult> destroyFuture = destroyed.get(BUFFER_0, 0, ONE_MB, true);
        destroyed.destroy();
        assertThat(getFuture(destroyFuture, NO_WAIT).bufferComplete()).isTrue();
    }

    @Test
    public void testOverRetainedCompactionAndRleFlowControl()
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(BUFFER_0, 0, Optional.of(LOCAL_NODE))
                .withNoMoreBufferIds();

        // 1. Over-retained sliced channel alongside RLE channel is compacted per channel, preserving RLE
        PartitionedOutputBuffer buffer = createPartitionedBuffer(outputBuffers, DataSize.of(64, KILOBYTE));
        Block slicedBlock = BlockAssertions.createLongSequenceBlock(0, 150_000).getRegion(0, 256);
        Block rleBlock = RunLengthEncodedBlock.create(BlockAssertions.createStringsBlock("x".repeat(8_000)), 256);
        Page mixedPage = new Page(slicedBlock, rleBlock);
        assertThat(slicedBlock.getRetainedSizeInBytes()).isGreaterThan(1_000_000);
        assertThat(mixedPage.getRetainedSizeInBytes()).isLessThanOrEqualTo(mixedPage.getSizeInBytes());

        buffer.enqueuePage(0, mixedPage, FAILING_SERIALIZER, FAILING_SERIALIZER);
        assertThat(buffer.getMemoryManager().getBufferedBytes()).isLessThan(32 * 1024);
        assertThat(buffer.isFull().isDone()).isTrue();

        // 2. Compact RLE page with large logical sizeInBytes does not falsely block flow control
        Page rlePage = new Page(RunLengthEncodedBlock.create(BlockAssertions.createStringsBlock("x".repeat(100)), 10_000));
        assertThat(rlePage.getSizeInBytes()).isGreaterThan(1_000_000);
        assertThat(rlePage.getRetainedSizeInBytes()).isLessThan(8 * 1024);
        buffer.enqueuePage(0, rlePage, FAILING_SERIALIZER, FAILING_SERIALIZER);
        assertThat(buffer.isFull().isDone()).isTrue();
        buffer.setNoMorePages();

        List<ExchangedPage> pages = drainAll(buffer, BUFFER_0, true);
        assertThat(pages).hasSize(2);
        assertThat(pages.get(0).getPage().getBlock(0).getRetainedSizeInBytes()).isLessThan(8 * 1024);
        assertThat(pages.get(0).getPage().getBlock(1)).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(pages.get(1).getPage().getPositionCount()).isEqualTo(10_000);
        assertThat(buffer.getMemoryManager().getBufferedBytes()).isZero();
    }

    private static List<ExchangedPage> drainAll(OutputBuffer buffer, OutputBufferId bufferId, boolean local)
    {
        List<ExchangedPage> pages = new ArrayList<>();
        long token = 0;
        while (true) {
            BufferResult result = getFuture(buffer.get(bufferId, token, ONE_MB, local), NO_WAIT);
            pages.addAll(result.pages());
            token = result.nextToken();
            if (!result.pages().isEmpty()) {
                buffer.acknowledge(bufferId, token);
            }
            if (result.bufferComplete()) {
                buffer.destroy(bufferId);
                return pages;
            }
        }
    }

    private static List<Long> extractBigints(List<ExchangedPage> pages, PageDeserializer deserializer)
    {
        List<Long> values = new ArrayList<>(pages.size());
        for (ExchangedPage exchanged : pages) {
            Page page = exchanged.isSerialized() ? deserializer.deserialize(exchanged.getSerializedPage()) : exchanged.getPage();
            values.add(BIGINT.getLong(page.getBlock(0), 0));
        }
        return values;
    }

    private static final TaskId TASK_ID = new TaskId(new StageId(new QueryId("query"), 0), 0, 0);

    private static Lazy<LocalMemoryContext> memoryContext()
    {
        return Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"));
    }

    private static PartitionedOutputBuffer createPartitionedBuffer(PipelinedOutputBuffers outputBuffers, DataSize maxSize)
    {
        return new PartitionedOutputBuffer(1L, new OutputBufferStateMachine(TASK_ID, directExecutor()), outputBuffers, maxSize, memoryContext(), directExecutor(), Optional.of(LOCAL_NODE));
    }

    private static BroadcastOutputBuffer createBroadcastBuffer()
    {
        return new BroadcastOutputBuffer(1L, new OutputBufferStateMachine(TASK_ID, directExecutor()), ONE_MB, memoryContext(), directExecutor(), () -> {}, Optional.of(LOCAL_NODE));
    }

    private static ArbitraryOutputBuffer createArbitraryBuffer()
    {
        return new ArbitraryOutputBuffer(1L, new OutputBufferStateMachine(TASK_ID, directExecutor()), ONE_MB, memoryContext(), directExecutor(), Optional.of(LOCAL_NODE));
    }

    private static LazyOutputBuffer createLazyBuffer()
    {
        return new LazyOutputBuffer(
                TASK_ID,
                1L,
                directExecutor(),
                ONE_MB,
                ONE_MB,
                memoryContext(),
                () -> {},
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                Optional.of(LOCAL_NODE));
    }

    private static Page createFilteredDictionaryPage(int dictionaryEntries, int selectedPositions)
    {
        VariableWidthBlockBuilder builder = VARCHAR.createBlockBuilder(null, dictionaryEntries);
        String payload = "v".repeat(64);
        for (int i = 0; i < dictionaryEntries; i++) {
            VARCHAR.writeSlice(builder, Slices.utf8Slice(payload + i));
        }
        int[] ids = new int[selectedPositions];
        for (int i = 0; i < selectedPositions; i++) {
            ids[i] = i;
        }
        return new Page(DictionaryBlock.create(selectedPositions, builder.build(), ids));
    }
}
