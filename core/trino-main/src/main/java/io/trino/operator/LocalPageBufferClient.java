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

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.SqlTaskManager.SqlTaskWithResults;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.ExchangedPage;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

@ThreadSafe
final class LocalPageBufferClient
        implements PageBufferClient
{
    private static final Logger log = Logger.get(LocalPageBufferClient.class);

    private final SqlTaskManager sqlTaskManager;
    private final TaskId remoteTaskId;
    private final URI location;
    private final OutputBufferId bufferId;
    private final DataSize maxResponseSize;
    private final DirectExchangeClient exchangeClient;
    private final Executor callbackExecutor;

    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private boolean completed;
    @GuardedBy("this")
    private boolean destroyed;
    @GuardedBy("this")
    private long token;
    @GuardedBy("this")
    @Nullable
    private ListenableFuture<BufferResult> future;
    @GuardedBy("this")
    private Instant lastUpdate = Instant.now();

    private final AtomicInteger pagesReceived = new AtomicInteger();
    private final AtomicLong rowsReceived = new AtomicLong();
    private final AtomicInteger completedFetches = new AtomicInteger();
    private volatile long averageRequestSizeInBytes;

    LocalPageBufferClient(
            SqlTaskManager sqlTaskManager,
            TaskId remoteTaskId,
            URI location,
            DataSize maxResponseSize,
            DirectExchangeClient exchangeClient,
            Executor callbackExecutor)
    {
        this.sqlTaskManager = requireNonNull(sqlTaskManager, "sqlTaskManager is null");
        this.remoteTaskId = requireNonNull(remoteTaskId, "remoteTaskId is null");
        this.location = requireNonNull(location, "location is null");
        this.bufferId = extractBufferId(location);
        this.maxResponseSize = requireNonNull(maxResponseSize, "maxResponseSize is null");
        this.exchangeClient = requireNonNull(exchangeClient, "exchangeClient is null");
        this.callbackExecutor = requireNonNull(callbackExecutor, "callbackExecutor is null");
    }

    @Override
    public TaskId getRemoteTaskId()
    {
        return remoteTaskId;
    }

    @Override
    public long getAverageRequestSizeInBytes()
    {
        return averageRequestSizeInBytes;
    }

    @Override
    public synchronized PageBufferClientStatus getStatus()
    {
        String state = closed ? "closed" : (future != null ? "running" : (completed ? "completed" : "queued"));
        return new PageBufferClientStatus(
                location,
                state,
                lastUpdate,
                rowsReceived.get(),
                pagesReceived.get(),
                OptionalLong.empty(),
                OptionalInt.empty(),
                0,
                0,
                0,
                0,
                "local");
    }

    @Override
    public void scheduleRequest()
    {
        long requestToken;
        synchronized (this) {
            if (closed || future != null || completed) {
                return;
            }
            requestToken = token;
            lastUpdate = Instant.now();
        }

        SqlTaskWithResults taskWithResults;
        try {
            taskWithResults = sqlTaskManager.getTaskResults(remoteTaskId, bufferId, requestToken, maxResponseSize, true);
        }
        catch (Throwable t) {
            failAsync(t);
            return;
        }

        taskWithResults.recordHeartbeat();
        ListenableFuture<BufferResult> resultFuture = taskWithResults.getResultsFuture();
        if (taskWithResults.isTaskFailedOrFailing()) {
            resultFuture.cancel(false);
            failAsync(new TrinoException(REMOTE_TASK_FAILED, format("Remote task failed: %s", remoteTaskId)));
            return;
        }

        synchronized (this) {
            if (closed) {
                resultFuture.cancel(false);
                return;
            }
            future = resultFuture;
        }

        Futures.addCallback(resultFuture, new FutureCallback<>()
        {
            @Override
            public void onSuccess(BufferResult result)
            {
                handleResult(taskWithResults, result);
            }

            @Override
            public void onFailure(Throwable t)
            {
                handleFailure(t);
            }
        }, callbackExecutor);
    }

    private void handleResult(SqlTaskWithResults taskWithResults, BufferResult result)
    {
        taskWithResults.recordHeartbeat();

        List<ExchangedPage> pages;
        long nextToken;
        boolean bufferComplete;
        boolean taskFailed;
        synchronized (this) {
            future = null;
            lastUpdate = Instant.now();
            if (closed) {
                return;
            }
            taskFailed = taskWithResults.isTaskFailedOrFailing();
            if (taskFailed) {
                pages = List.of();
                nextToken = token;
                bufferComplete = false;
            }
            else {
                verify(result.token() == token, "Expected token %s, got %s", token, result.token());
                pages = result.pages();
                token = result.nextToken();
                nextToken = token;
                bufferComplete = result.bufferComplete();
                if (bufferComplete) {
                    completed = true;
                }
            }
        }

        if (taskFailed) {
            exchangeClient.clientFailed(this, new TrinoException(REMOTE_TASK_FAILED, format("Remote task failed: %s", remoteTaskId)));
            return;
        }

        long bytesReceived = 0;
        long rowCount = 0;
        for (ExchangedPage page : pages) {
            bytesReceived += page.getRetainedSizeInBytes();
            rowCount += page.getPositionCount();
        }

        boolean pagesAccepted = exchangeClient.addExchangedPages(this, pages);
        if (!pages.isEmpty() && pagesAccepted) {
            pagesReceived.addAndGet(pages.size());
            rowsReceived.addAndGet(rowCount);
        }

        int fetches = completedFetches.incrementAndGet();
        if (bytesReceived > 0) {
            averageRequestSizeInBytes = (long) (1.0 * averageRequestSizeInBytes * (fetches - 1) / fetches + (double) bytesReceived / fetches);
        }

        if (!pages.isEmpty() && pagesAccepted) {
            sqlTaskManager.acknowledgeTaskResults(remoteTaskId, bufferId, nextToken);
        }

        if (bufferComplete) {
            destroyTaskResultsOnce();
            exchangeClient.clientFinished(this);
        }
        else if (pagesAccepted) {
            exchangeClient.requestComplete(this);
        }
    }

    private void handleFailure(Throwable t)
    {
        synchronized (this) {
            future = null;
            lastUpdate = Instant.now();
            if (closed) {
                return;
            }
        }
        if (!(t instanceof CancellationException)) {
            exchangeClient.clientFailed(this, t);
        }
    }

    private void failAsync(Throwable cause)
    {
        callbackExecutor.execute(() -> {
            synchronized (this) {
                if (closed) {
                    return;
                }
            }
            exchangeClient.clientFailed(this, cause);
        });
    }

    @Override
    public void close()
    {
        ListenableFuture<BufferResult> futureToCancel;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            futureToCancel = future;
            future = null;
            lastUpdate = Instant.now();
        }
        if (futureToCancel != null) {
            futureToCancel.cancel(false);
        }
        destroyTaskResultsOnce();
        exchangeClient.clientFinished(this);
    }

    private void destroyTaskResultsOnce()
    {
        synchronized (this) {
            if (destroyed) {
                return;
            }
            destroyed = true;
        }
        try {
            sqlTaskManager.destroyTaskResults(remoteTaskId, bufferId);
        }
        catch (RuntimeException e) {
            log.debug(e, "Error destroying local task results for %s/%s", remoteTaskId, bufferId);
        }
    }

    private static OutputBufferId extractBufferId(URI location)
    {
        // location format: {baseUri}/v1/task/{taskId}/results/{bufferId}
        String path = location.getPath();
        int lastSlash = path.lastIndexOf('/');
        checkArgument(lastSlash >= 0 && lastSlash < path.length() - 1, "Invalid buffer location: %s", location);
        return OutputBufferId.valueOf(path.substring(lastSlash + 1));
    }
}
