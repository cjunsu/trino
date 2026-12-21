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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;

import java.util.List;

import static java.util.Objects.requireNonNull;

public record BufferResult(
        long taskInstanceId,
        long token,
        long nextToken,
        boolean bufferComplete,
        List<ExchangedPage> pages)
{
    public static BufferResult emptyResults(long taskInstanceId, long token, boolean bufferComplete)
    {
        return new BufferResult(taskInstanceId, token, token, bufferComplete, ImmutableList.of());
    }

    public static BufferResult serializedResults(long taskInstanceId, long token, long nextToken, boolean bufferComplete, List<Slice> serializedPages)
    {
        ImmutableList.Builder<ExchangedPage> pages = ImmutableList.builderWithExpectedSize(serializedPages.size());
        for (Slice serializedPage : serializedPages) {
            pages.add(ExchangedPage.serialized(serializedPage));
        }
        return new BufferResult(taskInstanceId, token, nextToken, bufferComplete, pages.build());
    }

    public BufferResult
    {
        pages = ImmutableList.copyOf(requireNonNull(pages, "pages is null"));
    }

    public List<Slice> serializedPages()
    {
        if (pages.isEmpty()) {
            return ImmutableList.of();
        }
        ImmutableList.Builder<Slice> result = ImmutableList.builderWithExpectedSize(pages.size());
        for (ExchangedPage page : pages) {
            result.add(page.getSerializedPage());
        }
        return result.build();
    }

    public int size()
    {
        return pages.size();
    }

    public boolean isEmpty()
    {
        return pages.isEmpty();
    }
}
