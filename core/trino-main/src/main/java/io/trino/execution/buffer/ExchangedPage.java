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

import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static java.util.Objects.requireNonNull;

public final class ExchangedPage
{
    @Nullable
    private final Slice serializedPage;
    @Nullable
    private final Page page;
    private final long retainedSizeInBytes;

    private ExchangedPage(@Nullable Slice serializedPage, @Nullable Page page, long retainedSizeInBytes)
    {
        this.serializedPage = serializedPage;
        this.page = page;
        this.retainedSizeInBytes = retainedSizeInBytes;
    }

    public static ExchangedPage serialized(Slice serializedPage)
    {
        requireNonNull(serializedPage, "serializedPage is null");
        return new ExchangedPage(serializedPage, null, serializedPage.getRetainedSize());
    }

    public static ExchangedPage raw(Page page)
    {
        requireNonNull(page, "page is null");
        return new ExchangedPage(null, page, page.getRetainedSizeInBytes());
    }

    /**
     * Shallow-copies the {@link Page} wrapper sharing immutable {@link Block} instances so concurrent
     * in-place {@link Page#compact()} calls across consumers cannot race on {@code Page.blocks[]}.
     */
    public static Page copyPageShell(Page page)
    {
        int channelCount = page.getChannelCount();
        if (channelCount == 0) {
            return new Page(page.getPositionCount());
        }
        Block[] blocks = new Block[channelCount];
        for (int i = 0; i < channelCount; i++) {
            blocks[i] = page.getBlock(i);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    public boolean isSerialized()
    {
        return serializedPage != null;
    }

    public Slice getSerializedPage()
    {
        checkState(serializedPage != null, "ExchangedPage is not serialized");
        return serializedPage;
    }

    public Page getPage()
    {
        checkState(page != null, "ExchangedPage does not contain a raw page");
        return page;
    }

    public int getPositionCount()
    {
        return serializedPage != null ? getSerializedPagePositionCount(serializedPage) : page.getPositionCount();
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }
}
