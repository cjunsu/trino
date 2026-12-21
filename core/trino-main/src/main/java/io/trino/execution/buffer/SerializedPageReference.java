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

import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.buffer.ExchangedPage.copyPageShell;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

@ThreadSafe
final class SerializedPageReference
{
    private static final long COMPACTION_MIN_SLACK_BYTES = 64 * 1024;
    private static final AtomicIntegerFieldUpdater<SerializedPageReference> REFERENCE_COUNT_UPDATER = AtomicIntegerFieldUpdater.newUpdater(SerializedPageReference.class, "referenceCount");

    @Nullable
    private final Slice serializedPage;
    @Nullable
    private final Page page;
    private final boolean shared;
    private final int positionCount;
    // Snapshot retained size at enqueue time so downstream Page.compact() cannot shrink the size
    // reported on release and leak memory in OutputBufferMemoryManager.
    private final long retainedSizeInBytes;
    private volatile int referenceCount;

    public SerializedPageReference(Slice serializedPage, int positionCount, int referenceCount)
    {
        this.serializedPage = requireNonNull(serializedPage, "serializedPage is null");
        this.page = null;
        this.shared = false;
        checkArgument(referenceCount > 0, "referenceCount must be at least 1");
        this.positionCount = positionCount;
        this.retainedSizeInBytes = serializedPage.getRetainedSize();
        this.referenceCount = referenceCount;
    }

    private SerializedPageReference(Page page, boolean shared, int referenceCount)
    {
        requireNonNull(page, "page is null");
        checkArgument(referenceCount > 0, "referenceCount must be at least 1");
        this.serializedPage = null;
        this.page = page;
        this.shared = shared;
        this.positionCount = page.getPositionCount();
        this.retainedSizeInBytes = page.getRetainedSizeInBytes();
        this.referenceCount = referenceCount;
    }

    public static SerializedPageReference forPage(Page page, int referenceCount)
    {
        return new SerializedPageReference(compactPage(page), false, referenceCount);
    }

    public static SerializedPageReference forSharedPage(Page page, int referenceCount)
    {
        return new SerializedPageReference(compactPage(page), true, referenceCount);
    }

    private static Page compactPage(Page page)
    {
        if (!hasExcessRetainedBytes(page)) {
            return page;
        }
        Page compacted = copyPageShell(page);
        compacted.compact();
        return compacted;
    }

    private static boolean hasExcessRetainedBytes(Page page)
    {
        for (int i = 0; i < page.getChannelCount(); i++) {
            Block block = page.getBlock(i);
            if (block instanceof RunLengthEncodedBlock rleBlock) {
                block = rleBlock.getValue();
            }
            long sizeInBytes = block.getSizeInBytes();
            long slackBytes = block.getRetainedSizeInBytes() - sizeInBytes;
            if (slackBytes > max(sizeInBytes, COMPACTION_MIN_SLACK_BYTES)) {
                return true;
            }
        }
        return false;
    }

    public void addReference()
    {
        int oldReferences = REFERENCE_COUNT_UPDATER.getAndIncrement(this);
        checkState(oldReferences > 0, "Page has already been dereferenced");
    }

    public boolean isSerialized()
    {
        return serializedPage != null;
    }

    public Slice getSerializedPage()
    {
        checkState(serializedPage != null, "Page reference does not contain a serialized page");
        return serializedPage;
    }

    public Page getPage()
    {
        checkState(page != null, "Page reference does not contain a raw page");
        return page;
    }

    public ExchangedPage getExchangedPage()
    {
        if (serializedPage != null) {
            return ExchangedPage.serialized(serializedPage);
        }
        return ExchangedPage.raw(shared ? copyPageShell(page) : page);
    }

    public int getPositionCount()
    {
        return positionCount;
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    private boolean dereferencePage()
    {
        int remainingReferences = REFERENCE_COUNT_UPDATER.decrementAndGet(this);
        checkState(remainingReferences >= 0, "Page reference count is negative");
        return remainingReferences == 0;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("referenceCount", referenceCount)
                .toString();
    }

    public static long serializeRawPages(
            List<SerializedPageReference> pages,
            Supplier<PageSerializer> serializerFactory,
            List<SerializedPageReference> replacedRawPages,
            List<SerializedPageReference> convertedPages)
    {
        PageSerializer serializer = requireNonNull(serializerFactory, "fallbackSerializerFactory is null").get();
        long addedBytes = 0;
        for (SerializedPageReference ref : pages) {
            if (ref.isSerialized()) {
                convertedPages.add(ref);
            }
            else {
                replacedRawPages.add(ref);
                List<SerializedPageReference> serializedRefs = new ArrayList<>();
                splitAndSerializePage(ref.getPage(), serializer, serializedPage ->
                        serializedRefs.add(new SerializedPageReference(serializedPage, getSerializedPagePositionCount(serializedPage), 1)));
                for (SerializedPageReference serializedRef : serializedRefs) {
                    addedBytes += serializedRef.getRetainedSizeInBytes();
                    convertedPages.add(serializedRef);
                }
            }
        }
        return addedBytes;
    }

    public static void dereferencePage(SerializedPageReference pageReference, PagesReleasedListener onPagesReleased)
    {
        if (pageReference.dereferencePage()) {
            onPagesReleased.onPagesReleased(1, pageReference.getRetainedSizeInBytes());
        }
    }

    public static void dereferencePages(List<SerializedPageReference> serializedPageReferences, PagesReleasedListener onPagesReleased)
    {
        requireNonNull(serializedPageReferences, "serializedPageReferences is null");
        requireNonNull(onPagesReleased, "onPagesReleased is null");
        int releasedPageCount = 0;
        long releasedMemorySizeInBytes = 0;
        for (SerializedPageReference serializedPageReference : serializedPageReferences) {
            if (serializedPageReference.dereferencePage()) {
                releasedPageCount++;
                releasedMemorySizeInBytes += serializedPageReference.getRetainedSizeInBytes();
            }
        }
        if (releasedPageCount > 0) {
            onPagesReleased.onPagesReleased(releasedPageCount, releasedMemorySizeInBytes);
        }
    }

    interface PagesReleasedListener
    {
        void onPagesReleased(int releasedPagesCount, long releasedMemorySizeInBytes);

        static PagesReleasedListener forOutputBufferMemoryManager(OutputBufferMemoryManager memoryManager)
        {
            return (_, releasedMemorySizeInBytes) -> memoryManager.updateMemoryUsage(-releasedMemorySizeInBytes);
        }
    }
}
