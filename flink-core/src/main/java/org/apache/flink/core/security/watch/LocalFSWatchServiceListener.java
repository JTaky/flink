/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.core.security.watch;

import org.apache.flink.annotation.Internal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

/** Marks resources dirty on file changes and coordinates lazy reloads. */
@Internal
public interface LocalFSWatchServiceListener {
    /** Reload state, including changes received while a loader is running. */
    enum ReloadState {
        CLEAN,
        DIRTY,
        RELOADING,
        RELOADING_DIRTY
    }

    /** Loads a replacement resource before publishing it to readers. */
    @FunctionalInterface
    interface ContextLoader {
        void loadContext() throws Exception;
    }

    Logger LOG = LoggerFactory.getLogger(LocalFSWatchServiceListener.class);

    AtomicReference<ReloadState> getReloadStateReference();

    default void onWatchStarted(Path realDirectoryPath) {
        // Files may change between the initial load and watch registration.
        markDirty();
    }

    default void onFileOrDirectoryCreated(Path relativePath) {
        markDirty();
    }

    default void onFileOrDirectoryDeleted(Path relativePath) {
        markDirty();
    }

    default void onFileOrDirectoryModified(Path relativePath) {
        markDirty();
    }

    default void markDirty() {
        getReloadStateReference()
                .updateAndGet(
                        state ->
                                state == ReloadState.RELOADING
                                                || state == ReloadState.RELOADING_DIRTY
                                        ? ReloadState.RELOADING_DIRTY
                                        : ReloadState.DIRTY);
    }

    /** Keeps the previous resource available while one thread loads a replacement. */
    default boolean reloadContextIfNeeded(ContextLoader loader) {
        final AtomicReference<ReloadState> state = getReloadStateReference();
        if (!state.compareAndSet(ReloadState.DIRTY, ReloadState.RELOADING)) {
            return false;
        }
        try {
            loader.loadContext();
            if (!state.compareAndSet(ReloadState.RELOADING, ReloadState.CLEAN)) {
                state.compareAndSet(ReloadState.RELOADING_DIRTY, ReloadState.DIRTY);
            }
            return true;
        } catch (Exception e) {
            LOG.warn(
                    "Failed to reload context; retaining the previous resource and retrying on next use.",
                    e);
            state.set(ReloadState.DIRTY);
            return false;
        }
    }

    /** Base listener with state owned by each resource. */
    abstract class AbstractLocalFSWatchServiceListener implements LocalFSWatchServiceListener {
        private final AtomicReference<ReloadState> reloadState =
                new AtomicReference<>(ReloadState.CLEAN);

        @Override
        public final AtomicReference<ReloadState> getReloadStateReference() {
            return reloadState;
        }
    }
}
