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

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.WatchService;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;
import static org.apache.flink.util.Preconditions.checkArgument;

/** Process-local registrations owned by the file watch service. */
@Internal
public final class LocalFSWatchSingleton implements LocalFSDirectoryWatcher {
    // The field must be declared volatile so that double check lock would work
    // correctly.
    private static volatile LocalFSDirectoryWatcher instance;

    private final ConcurrentHashMap<WatchService, LocalFSWatchServiceListener> watchers =
            new ConcurrentHashMap<>();

    private LocalFSWatchSingleton() {}

    public static LocalFSDirectoryWatcher getInstance() {
        LocalFSDirectoryWatcher result = instance;
        if (result != null) {
            return result;
        }
        synchronized (LocalFSWatchSingleton.class) {
            if (instance == null) {
                instance = new LocalFSWatchSingleton();
            }
            return instance;
        }
    }

    public Set<Map.Entry<WatchService, LocalFSWatchServiceListener>> getWatchers() {
        return Collections.unmodifiableSet(watchers.entrySet());
    }

    @Override
    public void registerDirectory(Path[] dirsToWatch, LocalFSWatchServiceListener listener)
            throws IOException {

        checkArgument(dirsToWatch.length > 0, "At least one directory is required.");
        final WatchService watcher = FileSystems.getDefault().newWatchService();
        boolean registered = false;
        try {
            for (Path pathToWatch : dirsToWatch) {
                pathToWatch
                        .toRealPath()
                        .register(watcher, ENTRY_CREATE, ENTRY_DELETE, ENTRY_MODIFY);
            }
            listener.onWatchStarted(dirsToWatch[0]);
            watchers.put(watcher, listener);
            registered = true;
        } finally {
            if (!registered) {
                watcher.close();
            }
        }
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        for (WatchService watcher : watchers.keySet()) {
            try {
                watcher.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        watchers.clear();
        if (failure != null) {
            throw failure;
        }
    }
}
