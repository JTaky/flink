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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests directory event delivery and ownership of native watch resources. */
class LocalFSWatchSingletonTest {
    @TempDir private Path directory;

    @AfterEach
    void closeWatchers() throws IOException {
        LocalFSWatchSingleton.getInstance().close();
    }

    @Test
    void testFileChangesReachListenerAndServiceClosesRegistrations() throws Exception {
        final Path certificate = Files.write(directory.resolve("certificate"), new byte[] {1});
        final CountDownLatch changed = new CountDownLatch(1);
        final LocalFSWatchServiceListener listener =
                new LocalFSWatchServiceListener.AbstractLocalFSWatchServiceListener() {
                    @Override
                    public void onFileOrDirectoryModified(Path path) {
                        super.onFileOrDirectoryModified(path);
                        changed.countDown();
                    }
                };
        final LocalFSWatchService service = new LocalFSWatchService(Duration.ofMillis(10));
        try (LocalFSWatchService ignored = service) {
            LocalFSWatchSingleton.getInstance().registerDirectory(new Path[] {directory}, listener);
            service.start();
            Files.write(certificate, new byte[] {2});
            assertThat(changed.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(listener.reloadContextIfNeeded(() -> {})).isTrue();
        }
        assertThat(service.isAlive()).isFalse();
        assertThat(LocalFSWatchSingleton.getInstance().getWatchers()).isEmpty();
    }

    @Test
    void testFailedRegistrationDoesNotRetainWatcher() {
        assertThatThrownBy(
                        () ->
                                LocalFSWatchSingleton.getInstance()
                                        .registerDirectory(
                                                new Path[] {directory.resolve("missing")},
                                                new LocalFSWatchServiceListener
                                                        .AbstractLocalFSWatchServiceListener() {}))
                .isInstanceOf(IOException.class);
        assertThat(LocalFSWatchSingleton.getInstance().getWatchers()).isEmpty();
    }
}
