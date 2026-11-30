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

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests reload coordination independently of file system event delivery. */
class LocalFSWatchServiceListenerTest {
    private final LocalFSWatchServiceListener listener =
            new LocalFSWatchServiceListener.AbstractLocalFSWatchServiceListener() {};
    private final Path path = Path.of("certificate");

    @Test
    void testRegistrationRequestsRefreshToCoverChangesBeforeWatchingStarted() {
        listener.onWatchStarted(path);
        assertThat(listener.reloadContextIfNeeded(() -> {})).isTrue();
    }

    @Test
    void testChangeDuringReloadIsNotLost() {
        listener.onFileOrDirectoryModified(path);
        assertThat(listener.reloadContextIfNeeded(() -> listener.onFileOrDirectoryModified(path)))
                .isTrue();
        final AtomicInteger reloads = new AtomicInteger();
        assertThat(listener.reloadContextIfNeeded(reloads::incrementAndGet)).isTrue();
        assertThat(reloads).hasValue(1);
        assertThat(listener.reloadContextIfNeeded(reloads::incrementAndGet)).isFalse();
    }

    @Test
    void testFailedReloadIsRetried() {
        listener.onFileOrDirectoryCreated(path);
        assertThat(
                        listener.reloadContextIfNeeded(
                                () -> {
                                    throw new IOException("incomplete keystore");
                                }))
                .isFalse();
        assertThat(listener.reloadContextIfNeeded(() -> {})).isTrue();
        assertThat(listener.reloadContextIfNeeded(() -> {})).isFalse();
    }

    @Test
    void testConcurrentReloadDoesNotStartAnotherLoader() {
        listener.onFileOrDirectoryModified(path);
        assertThat(
                        listener.reloadContextIfNeeded(
                                () -> {
                                    assertThat(
                                                    listener.reloadContextIfNeeded(
                                                            () -> {
                                                                throw new AssertionError(
                                                                        "concurrent reload");
                                                            }))
                                            .isFalse();
                                }))
                .isTrue();
    }
}
