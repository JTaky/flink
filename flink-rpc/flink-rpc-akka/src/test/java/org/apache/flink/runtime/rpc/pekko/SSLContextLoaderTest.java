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

package org.apache.flink.runtime.rpc.pekko;

import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;

import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests lazy initialization, replacement, and retry of Pekko TLS contexts. */
class SSLContextLoaderTest {
    @Test
    void testReloadIsLazyAndOnlyRunsAfterFileChange() {
        final AtomicInteger loads = new AtomicInteger();
        final SSLContextLoader loader =
                new SSLContextLoader(
                        () -> {
                            loads.incrementAndGet();
                            return newContext();
                        });
        assertThat(loads).hasValue(0);
        loader.createSSLEngine();
        loader.createSSLEngine();
        assertThat(loads).hasValue(1);
        loader.onFileOrDirectoryModified(Path.of("keystore"));
        assertThat(loads).hasValue(1);
        loader.createSSLEngine();
        loader.createSSLEngine();
        assertThat(loads).hasValue(2);
    }

    @Test
    void testInitialFailureIsReportedButReloadFailureRetainsContext() {
        final AtomicBoolean fail = new AtomicBoolean(true);
        final AtomicInteger loads = new AtomicInteger();
        final SSLContextLoader loader =
                new SSLContextLoader(
                        () -> {
                            loads.incrementAndGet();
                            if (fail.get()) {
                                throw new GeneralSecurityException("incomplete keystore");
                            }
                            return newContext();
                        });
        assertThatThrownBy(loader::createSSLEngine)
                .hasCauseInstanceOf(GeneralSecurityException.class);
        fail.set(false);
        assertThat(loader.createSSLEngine()).isNotNull();
        loader.onFileOrDirectoryModified(Path.of("keystore"));
        fail.set(true);
        assertThat(loader.createSSLEngine()).isNotNull();
        fail.set(false);
        assertThat(loader.createSSLEngine()).isNotNull();
        assertThat(loads).hasValue(4);
    }

    private static SSLContext newContext() throws GeneralSecurityException {
        final SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, null, null);
        return context;
    }
}
