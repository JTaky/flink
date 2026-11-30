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

package org.apache.flink.runtime.net;

import org.apache.flink.shaded.netty4.io.netty.buffer.UnpooledByteBufAllocator;
import org.apache.flink.shaded.netty4.io.netty.handler.ssl.SslContextBuilder;

import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLEngine;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests replacement and failure handling without changing existing SSL engines. */
class ReloadableSslContextTest {
    @Test
    void testOnlyNewEnginesUseReplacementContext() throws Exception {
        final AtomicReference<String> protocol = new AtomicReference<>("TLSv1.2");
        final ReloadableSslContext context =
                new ReloadableSslContext(
                        () -> SslContextBuilder.forClient().protocols(protocol.get()).build());
        final SSLEngine existing = context.newEngine(UnpooledByteBufAllocator.DEFAULT);
        protocol.set("TLSv1.3");
        context.onFileOrDirectoryModified(Path.of("keystore"));
        assertThat(context.newEngine(UnpooledByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactly("TLSv1.3");
        assertThat(existing.getEnabledProtocols()).containsExactly("TLSv1.2");
    }

    @Test
    void testFailedReloadRetainsContextAndRetriesOnNextConnection() throws Exception {
        final AtomicBoolean fail = new AtomicBoolean();
        final AtomicReference<String> protocol = new AtomicReference<>("TLSv1.2");
        final ReloadableSslContext context =
                new ReloadableSslContext(
                        () -> {
                            if (fail.get()) {
                                throw new IOException("incomplete keystore");
                            }
                            return SslContextBuilder.forClient().protocols(protocol.get()).build();
                        });
        fail.set(true);
        protocol.set("TLSv1.3");
        context.onFileOrDirectoryModified(Path.of("keystore"));
        assertThat(context.newEngine(UnpooledByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactly("TLSv1.2");
        fail.set(false);
        assertThat(context.newEngine(UnpooledByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactly("TLSv1.3");
    }
}
