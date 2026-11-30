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

package org.apache.flink.runtime.blob;

import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.SecurityOptions;

import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the listening socket's replacement and failure behavior. */
class BlobServerSocketTest {
    @Test
    void testReloadKeepsTheBoundPort() throws Exception {
        final Configuration config = new Configuration();
        config.set(BlobServerOptions.PORT, "0");
        try (BlobServerSocket socket = new BlobServerSocket(config, 10)) {
            final ServerSocket previous = socket.getServerSocket();
            final int port = socket.getPort();
            socket.onFileOrDirectoryModified(Path.of("keystore"));
            assertThat(socket.reloadContextIfNeeded()).isTrue();
            assertThat(socket.getPort()).isEqualTo(port);
            assertThat(previous.isClosed()).isTrue();
            assertThat(socket.getServerSocket().isClosed()).isFalse();
        }
    }

    @Test
    void testReloadPreservesAcceptedConnections() throws Exception {
        final Configuration config = new Configuration();
        config.set(BlobServerOptions.PORT, "0");
        try (BlobServerSocket server = new BlobServerSocket(config, 10);
                Socket client = new Socket("localhost", server.getPort());
                Socket accepted = server.getServerSocket().accept()) {
            client.setSoTimeout(5_000);
            final int port = server.getPort();
            server.onFileOrDirectoryModified(Path.of("keystore"));
            assertThat(server.reloadContextIfNeeded()).isTrue();
            assertThat(server.getPort()).isEqualTo(port);
            accepted.getOutputStream().write(7);
            assertThat(client.getInputStream().read()).isEqualTo(7);
        }
    }

    @Test
    void testInvalidReplacementLeavesListenerOpenAndCanBeRetried() throws Exception {
        final Configuration config = new Configuration();
        config.set(BlobServerOptions.PORT, "0");
        try (BlobServerSocket socket = new BlobServerSocket(config, 10)) {
            final ServerSocket previous = socket.getServerSocket();
            config.set(SecurityOptions.SSL_INTERNAL_ENABLED, true);
            config.set(SecurityOptions.SSL_INTERNAL_KEYSTORE, "missing.keystore");
            socket.onFileOrDirectoryModified(Path.of("keystore"));
            assertThat(socket.reloadContextIfNeeded()).isFalse();
            assertThat(socket.getServerSocket()).isSameAs(previous);
            assertThat(previous.isClosed()).isFalse();
            config.set(SecurityOptions.SSL_INTERNAL_ENABLED, false);
            assertThat(socket.reloadContextIfNeeded()).isTrue();
            assertThat(socket.getPort()).isEqualTo(previous.getLocalPort());
        }
    }
}
