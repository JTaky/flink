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

package org.apache.flink.ssl.tests;

import org.apache.flink.configuration.Configuration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;

import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the certificate fixture without a Flink distribution. */
class SslTestUtilsITCase {
    @TempDir private Path directory;

    @Test
    void testReplacingCertificatePreservesMutualTrust() throws Exception {
        final Configuration config = SslTestUtils.createSslConfiguration(directory);
        final X509Certificate original = SslTestUtils.readCertificate(config);
        assertMutuallyTrusted(config, original);
        SslTestUtils.installCertificate(directory, directory.resolve("replacement"));
        final X509Certificate replacement = SslTestUtils.readCertificate(config);
        assertThat(replacement).isNotEqualTo(original);
        assertMutuallyTrusted(config, replacement);
    }

    private static void assertMutuallyTrusted(Configuration config, X509Certificate expected)
            throws Exception {
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try (SSLServerSocket server =
                (SSLServerSocket)
                        SslTestUtils.createSslContext(config)
                                .getServerSocketFactory()
                                .createServerSocket(0)) {
            server.setNeedClientAuth(true);
            server.setSoTimeout(10_000);
            final Future<X509Certificate> peer =
                    executor.submit(
                            () -> {
                                try (SSLSocket socket = (SSLSocket) server.accept()) {
                                    socket.setSoTimeout(10_000);
                                    socket.startHandshake();
                                    return (X509Certificate)
                                            socket.getSession().getPeerCertificates()[0];
                                }
                            });
            assertThat(SslTestUtils.getPeerCertificate(config, server.getLocalPort()))
                    .isEqualTo(expected);
            assertThat(peer.get(10, TimeUnit.SECONDS)).isEqualTo(expected);
        } finally {
            executor.shutdownNow();
        }
    }
}
