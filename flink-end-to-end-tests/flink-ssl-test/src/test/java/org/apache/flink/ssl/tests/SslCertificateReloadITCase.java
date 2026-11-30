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

import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.NettyShuffleEnvironmentOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.util.NetUtils;
import org.apache.flink.util.TestLoggerExtension;

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies certificate replacement on each internal TLS transport in real cluster processes. */
@ExtendWith(TestLoggerExtension.class)
class SslCertificateReloadITCase {
    @TempDir private Path directory;

    @ParameterizedTest(name = "certificate renewal enabled: {0}")
    @ValueSource(booleans = {false, true})
    void testCertificateReplacement(boolean reloadEnabled) throws Exception {
        final Configuration config = SslTestUtils.createSslConfiguration(directory);
        config.set(SecurityOptions.SSL_RELOAD, reloadEnabled);
        final X509Certificate initial = SslTestUtils.readCertificate(config);
        try (NetUtils.Port blobPort = NetUtils.getAvailablePort();
                NetUtils.Port rpcPort = NetUtils.getAvailablePort()) {
            config.set(BlobServerOptions.PORT, Integer.toString(blobPort.getPort()));
            config.set(JobManagerOptions.PORT, rpcPort.getPort());
            config.set(NettyShuffleEnvironmentOptions.DATA_PORT, 0);
            SslEndToEndITCase.withCluster(
                    config,
                    () -> {
                        final int[] ports = {
                            blobPort.getPort(), rpcPort.getPort(), SslTestUtils.getDataPort(config)
                        };
                        for (int port : ports) {
                            assertThat(SslTestUtils.getPeerCertificate(config, port))
                                    .isEqualTo(initial);
                        }
                        SslTestUtils.installCertificate(
                                directory, directory.resolve("replacement"));
                        final X509Certificate replacement = SslTestUtils.readCertificate(config);
                        assertThat(replacement).isNotEqualTo(initial);
                        for (int port : ports) {
                            if (reloadEnabled) {
                                awaitCertificate(config, port, replacement);
                            } else {
                                assertThat(SslTestUtils.getPeerCertificate(config, port))
                                        .isEqualTo(initial);
                            }
                        }
                    });
        }
    }

    private static void awaitCertificate(Configuration config, int port, X509Certificate expected)
            throws Exception {
        final long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        Exception lastFailure = null;
        do {
            try {
                if (SslTestUtils.getPeerCertificate(config, port).equals(expected)) {
                    return;
                }
            } catch (Exception e) {
                lastFailure = e;
            }
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Certificate was not replaced on port " + port, lastFailure);
    }
}
