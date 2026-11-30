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
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.tests.util.flink.ClusterController;
import org.apache.flink.tests.util.flink.FlinkResource;
import org.apache.flink.tests.util.flink.FlinkResourceSetup;
import org.apache.flink.util.NetUtils;
import org.apache.flink.util.TestLoggerExtension;
import org.apache.flink.util.function.RunnableWithException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.security.cert.X509Certificate;

import static org.assertj.core.api.Assertions.assertThat;

/** Baseline SSL coverage shared by the certificate renewal tests. */
@ExtendWith(TestLoggerExtension.class)
class SslEndToEndITCase {
    @TempDir private Path directory;

    @Test
    void testInternalSslEndpoints() throws Exception {
        final Configuration config = SslTestUtils.createSslConfiguration(directory);
        final X509Certificate expected = SslTestUtils.readCertificate(config);
        try (NetUtils.Port blobPort = NetUtils.getAvailablePort();
                NetUtils.Port rpcPort = NetUtils.getAvailablePort()) {
            config.set(BlobServerOptions.PORT, Integer.toString(blobPort.getPort()));
            config.set(JobManagerOptions.PORT, rpcPort.getPort());
            config.set(NettyShuffleEnvironmentOptions.DATA_PORT, 0);
            withCluster(
                    config,
                    () -> {
                        assertThat(SslTestUtils.getPeerCertificate(config, blobPort.getPort()))
                                .isEqualTo(expected);
                        assertThat(SslTestUtils.getPeerCertificate(config, rpcPort.getPort()))
                                .isEqualTo(expected);
                        assertThat(
                                        SslTestUtils.getPeerCertificate(
                                                config, SslTestUtils.getDataPort(config)))
                                .isEqualTo(expected);
                    });
        }
    }

    @Test
    void testSslDisabledDoesNotRequireCertificates() throws Exception {
        final Configuration config = new Configuration();
        config.set(SecurityOptions.SSL_INTERNAL_ENABLED, false);
        config.set(
                SecurityOptions.SSL_INTERNAL_KEYSTORE,
                directory.resolve("missing.keystore").toString());
        config.set(
                SecurityOptions.SSL_INTERNAL_TRUSTSTORE,
                directory.resolve("missing.truststore").toString());
        withCluster(config, () -> {});
    }

    static void withCluster(Configuration config, RunnableWithException test) throws Exception {
        try (NetUtils.Port restPort = NetUtils.getAvailablePort()) {
            config.set(RestOptions.PORT, restPort.getPort());
            config.set(RestOptions.BIND_PORT, Integer.toString(restPort.getPort()));
            final FlinkResource resource =
                    FlinkResource.get(
                            FlinkResourceSetup.builder().addConfiguration(config).build());
            boolean success = false;
            try {
                resource.before();
                try (ClusterController ignored = resource.startCluster(1)) {
                    test.run();
                }
                success = true;
            } finally {
                if (success) {
                    resource.afterTestSuccess();
                } else {
                    resource.afterTestFailure();
                }
            }
        }
    }
}
