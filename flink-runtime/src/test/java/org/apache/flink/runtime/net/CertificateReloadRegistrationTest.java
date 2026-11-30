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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.core.security.watch.LocalFSWatchSingleton;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the opt-in boundary and registration lifetime of TLS reload support. */
class CertificateReloadRegistrationTest {
    @AfterEach
    void closeRegistrations() throws IOException {
        LocalFSWatchSingleton.getInstance().close();
    }

    @Test
    void testReloadIsDisabledByDefault() throws Exception {
        final Configuration config =
                SSLUtilsTest.createInternalSslConfigWithKeyAndTrustStores("JDK");
        assertThat(SecurityOptions.isCertificateReloadEnabled(config)).isFalse();
        SSLUtils.createInternalClientSSLEngineFactory(config);
        assertThat(LocalFSWatchSingleton.getInstance().getWatchers()).isEmpty();
    }

    @Test
    void testSocketFactoriesDoNotLeakRegistrations() throws Exception {
        final Configuration config =
                SSLUtilsTest.createInternalSslConfigWithKeyAndTrustStores("JDK");
        config.set(SecurityOptions.SSL_RELOAD, true);
        for (int i = 0; i < 5; i++) {
            SSLUtils.createSSLClientSocketFactory(config);
            SSLUtils.createSSLServerSocketFactory(config);
        }
        assertThat(LocalFSWatchSingleton.getInstance().getWatchers()).isEmpty();
    }

    @Test
    void testNettyContextsRegisterWhenEnabled() throws Exception {
        final Configuration config =
                SSLUtilsTest.createInternalSslConfigWithKeyAndTrustStores("JDK");
        config.set(SecurityOptions.SSL_RELOAD, true);
        SSLUtils.createInternalClientSSLEngineFactory(config);
        assertThat(LocalFSWatchSingleton.getInstance().getWatchers()).hasSize(1);
    }

    @Test
    void testRestClientUsingSystemTrustStoreDoesNotRequireCertificateFiles() throws Exception {
        final Configuration config = new Configuration();
        config.set(SecurityOptions.SSL_REST_ENABLED, true);
        config.set(SecurityOptions.SSL_RELOAD, true);
        SSLUtils.createRestClientSSLEngineFactory(config);
        assertThat(LocalFSWatchSingleton.getInstance().getWatchers()).isEmpty();
    }
}
