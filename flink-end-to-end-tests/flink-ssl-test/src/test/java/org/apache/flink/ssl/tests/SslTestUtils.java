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
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.runtime.rest.RestClient;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersInfo;
import org.apache.flink.tests.util.AutoClosableProcess;
import org.apache.flink.util.concurrent.Executors;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Certificate generation and TLS probes for SSL end-to-end tests. */
final class SslTestUtils {
    private static final String PASSWORD = "password";

    private SslTestUtils() {}

    static Configuration createSslConfiguration(Path directory) throws Exception {
        Files.createDirectories(directory);
        keytool(
                directory,
                "-genkeypair",
                "-alias",
                "ca",
                "-keystore",
                "ca.keystore",
                "-dname",
                "CN=Flink Test CA",
                "-keyalg",
                "RSA",
                "-ext",
                "bc=ca:true",
                "-validity",
                "365");
        keytool(
                directory,
                "-exportcert",
                "-alias",
                "ca",
                "-keystore",
                "ca.keystore",
                "-file",
                "ca.cer");
        keytool(
                directory,
                "-importcert",
                "-alias",
                "ca",
                "-keystore",
                "ca.truststore",
                "-file",
                "ca.cer",
                "-noprompt");
        installCertificate(directory, directory.resolve("initial"));
        final Configuration config = new Configuration();
        config.set(SecurityOptions.SSL_INTERNAL_ENABLED, true);
        config.set(SecurityOptions.SSL_PROVIDER, "JDK");
        config.set(SecurityOptions.SSL_INTERNAL_KEYSTORE_TYPE, "PKCS12");
        config.set(SecurityOptions.SSL_INTERNAL_TRUSTSTORE_TYPE, "PKCS12");
        config.set(
                SecurityOptions.SSL_INTERNAL_KEYSTORE,
                directory.resolve("node.keystore").toString());
        config.set(SecurityOptions.SSL_INTERNAL_KEYSTORE_PASSWORD, PASSWORD);
        config.set(SecurityOptions.SSL_INTERNAL_KEY_PASSWORD, PASSWORD);
        config.set(
                SecurityOptions.SSL_INTERNAL_TRUSTSTORE,
                directory.resolve("ca.truststore").toString());
        config.set(SecurityOptions.SSL_INTERNAL_TRUSTSTORE_PASSWORD, PASSWORD);
        return config;
    }

    static void installCertificate(Path directory, Path stagingDirectory) throws Exception {
        Files.createDirectories(stagingDirectory);
        final String keystore = stagingDirectory.resolve("node.keystore").toString();
        final String request = stagingDirectory.resolve("node.csr").toString();
        final String certificate = stagingDirectory.resolve("node.cer").toString();
        final String subjectAlternativeNames = "SAN=dns:localhost,ip:127.0.0.1,ip:::1";
        keytool(
                directory,
                "-genkeypair",
                "-alias",
                "node",
                "-keystore",
                keystore,
                "-dname",
                "CN=localhost",
                "-keyalg",
                "RSA",
                "-ext",
                subjectAlternativeNames,
                "-validity",
                "365");
        keytool(directory, "-certreq", "-alias", "node", "-keystore", keystore, "-file", request);
        keytool(
                directory,
                "-gencert",
                "-alias",
                "ca",
                "-keystore",
                "ca.keystore",
                "-infile",
                request,
                "-outfile",
                certificate,
                "-ext",
                subjectAlternativeNames,
                "-validity",
                "365");
        keytool(
                directory,
                "-importcert",
                "-alias",
                "ca",
                "-keystore",
                keystore,
                "-file",
                "ca.cer",
                "-noprompt");
        keytool(
                directory,
                "-importcert",
                "-alias",
                "node",
                "-keystore",
                keystore,
                "-file",
                certificate,
                "-noprompt");
        final Path replacement = directory.resolve("node.keystore.new");
        Files.copy(Path.of(keystore), replacement, StandardCopyOption.REPLACE_EXISTING);
        Files.move(
                replacement,
                directory.resolve("node.keystore"),
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
    }

    static X509Certificate readCertificate(Configuration config) throws Exception {
        final KeyStore keystore = KeyStore.getInstance("PKCS12");
        try (InputStream stream =
                Files.newInputStream(Path.of(config.get(SecurityOptions.SSL_INTERNAL_KEYSTORE)))) {
            keystore.load(stream, PASSWORD.toCharArray());
        }
        return (X509Certificate) keystore.getCertificate("node");
    }

    static int getDataPort(Configuration config) throws Exception {
        try (RestClient client = new RestClient(new Configuration(), Executors.directExecutor())) {
            final TaskManagersInfo taskManagers =
                    client.sendRequest(
                                    "localhost",
                                    config.get(RestOptions.PORT),
                                    TaskManagersHeaders.getInstance(),
                                    EmptyMessageParameters.getInstance(),
                                    EmptyRequestBody.getInstance())
                            .get(10, TimeUnit.SECONDS);
            return taskManagers.getTaskManagerInfos().iterator().next().getDataPort();
        }
    }

    static X509Certificate getPeerCertificate(Configuration config, int port) throws Exception {
        try (SSLSocket socket =
                (SSLSocket) createSslContext(config).getSocketFactory().createSocket()) {
            socket.connect(new InetSocketAddress("localhost", port), 5_000);
            socket.setSoTimeout(5_000);
            socket.startHandshake();
            return (X509Certificate) socket.getSession().getPeerCertificates()[0];
        }
    }

    static SSLContext createSslContext(Configuration config) throws Exception {
        final KeyStore keys = loadKeyStore(config.get(SecurityOptions.SSL_INTERNAL_KEYSTORE));
        final KeyManagerFactory keyManagers =
                KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagers.init(keys, PASSWORD.toCharArray());
        final TrustManagerFactory trustManagers =
                TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagers.init(loadKeyStore(config.get(SecurityOptions.SSL_INTERNAL_TRUSTSTORE)));
        final SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers.getKeyManagers(), trustManagers.getTrustManagers(), null);
        return context;
    }

    private static KeyStore loadKeyStore(String file) throws Exception {
        final KeyStore keystore = KeyStore.getInstance("PKCS12");
        try (InputStream stream = Files.newInputStream(Path.of(file))) {
            keystore.load(stream, PASSWORD.toCharArray());
        }
        return keystore;
    }

    private static void keytool(Path directory, String... arguments) throws Exception {
        final List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(Arrays.asList(arguments));
        for (int i = 1; i < command.size(); i++) {
            if (command.get(i).equals("-keystore") || command.get(i).equals("-file")) {
                command.set(i + 1, directory.resolve(command.get(i + 1)).toString());
            }
        }
        command.addAll(Arrays.asList("-storepass", PASSWORD, "-storetype", "PKCS12"));
        AutoClosableProcess.runBlocking(command.toArray(new String[0]));
    }
}
