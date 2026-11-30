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
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.core.security.watch.LocalFSWatchServiceListener;
import org.apache.flink.runtime.net.SSLUtils;
import org.apache.flink.util.NetUtils;

import javax.net.ServerSocketFactory;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Iterator;

/** Owns the listening socket and replaces it on the same port after certificate changes. */
final class BlobServerSocket extends LocalFSWatchServiceListener.AbstractLocalFSWatchServiceListener
        implements Closeable {
    private final Configuration config;
    private final int backlog;
    private volatile ServerSocket serverSocket;

    BlobServerSocket(Configuration config, int backlog) throws IOException {
        this.config = config;
        this.backlog = backlog;
        serverSocket = createSocket(createSocketFactory(), config.get(BlobServerOptions.PORT));
    }

    ServerSocket getServerSocket() {
        return serverSocket;
    }

    int getPort() {
        return serverSocket.getLocalPort();
    }

    synchronized boolean reloadContextIfNeeded() {
        return reloadContextIfNeeded(
                () -> {
                    // Validate the replacement keys before closing the working listener.
                    final ServerSocketFactory factory = createSocketFactory();
                    final int port = getPort();
                    serverSocket.close();
                    serverSocket = createSocket(factory, Integer.toString(port));
                });
    }

    private ServerSocketFactory createSocketFactory() throws IOException {
        if (!SecurityOptions.isInternalSSLEnabled(config)
                || !config.get(BlobServerOptions.SSL_ENABLED)) {
            return ServerSocketFactory.getDefault();
        }
        try {
            return SSLUtils.createSSLServerSocketFactory(config);
        } catch (Exception e) {
            throw new IOException("Failed to initialize SSL for the blob server", e);
        }
    }

    private ServerSocket createSocket(ServerSocketFactory factory, String portRange)
            throws IOException {
        final Iterator<Integer> ports = NetUtils.getPortRangeFromString(portRange);
        final String bindHost =
                config.getOptional(JobManagerOptions.BIND_HOST)
                        .orElseGet(NetUtils::getWildcardIPAddress);
        final ServerSocket socket =
                NetUtils.createSocketFromPorts(
                        ports,
                        port ->
                                factory.createServerSocket(
                                        port, backlog, InetAddress.getByName(bindHost)));
        if (socket == null) {
            throw new IOException(
                    "Unable to open BLOB Server in specified port range: " + portRange);
        }
        return socket;
    }

    @Override
    public synchronized void close() throws IOException {
        serverSocket.close();
    }
}
