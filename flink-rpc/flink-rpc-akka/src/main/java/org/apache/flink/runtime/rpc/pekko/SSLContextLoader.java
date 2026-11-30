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

import org.apache.flink.core.security.watch.LocalFSWatchServiceListener;
import org.apache.flink.util.function.SupplierWithException;

import org.apache.pekko.remote.RemoteTransportException;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;

import java.security.GeneralSecurityException;

/** Lazily loads Pekko TLS contexts and retains the last usable context on reload failure. */
final class SSLContextLoader
        extends LocalFSWatchServiceListener.AbstractLocalFSWatchServiceListener {
    private final SupplierWithException<SSLContext, GeneralSecurityException> loader;
    private volatile SSLContext context;

    SSLContextLoader(SupplierWithException<SSLContext, GeneralSecurityException> loader) {
        this.loader = loader;
    }

    SSLEngine createSSLEngine() {
        if (context == null) {
            initializeContext();
        } else {
            reloadContextIfNeeded(this::loadContext);
        }
        return context.createSSLEngine();
    }

    private synchronized void initializeContext() {
        if (context == null) {
            loadContext();
        }
    }

    private void loadContext() {
        try {
            context = loader.get();
        } catch (GeneralSecurityException e) {
            throw new RemoteTransportException(
                    "Server SSL connection could not be established because SSL context could not be constructed",
                    e);
        }
    }
}
