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

import org.apache.flink.annotation.Internal;
import org.apache.flink.core.security.watch.LocalFSWatchServiceListener;
import org.apache.flink.util.function.SupplierWithException;

import org.apache.flink.shaded.netty4.io.netty.buffer.ByteBufAllocator;
import org.apache.flink.shaded.netty4.io.netty.handler.ssl.ApplicationProtocolNegotiator;
import org.apache.flink.shaded.netty4.io.netty.handler.ssl.SslContext;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSessionContext;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/** Replaces the context used by new connections while existing engines keep their context. */
@Internal
public final class ReloadableSslContext extends SslContext implements LocalFSWatchServiceListener {
    private final SupplierWithException<SslContext, Exception> loader;
    private final AtomicReference<ReloadState> state = new AtomicReference<>(ReloadState.CLEAN);
    private volatile SslContext context;

    ReloadableSslContext(SupplierWithException<SslContext, Exception> loader) throws Exception {
        this.loader = loader;
        context = loader.get();
    }

    private SslContext currentContext() {
        reloadContextIfNeeded(() -> context = loader.get());
        return context;
    }

    @Override
    public AtomicReference<ReloadState> getReloadStateReference() {
        return state;
    }

    @Override
    public boolean isClient() {
        return context.isClient();
    }

    @Override
    public List<String> cipherSuites() {
        return context.cipherSuites();
    }

    @Override
    public ApplicationProtocolNegotiator applicationProtocolNegotiator() {
        return context.applicationProtocolNegotiator();
    }

    @Override
    public SSLEngine newEngine(ByteBufAllocator allocator) {
        return currentContext().newEngine(allocator);
    }

    @Override
    public SSLEngine newEngine(ByteBufAllocator allocator, String peerHost, int peerPort) {
        return currentContext().newEngine(allocator, peerHost, peerPort);
    }

    @Override
    public SSLSessionContext sessionContext() {
        return context.sessionContext();
    }
}
