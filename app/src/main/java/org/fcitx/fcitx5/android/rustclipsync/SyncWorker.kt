/* SPDX-License-Identifier: LGPL-2.1-or-later */
package org.fcitx.fcitx5.android.rustclipsync

import java.util.concurrent.ScheduledFuture
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

/** One scheduled tick at a time. A null delay parks the worker until a new event arrives. */
internal class SyncWorker(name: String, private val work: () -> Long?) : AutoCloseable {
    private val executor = ScheduledThreadPoolExecutor(1) { task ->
        Thread(task, name).apply { isDaemon = true }
    }.apply { removeOnCancelPolicy = true }
    private var scheduled: ScheduledFuture<*>? = null
    private var ticket = 0L
    private var working = false
    private var wakeRequested = false
    private var closed = false

    @Synchronized fun wake() {
        if (closed) return
        if (working) wakeRequested = true else schedule(0)
    }

    private fun schedule(delayMs: Long) {
        scheduled?.cancel(false)
        val next = ++ticket
        scheduled = executor.schedule({ tick(next) }, delayMs, TimeUnit.MILLISECONDS)
    }

    private fun tick(next: Long) {
        synchronized(this) {
            if (closed || next != ticket) return
            scheduled = null
            working = true
        }
        var delay: Long? = null
        try {
            delay = work()
        } finally {
            synchronized(this) {
                working = false
                val nextDelay = if (wakeRequested) 0 else delay
                wakeRequested = false
                if (!closed && nextDelay != null) schedule(nextDelay)
            }
        }
    }

    @Synchronized override fun close() {
        closed = true
        executor.shutdownNow()
    }
}

internal class SyncRetry(private val clock: () -> Long) {
    private var deadline = 0L
    private var delay = 1_000L

    @Synchronized fun remaining(): Long = (deadline - clock()).coerceAtLeast(0)

    @Synchronized fun defer(): Long {
        val wait = delay
        deadline = clock() + wait
        delay = (delay * 2).coerceAtMost(30_000L)
        return wait
    }

    @Synchronized fun reset() {
        deadline = 0
        delay = 1_000L
    }
}
