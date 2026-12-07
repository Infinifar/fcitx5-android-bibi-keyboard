/* SPDX-License-Identifier: LGPL-2.1-or-later */
package org.fcitx.fcitx5.android.rustclipsync

import org.junit.Assert.*
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class SyncWorkerTest {
    @Test fun aWakeupInterruptsRetryDelayAndSuccessfulWorkCanPark() {
        val attempts = AtomicInteger()
        val first = CountDownLatch(1)
        val recovered = CountDownLatch(1)
        val unexpected = CountDownLatch(1)
        SyncWorker("sync-worker-test") {
            when (attempts.incrementAndGet()) {
                1 -> { first.countDown(); 30_000 }
                2 -> { recovered.countDown(); null }
                else -> { unexpected.countDown(); null }
            }
        }.use { worker ->
            worker.wake()
            assertTrue(first.await(2, TimeUnit.SECONDS))
            worker.wake()
            assertTrue(recovered.await(2, TimeUnit.SECONDS))
            assertFalse(unexpected.await(100, TimeUnit.MILLISECONDS))
        }
    }

    @Test fun closedWorkerIgnoresALateWakeup() {
        val unexpected = CountDownLatch(1)
        val worker = SyncWorker("closed-sync-worker-test") { unexpected.countDown(); null }
        worker.close()
        worker.wake()
        assertFalse(unexpected.await(100, TimeUnit.MILLISECONDS))
    }

    @Test fun retryDeadlineIsBoundedAndNetworkWakeupCanResetIt() {
        var now = 1_000L
        val retry = SyncRetry { now }
        assertEquals(0L, retry.remaining())
        assertEquals(1_000L, retry.defer())
        now += 400
        assertEquals(600L, retry.remaining())

        repeat(10) { now += retry.defer() }
        assertEquals(30_000L, retry.defer())
        retry.reset()
        assertEquals(0L, retry.remaining())
        assertEquals(1_000L, retry.defer())
    }
}
