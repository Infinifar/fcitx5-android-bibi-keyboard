/* SPDX-License-Identifier: LGPL-2.1-or-later */
package org.fcitx.fcitx5.android.rustclipsync

import android.content.ClipData
import android.content.ClipboardManager
import android.content.ComponentName
import android.content.Context
import android.content.SharedPreferences
import android.net.ConnectivityManager
import android.net.Network
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.os.PersistableBundle
import android.os.SystemClock
import android.preference.PreferenceManager
import android.provider.Settings
import org.fcitx.fcitx5.android.utils.clipboardIsSensitive
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

internal const val RCS_DIRECTION = "rustclipsync_direction"
internal const val RCS_ENABLED = "rustclipsync_enabled"
internal const val RCS_ALLOW_SENSITIVE = "rustclipsync_allow_sensitive"
internal const val RCS_STATUS = "rustclipsync_status"
internal const val RCS_PAIRED = "rustclipsync_paired"
internal const val RCS_DEVICE_ID = "rustclipsync_device_id"
internal const val RCS_REVIEW_PENDING = "rustclipsync_review_pending"

/** One sender and one long-poll worker, with all clipboard access on the main thread. */
@Suppress("DEPRECATION")
internal class SyncRuntime(private val service: Context, private val activeImeOverride: (() -> Boolean)? = null) {
    private val prefs = PreferenceManager.getDefaultSharedPreferences(service)
    private val clipboard = service.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
    private val store = SyncStore(service)
    private val handler = Handler(Looper.getMainLooper())
    private val lifecycle = Any()
    private val generation = AtomicLong()
    private val echo = AtomicReference<ClipboardEcho?>(null)
    @Volatile private var currentRun: Run? = null
    private val connectivity = service.getSystemService(ConnectivityManager::class.java)
    private var watchingNetwork = false

    private val networkCallback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            val run = currentRun ?: return
            if (!active(run) || !run.enabled) return
            run.networkGeneration.incrementAndGet()
            run.sendRetry.reset()
            run.receiveRetry.reset()
            run.sender.wake()
            run.receiver.wake()
        }
    }

    private val preferenceListener = SharedPreferences.OnSharedPreferenceChangeListener { _, key ->
        if (key == RCS_ENABLED || key == RCS_DIRECTION || key == RCS_PAIRED) reconcile()
        if (key == RCS_ALLOW_SENSITIVE) {
            generation.incrementAndGet()
            onInputAvailable()
        }
    }

    private val listener = ClipboardManager.OnPrimaryClipChangedListener {
        val run = currentRun ?: return@OnPrimaryClipChangedListener
        if (!active(run) || !run.enabled || !run.direction.sends || !isDefaultIme()) return@OnPrimaryClipChangedListener
        val eventGeneration = generation.incrementAndGet()
        val clip = try { clipboard.primaryClip } catch (_: Exception) { null }
        val now = SystemClock.elapsedRealtime()
        val expected = echo.get()
        val marker = if (Build.VERSION.SDK_INT >= 24) clip?.description?.extras?.getString(MARKER) else null
        if (expected?.matches(marker, now) == true) {
            return@OnPrimaryClipChangedListener
        }
        echo.set(null)
        val sensitive = clipboardIsSensitive(clip?.description)
        val allowSensitive = prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)
        val text = try { if ((!sensitive || allowSensitive) && clip != null && clip.itemCount > 0) clip.getItemAt(0).text?.toString() else null }
            catch (_: Exception) { null }
        val candidate = text?.takeIf { it.isNotEmpty() && it.length <= SyncStore.MAX_TEXT_BYTES }
        val value = if (sensitive && !allowSensitive) null else candidate
        enqueueLocal(run, LocalUpdate(value, sensitive, eventGeneration))
    }

    fun create() {
        if (Build.VERSION.SDK_INT < 24) {
            prefs.edit().putString(RCS_STATUS, "unsupported").apply()
            return
        }
        prefs.registerOnSharedPreferenceChangeListener(preferenceListener)
        clipboard.addPrimaryClipChangedListener(listener)
        reconcile()
        try {
            connectivity?.let {
                it.registerDefaultNetworkCallback(networkCallback)
                watchingNetwork = true
            }
        } catch (_: SecurityException) {
            // The scheduled retry also works without network notifications.
        }
    }

    fun destroy() {
        if (Build.VERSION.SDK_INT < 24) return
        if (watchingNetwork) {
            connectivity?.unregisterNetworkCallback(networkCallback)
            watchingNetwork = false
        }
        prefs.unregisterOnSharedPreferenceChangeListener(preferenceListener)
        clipboard.removePrimaryClipChangedListener(listener)
        stop()
    }

    fun onInputAvailable() {
        val run = currentRun ?: return
        if (!active(run) || !run.enabled) return
        run.sender.wake()
        run.receiver.wake()
    }

    private fun direction() = SyncDirection.preference(prefs.getString(RCS_DIRECTION, null))

    private fun reconcile() {
        val enabled = prefs.getBoolean(RCS_ENABLED, false)
        val paired = prefs.getBoolean(RCS_PAIRED, false)
        val selected = direction()
        val previous = currentRun
        if (previous != null && previous.enabled == enabled && previous.direction == selected && previous.pairedHint == paired) return
        if (previous?.enabled == true && !enabled) prefs.edit().putBoolean(RCS_REVIEW_PENDING, true).apply()
        stop()
        if ((!enabled && !paired) || prefs.getString(RCS_STATUS, "") in BLOCKED_STATUS) return
        val run = Run(enabled, selected, paired)
        synchronized(lifecycle) { currentRun = run }
        run.sender.wake()
    }

    private fun stop() {
        val previous = synchronized(lifecycle) {
            val run = currentRun
            currentRun = null
            generation.incrementAndGet()
            echo.set(null)
            run
        }
        previous?.close()
    }

    private fun active(run: Run) = currentRun === run && !run.blocked &&
        run.enabled == prefs.getBoolean(RCS_ENABLED, false) && run.direction == direction()

    private fun initialize(run: Run, current: StoredSession): SyncDirectionController? {
        var session = current
        if (session.state.applying != null) session = store.update {
            if (active(run) && current.samePair(it)) it.copy(state = it.state.recoverAmbiguousApply()) else it
        }
        if (run.enabled) {
            if (session.state.pending != null && prefs.getString(RCS_STATUS, "") in setOf("conflict", "expired"))
                session = store.update { if (active(run) && session.samePair(it))
                    it.copy(state = it.state.beginConflictRecovery()) else it }
            if (session.state.pending == null && !session.state.recoveringConflict &&
                prefs.getString(RCS_STATUS, "") in setOf("conflict", "expired", "recovering")) status(run, "connecting")
            if (session.state.pending != null && !session.state.discardPending && !session.state.recoveringConflict)
                reviewRecoveredCopy(run, session)
            if (active(run) && prefs.getBoolean(RCS_REVIEW_PENDING, false)) {
                store.update { if (active(run) && session.samePair(it) && it.state.pending != null)
                    it.copy(state = it.state.beginConflictRecovery()) else it }
                synchronized(lifecycle) {
                    if (active(run)) prefs.edit().putBoolean(RCS_REVIEW_PENDING, false).apply()
                }
            }
        }
        return synchronized(lifecycle) {
            if (!active(run)) null else SyncDirectionController(store::load, store::update,
                SyncDirectionTransport(SyncTransport(session.url))).also { run.controller = it }
        }
    }

    private fun isDefaultIme(): Boolean = activeImeOverride?.invoke() ?: try {
        val current = Settings.Secure.getString(service.contentResolver, Settings.Secure.DEFAULT_INPUT_METHOD)
        val component = ComponentName.unflattenFromString(current ?: "")
        component?.packageName == service.packageName && component.className == service.javaClass.name
    } catch (_: Exception) { false }

    private fun enqueueLocal(run: Run, value: LocalUpdate) {
        val queue = run.localQueue
        val schedule = synchronized(queue) {
            queue.latest = value
            queue.busy.set(1)
            if (queue.scheduled) false else { queue.scheduled = true; true }
        }
        if (!schedule) return
        try {
            run.localWriter.execute {
                while (true) {
                    val next = synchronized(queue) {
                        val item = queue.latest
                        queue.latest = null
                        if (item == null) { queue.scheduled = false; queue.busy.set(0) }
                        item
                    } ?: break
                    try {
                        if (!active(run)) continue
                        val safe = next.text?.takeIf { it.toByteArray(Charsets.UTF_8).size <= SyncStore.MAX_TEXT_BYTES }
                        store.update { current ->
                            if (!active(run) || next.generation != generation.get() || !current.paired || !current.enabled || current.logoutPending) current
                            else current.copy(state = if (safe == null || (next.sensitive && !prefs.getBoolean(RCS_ALLOW_SENSITIVE, false))) current.state.localCleared()
                                else current.state.localCopy(LocalCopy(UUID.randomUUID().toString(), safe, System.currentTimeMillis(), next.sensitive), current.observedRevision))
                        }
                    } catch (_: Exception) { block(run, "storage_error") }
                }
                if (active(run)) run.sender.wake()
            }
        } catch (_: RejectedExecutionException) {
            synchronized(queue) { queue.latest = null; queue.scheduled = false; queue.busy.set(0) }
        }
    }

    /** A copy may have changed while the input method process was not running. */
    private fun reviewRecoveredCopy(run: Run, previous: StoredSession) {
        val expected = previous.state.queued ?: previous.state.pending?.copy ?: return
        val startGeneration = generation.get()
        val known = AtomicBoolean(false)
        val snapshot = AtomicReference<Pair<String?, Boolean>?>(null)
        val latch = CountDownLatch(1)
        handler.post {
            try {
                if (active(run) && isDefaultIme()) {
                    val clip = clipboard.primaryClip
                    val sensitive = clipboardIsSensitive(clip?.description)
                    val text = if ((!sensitive || prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)) && clip != null && clip.itemCount > 0)
                        clip.getItemAt(0).text?.toString() else null
                    snapshot.set(text to sensitive)
                    known.set(true)
                }
            } catch (_: Exception) { }
            finally { latch.countDown() }
        }
        val current = if (latch.await(5, TimeUnit.SECONDS) && known.get()) snapshot.get() else null
        if (current == null || current.first != expected.text || current.second != expected.sensitive ||
            (expected.sensitive && !prefs.getBoolean(RCS_ALLOW_SENSITIVE, false))) {
            store.update { latest ->
                if (active(run) && previous.samePair(latest) && latest.state == previous.state && latest.state.applying == null &&
                    generation.get() == startGeneration && run.localQueue.busy.get() == 0)
                    latest.copy(state = latest.state.beginConflictRecovery()) else latest
            }
        }
    }

    private fun sendOnce(run: Run): Long? {
        if (!active(run)) return null
        val retryDelay = run.sendRetry.remaining()
        if (retryDelay > 0) return retryDelay
        val network = run.networkGeneration.get()
        try {
            val stored = store.load()
            if (stored == null || !stored.paired || stored.logoutPending) {
                block(run, if (stored?.logoutPending == true) "logout_unconfirmed" else "not_paired")
                return null
            }
            // Report an outstanding pause, then park until the user enables sync.
            if (!stored.needsControlReport(run.enabled)) {
                status(run, "disabled")
                return null
            }
            val controller = run.controller ?: initialize(run, stored) ?: return null
            var session = controller.ensure(run.direction, !run.enabled, { publishLease(run, it) }) { active(run) }
            if (!active(run)) return null
            if (!run.enabled) {
                status(run, "disabled")
                controller.close()
                return null
            }
            if (session.state.applying != null) return LEASE_REFRESH_MS
            if (run.reviewBeforeSend.getAndSet(false) && session.state.pending != null && !session.state.recoveringConflict) {
                reviewRecoveredCopy(run, session)
                session = store.load() ?: return null
            }
            if (!canUse(run, session) || run.localQueue.busy.get() != 0) return LEASE_REFRESH_MS
            session = enforceSensitivePolicy(run, session)
            val transport = SyncTransport(session.url)
            val pending = session.state.pending
            val now = System.currentTimeMillis()
            if (session.state.recoveringConflict ||
                (pending != null && (prefs.getString(RCS_STATUS, "") in setOf("conflict", "expired") ||
                    now - pending.copy.createdAtMs > MAX_RETRY_MS || now + CLOCK_SKEW_MS < pending.copy.createdAtMs ||
                    pending.baseRevision < session.observedRevision))) {
                val complete = recoverConflict(run, session, transport)
                run.sendRetry.reset()
                return if (!active(run)) null else if (complete) 0 else 1_000
            }
            session.state.ack?.let { ack ->
                try {
                    transport.acknowledge(session, ack)
                } catch (failure: HttpFailure) {
                    if (failure.status != 410 || failure.code != "MESSAGE_GONE") throw failure
                    val remote = transport.state(session)
                    if (remote.epoch != session.state.epoch || remote.revision < ack.revision)
                        throw RecoveryPairingRequired(session.origin())
                }
                val sending = session
                session = store.update { current ->
                    if (canUse(run, sending) && sending.sameLease(current))
                        current.copy(state = current.state.acknowledged(ack)) else current
                }
                if (canUse(run, sending)) connectedStatus(run)
            }
            if (!canUse(run, session)) return if (active(run)) 0 else null

            // Recheck policy after an ACK, which can block while the user changes it.
            session = enforceSensitivePolicy(run, session)
            val copy = session.state.pending
            if (copy == null) {
                run.sendRetry.reset()
                return LEASE_REFRESH_MS
            }
            val sent = if (session.state.queued != null || session.state.discardPending)
                cancelPending(run, session, transport, copy)
            else uploadPending(run, session, transport, copy)
            run.sendRetry.reset()
            return if (sent) 0 else LEASE_REFRESH_MS
        } catch (_: InterruptedException) {
            return null
        } catch (failure: Exception) {
            return handleFailure(run, failure, network, fromReceiver = false)
        }
    }

    private fun publishLease(run: Run, accepted: StoredSession): StoredSession {
        if (!active(run) || !run.enabled) return accepted
        val before = run.lease
        val newSession = before?.sessionId != accepted.control?.sessionId
        val ready = if (newSession) {
            val remote = SyncTransport(accepted.url).state(accepted)
            if (remote.epoch != accepted.state.epoch || remote.revision < accepted.observedRevision)
                throw RecoveryPairingRequired(accepted.origin())
            store.update { current ->
                if (active(run) && accepted.sameLease(current))
                    current.copy(observedRevision = maxOf(current.observedRevision, remote.revision)) else current
            }
        } else accepted
        if (!active(run) || !accepted.sameLease(ready)) return ready
        run.lease = ready.control
        if (newSession && run.direction.receives) run.receiver.wake()
        if (before != ready.control) connectedStatus(run)
        return ready
    }

    private fun cancelPending(run: Run, session: StoredSession, transport: SyncTransport, pending: Outbox): Boolean {
        if (!canUse(run, session)) return false
        val revision = transport.cancel(session, pending)
        store.update { current ->
            if (!canUse(run, session) || !session.sameLease(current) || current.state.pending?.copy?.id != pending.copy.id) current
            else if (revision == null) current.copy(state = current.state.cancelled(pending.copy.id))
            else current.copy(state = current.state.committed(pending.copy.id, revision),
                observedRevision = maxOf(current.observedRevision, revision))
        }
        if (canUse(run, session)) connectedStatus(run)
        return true
    }

    private fun uploadPending(run: Run, session: StoredSession, transport: SyncTransport, pending: Outbox): Boolean {
        if (!run.direction.sends || !isDefaultIme()) return false
        val before = generation.get()
        val marked = store.update { current ->
            if (!canUse(run, session) || !session.sameLease(current) || current.state.pending?.copy?.id != pending.copy.id ||
                current.state.queued != null || current.state.discardPending || current.state.applying != null ||
                before != generation.get() || run.reviewBeforeSend.get() ||
                run.localQueue.busy.get() != 0 || pending.baseRevision < current.observedRevision ||
                (pending.copy.sensitive && !prefs.getBoolean(RCS_ALLOW_SENSITIVE, false))) current
            else current.copy(state = current.state.markAttempted())
        }
        val copy = marked.state.pending ?: return false
        if (!canUse(run, marked) || !session.sameLease(marked) || copy.copy.id != pending.copy.id || !copy.attempted ||
            marked.state.queued != null || marked.state.discardPending || marked.state.applying != null ||
            copy.baseRevision < marked.observedRevision || before != generation.get() || run.localQueue.busy.get() != 0 ||
            run.reviewBeforeSend.get() || (copy.copy.sensitive && !prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)) ||
            !isDefaultIme()) return false
        val revision = try {
            transport.send(marked, copy)
        } catch (failure: HttpFailure) {
            if (failure.status == 409 && failure.code == "CONFLICT") throw PendingUploadConflict(failure)
            throw failure
        }
        store.update { current ->
            if (!canUse(run, marked) || !marked.sameLease(current) || current.state.pending?.copy?.id != copy.copy.id) current
            else current.copy(state = current.state.committed(copy.copy.id, revision),
                observedRevision = maxOf(current.observedRevision, revision))
        }
        if (canUse(run, marked)) connectedStatus(run)
        return true
    }

    private fun recoverConflict(run: Run, session: StoredSession, transport: SyncTransport): Boolean {
        generation.incrementAndGet()
        status(run, "recovering")
        try {
            val complete = SyncConflictRecovery(store::load, store::update, transport::state, transport::cancel)
                .recover { canUse(run, session) }
            if (complete) status(run, "connected")
            return complete
        } finally {
            // Copies observed during cancellation and skip recovery cannot be sent.
            generation.incrementAndGet()
        }
    }

    private fun enforceSensitivePolicy(run: Run, session: StoredSession): StoredSession {
        if (session.state.withSensitivePolicy(prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)) == session.state)
            return session
        return store.update { current ->
            if (!canUse(run, session) || !session.sameLease(current)) current
            else current.copy(state = current.state.withSensitivePolicy(prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)))
        }
    }

    private fun canUse(run: Run, session: StoredSession) =
        active(run) && run.enabled && run.lease?.sessionId == session.control?.sessionId && session.control != null &&
            session.enabled && session.paired && !session.logoutPending

    private fun receiveOnce(run: Run): Long? {
        if (!active(run) || !run.enabled || !run.direction.receives || run.lease == null) return null
        val retryDelay = run.receiveRetry.remaining()
        if (retryDelay > 0) return retryDelay
        val network = run.networkGeneration.get()
        try {
            val ready = store.load() ?: return null
            if (!canUse(run, ready)) return null
            val gen = generation.get()
            val transport = SyncTransport(ready.url)
            val remote = try {
                transport.waitForChanges(ready)
            } catch (failure: HttpFailure) {
                if ((failure.status == 409 && failure.code == "CONFLICT") ||
                    (failure.status == 400 && failure.code == "INVALID_REQUEST")) {
                    val state = transport.state(ready)
                    if (state.epoch != ready.state.epoch || state.revision < ready.observedRevision)
                        throw RecoveryPairingRequired(ready.origin())
                }
                throw failure
            }
            if (!canUse(run, ready)) return if (active(run)) 0 else null

            if (remote != null) receive(run, gen, ready, remote, transport)
            if (!canUse(run, ready)) return if (active(run)) 0 else null
            run.receiveRetry.reset()
            connectedStatus(run)
            val after = if (remote != null) store.load() else null
            if (after?.state?.ack != null && after.state.ack != ready.state.ack) run.sender.wake()
            // A hidden IME or an in-flight local copy can defer an eligible delivery.
            return when {
                remote == null -> 250
                after != null && remote.message?.revision?.let { after.state.cursor < it } == true -> 5_000
                else -> 0
            }
        } catch (_: InterruptedException) {
            return null
        } catch (failure: Exception) {
            return handleFailure(run, failure, network, fromReceiver = true)
        }
    }

    private fun handleFailure(run: Run, failure: Exception, network: Long, fromReceiver: Boolean): Long? {
        if (!active(run)) return null
        val controller = run.controller
        if (controller == null) {
            block(run, "storage_error")
            return null
        }
        val action = try {
            controller.handleFailure(failure, { active(run) }) { result ->
                when (result) {
                    SyncFailureAction.Obsolete -> Unit
                    SyncFailureAction.Retry, SyncFailureAction.Reconnect -> {
                        run.reviewBeforeSend.set(true)
                        connectedStatus(run, "offline")
                        if (result == SyncFailureAction.Reconnect) {
                            run.lease = null
                            if (fromReceiver) {
                                run.sendRetry.reset()
                                run.sender.wake()
                            }
                        }
                    }
                    SyncFailureAction.UploadConflict -> status(run, "conflict")
                    SyncFailureAction.PairingRequired -> block(run, "re_pair")
                    SyncFailureAction.Revoked -> block(run, "session_revoked")
                    SyncFailureAction.ProtocolMismatch -> block(run, "protocol_unsupported")
                    SyncFailureAction.StorageError -> block(run, "storage_error")
                }
            }
        } catch (_: SyncStorageFailure) {
            block(run, "storage_error")
            return null
        }
        return when (action) {
            SyncFailureAction.Obsolete, SyncFailureAction.UploadConflict -> if (active(run)) 0 else null
            SyncFailureAction.Reconnect -> if (fromReceiver) null else run.sendRetry.defer()
            SyncFailureAction.Retry -> when {
                network != run.networkGeneration.get() -> 0
                fromReceiver -> run.receiveRetry.defer()
                else -> run.sendRetry.defer()
            }
            else -> null
        }
    }

    private fun receive(run: Run, gen: Long, session: StoredSession, remote: ServerState, transport: SyncTransport) {
        if (!canUse(run, session)) return
        if (remote.epoch != session.state.epoch) throw RecoveryPairingRequired(session.origin())
        store.update { current ->
            if (canUse(run, session) && session.sameLease(current))
                current.copy(observedRevision = maxOf(current.observedRevision, remote.revision)) else current
        }
        if (remote.ackRevision > session.state.cursor) {
            store.update { current ->
                if (canUse(run, session) && session.sameLease(current) && current.state.cursor < remote.ackRevision)
                    current.copy(state = current.state.copy(cursor = remote.ackRevision)) else current
            }
            return
        }
        val message = remote.message ?: return
        if (message.revision <= session.state.cursor || !active(run) || run.localQueue.busy.get() != 0) return
        val latest = store.load() ?: return
        if (!session.sameLease(latest) || latest.state.pending != null || latest.state.applying != null || latest.state.recoveringConflict ||
            message.revision <= latest.state.cursor || gen != generation.get()) return
        if (message.sourceDeviceId == session.state.deviceId) {
            store.update { current ->
                if (canUse(run, session) && session.sameLease(current) && current.state.pending == null && current.state.applying == null && !current.state.recoveringConflict &&
                    message.revision > current.state.cursor && gen == generation.get())
                    current.copy(state = current.state.remoteSelf(message)) else current
            }
            return
        }
        if (message.sensitive && !prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)) {
            store.update { current ->
                if (canUse(run, session) && session.sameLease(current) && current.state.pending == null && current.state.applying == null && !current.state.recoveringConflict &&
                    message.revision > current.state.cursor && gen == generation.get())
                    current.copy(state = current.state.copy(cursor = message.revision,
                        ack = Ack(message.id, message.revision, "skipped"))) else current
            }
            return
        }
        if (!isDefaultIme()) return
        val text = try { transport.content(session, message) }
            catch (e: HttpFailure) { if (e.status == 410 && e.code == "MESSAGE_GONE") return else throw e }
        if (text.toByteArray(Charsets.UTF_8).size.toLong() != remote.size) throw MalformedResponse(session.origin())
        val confirmed = transport.state(session)
        if (confirmed.epoch != session.state.epoch) throw RecoveryPairingRequired(session.origin())
        if (confirmed.message != message || confirmed.size != remote.size) return
        if (!canUse(run, session) || gen != generation.get() || run.localQueue.busy.get() != 0) return
        val journaled = store.update { current ->
            if (canUse(run, session) && session.sameLease(current) && current.state.pending == null && current.state.applying == null && !current.state.recoveringConflict &&
                message.revision > current.state.cursor && gen == generation.get() && run.localQueue.busy.get() == 0)
                current.copy(state = current.state.prepareApply(message)) else current
        }
        if (journaled.state.applying != message) return
        val latch = CountDownLatch(1)
        val allowed = AtomicBoolean(true)
        val result = AtomicReference(ClipboardApplyResult.NotAttempted)
        handler.post {
            try {
                if (allowed.compareAndSet(true, false) && canUse(run, session) && isDefaultIme() &&
                    (!message.sensitive || prefs.getBoolean(RCS_ALLOW_SENSITIVE, false)) &&
                    gen == generation.get() && run.localQueue.busy.get() == 0) {
                    val clip = ClipData.newPlainText("RustClipSync", text)
                    if (Build.VERSION.SDK_INT >= 24) clip.description.extras = PersistableBundle().apply {
                        putString(MARKER, message.id)
                        if (message.sensitive) putBoolean("android.content.extra.IS_SENSITIVE", true)
                        if (Build.VERSION.SDK_INT >= 34) putBoolean("android.content.extra.IS_REMOTE_DEVICE", true)
                    }
                    result.set(applyClipboardWithEcho(message.id, SystemClock::elapsedRealtime, { echo.set(it) }) {
                        clipboard.setPrimaryClip(clip)
                    })
                }
            } catch (_: Exception) { echo.set(null) }
            finally { latch.countDown() }
        }
        val outcome = if (latch.await(5, TimeUnit.SECONDS)) result.get() else {
            allowed.set(false)
            // Recover the journal conservatively if the write may already be in progress.
            if (latch.await(1, TimeUnit.SECONDS)) result.get() else ClipboardApplyResult.Unknown
        }
        store.update { current ->
            if (session.samePair(current) && current.state.applying == message)
                current.copy(state = current.state.finishApply(message.id, outcome)) else current
        }
        if (active(run)) run.sender.wake()
    }

    private fun status(run: Run, value: String) = synchronized(lifecycle) {
        if (active(run) && prefs.getString(RCS_STATUS, "") !in BLOCKED_STATUS)
            prefs.edit().putString(RCS_STATUS, value).apply()
    }

    private fun connectedStatus(run: Run, value: String = "connected") = synchronized(lifecycle) {
        if (active(run) && prefs.getString(RCS_STATUS, "") !in PROTECTED_STATUS)
            prefs.edit().putString(RCS_STATUS, value).apply()
    }

    private fun block(run: Run, value: String) {
        synchronized(lifecycle) {
            if (!active(run)) return
            run.blocked = true
            run.lease = null
            prefs.edit().putString(RCS_STATUS, value).apply()
        }
        run.close()
    }

    private data class LocalUpdate(val text: String?, val sensitive: Boolean, val generation: Long)
    private class LocalQueue {
        var latest: LocalUpdate? = null
        var scheduled = false
        val busy = AtomicInteger()
    }

    private inner class Run(val enabled: Boolean, val direction: SyncDirection, val pairedHint: Boolean) {
        val localQueue = LocalQueue()
        val networkGeneration = AtomicLong()
        val reviewBeforeSend = AtomicBoolean(false)
        val sendRetry = SyncRetry(SystemClock::elapsedRealtime)
        val receiveRetry = SyncRetry(SystemClock::elapsedRealtime)
        val sender = SyncWorker("RustClipSync-sender") { sendOnce(this) }
        val receiver = SyncWorker("RustClipSync-receiver") { receiveOnce(this) }
        val localWriter = Executors.newSingleThreadExecutor { task ->
            Thread(task, "RustClipSync-local-state").apply { isDaemon = true }
        }
        @Volatile var controller: SyncDirectionController? = null
        @Volatile var lease: DirectionControl? = null
        @Volatile var blocked = false
        private val closed = AtomicBoolean(false)

        fun close() {
            if (!closed.compareAndSet(false, true)) return
            sender.close()
            receiver.close()
            localWriter.shutdownNow()
            // A bounded control request may still own the controller lock.
            controller?.let { previous -> Thread({ previous.close() }, "RustClipSync-close").start() }
        }
    }

    private companion object {
        val BLOCKED_STATUS = setOf("re_pair", "storage_error", "protocol_unsupported", "logout_unconfirmed", "session_revoked")
        val PROTECTED_STATUS = BLOCKED_STATUS + setOf("conflict", "expired", "recovering")
        const val LEASE_REFRESH_MS = SyncDirectionController.LEASE_REFRESH_SECONDS * 1_000
        const val MARKER = "io.github.infinifar.rustclipsync.message"
        const val MAX_RETRY_MS = 7L * 24 * 60 * 60 * 1_000
        const val CLOCK_SKEW_MS = 5L * 60 * 1_000
    }
}
