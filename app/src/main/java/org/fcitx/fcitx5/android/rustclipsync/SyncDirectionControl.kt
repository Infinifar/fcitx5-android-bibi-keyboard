/* SPDX-License-Identifier: LGPL-2.1-or-later */
package org.fcitx.fcitx5.android.rustclipsync

import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONObject
import java.io.IOException
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

internal data class DirectionSnapshot(val sessionId: String?, val version: Long, val revoked: Boolean)
internal interface DirectionTransport : AutoCloseable {
    fun snapshot(session: StoredSession): DirectionSnapshot
    fun report(session: StoredSession, operation: DirectionOperation, replay: Boolean = false): DirectionControl
    override fun close() {}
}

/** WSS is control-only. Data continues over bounded HTTPS; fallback reuses the exact operation. */
internal class SyncDirectionTransport(private val http: SyncTransport, private val wsClient: OkHttpClient = DirectionSocket.client) : DirectionTransport {
    private var socket: DirectionSocket? = null
    override fun snapshot(session: StoredSession): DirectionSnapshot {
        val origin = session.origin(session.controlPending)
        val reply = http.request("GET", path(session), http.bearer(session), origin = origin)
        return readResponse(origin) {
            val json = reply.responseJson()
            require(json.getString("deviceId") == session.state.deviceId)
            require(json.has("sessionId") && json.has("direction"))
            val sid = if (json.isNull("sessionId")) null else json.getString("sessionId").also(SyncTransport::requireUuid)
            val version = json.controlInteger("version")
            val revoked = json.wireBoolean("revoked")
            val paused = json.wireBoolean("paused")
            val direction = if (json.isNull("direction")) null else SyncDirection.valueOf(json.getString("direction"))
            require((sid == null) == (version == 0L))
            require(!revoked || sid != null)
            require((sid != null && !revoked) == (direction != null))
            require(!paused || direction != null)
            DirectionSnapshot(sid, version, revoked)
        }
    }

    override fun report(session: StoredSession, operation: DirectionOperation, replay: Boolean): DirectionControl {
        SyncTransport.requireUuid(operation.sessionId)
        require(operation.version in 1..MAX_CONTROL_VERSION)
        val origin = session.origin(operation)
        if (replay) return fallBackToHttp(session, operation, origin)
        if (socket == null && !operation.connect) return httpReport(session, operation, origin)
        val body = operation.json().put("type", if (operation.revoke) "SyncDirectionRevoke" else "SyncDirectionUpdate")
        try {
            if (socket == null || operation.connect) {
                socket?.close()
                socket = DirectionSocket(http.base.resolve("api/ws").toString(), http.bearer(session), wsClient)
            }
            return readResponse(origin) {
                val reply = requireNotNull(socket).report(body.toString(), origin)
                validateAck(reply, session, operation)
            }
        } catch (failure: IOException) {
            if (Thread.currentThread().isInterrupted) throw failure
            if (failure is HttpFailure && failure.code !in
                setOf("SESSION_REVOKED", "PROTOCOL_UNSUPPORTED", "UNAUTHENTICATED", "DEVICE_MISMATCH")) throw failure
            return fallBackToHttp(session, operation, origin)
        }
    }

    private fun fallBackToHttp(session: StoredSession, operation: DirectionOperation, origin: RequestOrigin): DirectionControl {
        val previous = socket
        socket = null
        // The server can keep an HTTP lease even as an older socket for this session closes.
        try {
            return httpReport(session, operation, origin)
        } finally {
            previous?.close()
        }
    }

    private fun httpReport(session: StoredSession, operation: DirectionOperation, origin: RequestOrigin): DirectionControl {
        val data = operation.json().toString().toByteArray(Charsets.UTF_8)
        val reply = http.request(if (operation.revoke) "DELETE" else "PUT", path(session),
            http.bearer(session), data, "application/json", origin = origin)
        return readResponse(origin) { validateAck(reply.responseJson(), session, operation) }
    }

    private fun validateAck(reply: JSONObject, session: StoredSession, operation: DirectionOperation): DirectionControl {
        require(reply.getString("deviceId") == session.state.deviceId)
        require(reply.getString("sessionId") == operation.sessionId && reply.controlInteger("version") == operation.version)
        require(reply.wireBoolean("revoked") == operation.revoke)
        val serverTime = reply.controlInteger("serverTime")
        if (operation.revoke) require(reply.has("expiresAt") && reply.isNull("expiresAt"))
        else require(reply.controlInteger("expiresAt") >= serverTime)
        return DirectionControl(operation.sessionId, operation.version, operation.direction, operation.paused)
    }

    private fun path(s: StoredSession) = "api/devices/${s.state.deviceId}/sync-direction"
    override fun close() { socket?.close(); socket = null }
}

private fun JSONObject.controlInteger(name: String): Long = wireLong(name).also { require(it in 0..MAX_CONTROL_VERSION) }

private fun DirectionOperation.json(): JSONObject = JSONObject().put("sessionId", sessionId).put("version", version).apply {
    if (!revoke) put("direction", direction.name).put("paused", paused).put("connect", connect)
}

/** One bounded outstanding control request; no credentials in a URL or subprotocol. */
private class DirectionSocket(url: String, auth: String, client: OkHttpClient) : WebSocketListener(), AutoCloseable {
    private val opened = CountDownLatch(1)
    private val messages = LinkedBlockingQueue<String>(2)
    @Volatile private var failure: IOException? = null
    private val socket = client.newWebSocket(Request.Builder().url(url.replaceFirst("https:", "wss:"))
        .header("Authorization", auth).header("X-RCS-Protocol", PROTOCOL_VERSION).build(), this)
    override fun onOpen(webSocket: WebSocket, response: Response) {
        if (response.header("X-RCS-Protocol") != PROTOCOL_VERSION) failure = IOException("unrecognized control protocol")
        opened.countDown()
    }
    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
        failure = IOException("control channel unavailable")
        opened.countDown()
    }
    override fun onClosed(webSocket: WebSocket, code: Int, reason: String) { failure = IOException("control channel closed") }
    override fun onMessage(webSocket: WebSocket, text: String) {
        if (text.toByteArray(Charsets.UTF_8).size > 4096 || !messages.offer(text)) {
            failure = IOException("invalid control response"); webSocket.cancel()
        }
    }
    fun report(text: String, origin: RequestOrigin): JSONObject {
        try {
            if (!opened.await(5, TimeUnit.SECONDS)) throw IOException("control connection timeout")
            failure?.let { throw it }
            if (!socket.send(text)) throw IOException("control send failed")
            val reply = messages.poll(5, TimeUnit.SECONDS) ?: throw (failure ?: IOException("control ACK timeout"))
            val j = JSONObject(reply)
            if (j.getString("type") == "SyncDirectionError") {
                val code = j.getString("code")
                throw HttpFailure(when (code) { "UNAUTHENTICATED" -> 401; "DEVICE_MISMATCH", "DIRECTION_FORBIDDEN" -> 403;
                    "RATE_LIMITED" -> 429; "PROTOCOL_UNSUPPORTED" -> 426; "INVALID_DIRECTION" -> 400; else -> 409 }, code, origin)
            }
            require(j.getString("type") == "SyncDirectionAck")
            return j
        } catch (_: InterruptedException) { Thread.currentThread().interrupt(); throw IOException("control request interrupted") }
    }
    override fun close() { socket.cancel() }
    companion object {
        val client = OkHttpClient.Builder().followRedirects(false).followSslRedirects(false)
            .connectTimeout(5, TimeUnit.SECONDS).pingInterval(20, TimeUnit.SECONDS).build()
    }
}

internal enum class SyncFailureAction {
    Obsolete, Retry, Reconnect, UploadConflict, PairingRequired, Revoked, ProtocolMismatch, StorageError
}

internal class PendingUploadConflict(val failure: HttpFailure) : Exception(failure)

/** Serialize control across runtime and settings, retaining the accepted lease during uncertain requests. */
internal class SyncDirectionController(
    private val load: () -> StoredSession?,
    private val update: ((StoredSession) -> StoredSession) -> StoredSession,
    private val remote: DirectionTransport,
) : AutoCloseable {
    private var connectedSession: String? = null
    private var lastReport: Long? = null
    private var replaceSession = false

    fun ensure(direction: SyncDirection, paused: Boolean,
               publish: (StoredSession) -> StoredSession = { it }, active: () -> Boolean): StoredSession = synchronized(lock) {
        publish(ensureLocked(direction, paused, active, allowLogout = false))
    }

    private fun ensureLocked(direction: SyncDirection, paused: Boolean, active: () -> Boolean, allowLogout: Boolean): StoredSession {
        var readAuthority = false
        repeat(3) {
            check(active()) { "superseded run" }
            var session = requireNotNull(load())
            check(session.paired && (allowLogout || !session.logoutPending)) { "logout awaiting confirmation" }
            val accepted = session.control
            val pending = session.controlPending?.takeUnless { it.revoke }
            if (!readAuthority && pending == null && accepted != null && connectedSession == accepted.sessionId &&
                accepted.direction == direction && accepted.paused == paused && lastReport?.let {
                    System.nanoTime() - it < TimeUnit.SECONDS.toNanos(LEASE_REFRESH_SECONDS)
                } == true) return session

            val replay = if (readAuthority) null else pending?.takeIf { it.direction == direction && it.paused == paused }
            val operation = replay ?: nextOperation(session, pending, direction, paused, readAuthority, allowLogout)
            if (replay == null) {
                session = update { current ->
                    check(active() && session.samePair(current) && current.controlPending == pending &&
                        (allowLogout || !current.logoutPending))
                    current.copy(controlPending = operation)
                }
            }
            try {
                check(active()) { "superseded run" }
                val acknowledged = remote.report(session, operation, replay = replay != null)
                val ready = update { current ->
                    check(active() && session.samePair(current) && current.controlPending == operation &&
                        (allowLogout || !current.logoutPending))
                    current.copy(direction = operation.direction, enabled = !operation.paused, control = acknowledged,
                        controlPending = null, state = if (operation.direction.sends) current.state else current.state.localCleared())
                }
                connectedSession = acknowledged.sessionId
                lastReport = System.nanoTime()
                replaceSession = false
                return ready
            } catch (failure: HttpFailure) {
                if (failure.code != "VERSION_STALE") throw failure
                // A different report may have committed while its ACK was in flight.
                readAuthority = true
            }
        }
        throw TransportFailure("Direction state changed", load()?.let { it.origin(it.controlPending) })
    }

    private fun nextOperation(session: StoredSession, pending: DirectionOperation?, direction: SyncDirection,
                              paused: Boolean, readAuthority: Boolean, allowLogout: Boolean): DirectionOperation {
        val accepted = session.control
        if (!readAuthority && pending == null && !replaceSession && accepted != null && connectedSession == accepted.sessionId) {
            check(accepted.version < MAX_CONTROL_VERSION)
            return DirectionOperation(accepted.sessionId, accepted.version + 1, direction, paused, false)
        }

        val authority = remote.snapshot(session)
        val knownSession = authority.sessionId != null &&
            (authority.sessionId == accepted?.sessionId || authority.sessionId == pending?.sessionId)
        val replaced = accepted != null && (!knownSession || authority.version < accepted.version)
        if (!allowLogout && (replaced || (knownSession && authority.revoked)))
            throw HttpFailure(409, "SESSION_REVOKED", session.origin(pending))

        check(authority.version < MAX_CONTROL_VERSION)
        val reusable = knownSession && !authority.revoked && !replaceSession
        val sid = if (reusable) requireNotNull(authority.sessionId) else UUID.randomUUID().toString()
        return DirectionOperation(sid, authority.version + 1, direction, paused, !reusable)
    }

    /** Apply results under the controller lock so an old request cannot affect a newer lease. */
    fun handleFailure(failure: Exception, active: () -> Boolean, publish: (SyncFailureAction) -> Unit = {}): SyncFailureAction = synchronized(lock) {
        if (!active()) return SyncFailureAction.Obsolete
        val transport = if (failure is PendingUploadConflict) failure.failure else failure as? TransportFailure
        val origin = transport?.origin ?: (failure as? RecoveryPairingRequired)?.origin
        if (origin != null && load()?.let { origin.matches(it, transport is HttpFailure && transport.code == "DIRECTION_FORBIDDEN") } != true)
            return SyncFailureAction.Obsolete

        val action = when {
            failure is RecoveryPairingRequired -> SyncFailureAction.PairingRequired
            failure is PendingUploadConflict -> SyncFailureAction.UploadConflict
            transport is HttpFailure && transport.isProtocolMismatch -> SyncFailureAction.ProtocolMismatch
            transport is HttpFailure && transport.status == 401 && transport.code == "UNAUTHENTICATED" ->
                SyncFailureAction.PairingRequired
            transport is HttpFailure && transport.status == 403 && transport.code == "DEVICE_MISMATCH" ->
                SyncFailureAction.PairingRequired
            transport is HttpFailure && transport.status == 409 && transport.code == "SESSION_REVOKED" ->
                SyncFailureAction.Revoked
            transport is HttpFailure && transport.status == 409 && transport.code == "SESSION_OFFLINE" -> {
                replaceSession = true
                lastReport = null
                SyncFailureAction.Reconnect
            }
            transport is HttpFailure && transport.status == 403 && transport.code == "DIRECTION_FORBIDDEN" -> {
                lastReport = null
                SyncFailureAction.Reconnect
            }
            failure is IOException -> SyncFailureAction.Retry
            else -> SyncFailureAction.StorageError
        }
        if (!active()) return SyncFailureAction.Obsolete
        publish(action)
        action
    }

    /** A fresh paused CAS fences any older uncertain report before logout revokes it. */
    fun revoke(): Unit = synchronized(lock) {
        var session = update { it.copy(logoutPending = true, enabled = false, state = it.state.localCleared()) }
        var operation = session.controlPending?.takeIf { it.revoke }
        val resumedLogout = operation != null
        if (operation == null) {
            replaceSession = true
            lastReport = null
            session = ensureLocked(session.direction, true, { true }, allowLogout = true)
            val accepted = requireNotNull(session.control)
            check(accepted.version < MAX_CONTROL_VERSION)
            operation = DirectionOperation(accepted.sessionId, accepted.version + 1, session.direction, true, false, true)
            session = update { it.copy(controlPending = operation) }
        }
        remote.report(session, requireNotNull(operation), replay = resumedLogout)
        update { current -> check(current.controlPending == operation); current.copy(control = null, controlPending = null) }
        connectedSession = null
        remote.close()
    }

    override fun close() = synchronized(lock) { remote.close(); connectedSession = null }

    companion object {
        const val LEASE_REFRESH_SECONDS = 20L
        private val lock = Any()
    }
}
