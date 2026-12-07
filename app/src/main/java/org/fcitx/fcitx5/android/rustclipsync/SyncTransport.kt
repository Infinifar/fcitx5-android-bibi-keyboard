/* SPDX-License-Identifier: LGPL-2.1-or-later */
package org.fcitx.fcitx5.android.rustclipsync

import android.util.Base64
import org.json.JSONException
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.net.URL
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.util.UUID

internal data class RequestOrigin(
    val deviceId: String,
    val epoch: String,
    val control: DirectionControl?,
    val operation: DirectionOperation? = null,
) {
    fun matches(current: StoredSession, checkVersion: Boolean = false): Boolean {
        if (current.state.deviceId != deviceId || current.state.epoch != epoch || !current.paired || current.logoutPending)
            return false
        if (operation != null) return operation == current.controlPending
        if (control?.sessionId != current.control?.sessionId) return false
        if (current.controlPending?.connect == true && current.controlPending.sessionId != control?.sessionId) return false
        return !checkVersion || control?.version == current.control?.version
    }
}

internal fun StoredSession.origin(operation: DirectionOperation? = null) =
    RequestOrigin(state.deviceId, state.epoch, control, operation)

internal open class TransportFailure(message: String, val origin: RequestOrigin?, cause: Throwable? = null) :
    IOException(message, cause)

internal class HttpFailure(
    val status: Int,
    val code: String? = null,
    origin: RequestOrigin? = null,
    val fromProtocol: Boolean = false,
) :
    TransportFailure("HTTP $status", origin) {
    val isProtocolMismatch get() = status == 426 && code == "PROTOCOL_UNSUPPORTED"
}

internal class MalformedResponse(origin: RequestOrigin?, cause: Throwable? = null) :
    TransportFailure("Invalid RustClipSync response", origin, cause)

internal inline fun <T> readResponse(origin: RequestOrigin?, parse: () -> T): T = try {
    parse()
} catch (e: JSONException) {
    throw MalformedResponse(origin, e)
} catch (e: IllegalArgumentException) {
    throw MalformedResponse(origin, e)
} catch (e: CharacterCodingException) {
    throw MalformedResponse(origin, e)
}

internal fun ByteArray?.responseJson(): JSONObject =
    JSONObject(Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(requireNotNull(this))).toString())

internal fun JSONObject.wireLong(name: String): Long {
    val value = get(name)
    require(value is Long || value is Int)
    return (value as Number).toLong()
}

internal fun JSONObject.wireBoolean(name: String): Boolean = get(name).let {
    require(it is Boolean)
    it
}

internal data class ServerState(
    val epoch: String,
    val revision: Long,
    val ackRevision: Long,
    val message: RemoteMessage?,
    val size: Long?,
)

/** HTTPS only, no redirects, bounded bodies, and no credentials in URLs or logs. */
internal class SyncTransport(serverUrl: String) {
    internal val base: URI

    init {
        require(serverUrl.length <= 2048)
        val url = URI(serverUrl)
        require(url.scheme.equals("https", true) && !url.host.isNullOrEmpty())
        require(url.rawUserInfo == null && url.rawQuery == null && url.rawFragment == null)
        require(url.port == -1 || url.port in 1..65535)
        require(url.rawPath == null || !url.rawPath.contains(".."))
        base = URI(url.scheme, null, url.host, url.port,
            (url.path ?: "").trimEnd('/') + "/", null, null)
    }

    fun register(deviceId: String, token: String, user: String, password: String): Pair<String, Long> {
        require(user.isNotEmpty() && !user.contains(':') && !user.contains('\n') && !user.contains('\r'))
        val auth = "Basic " + Base64.encodeToString("$user:$password".toByteArray(Charsets.UTF_8), Base64.NO_WRAP)
        val body = JSONObject().put("deviceId", deviceId).put("deviceToken", token).toString().toByteArray(Charsets.UTF_8)
        val response = request("POST", "api/devices", auth, body, "application/json")
        return readResponse(null) {
            val json = response.responseJson()
            val epoch = json.getString("epoch").also(::requireUuid)
            val ack = json.wireLong("ackRevision")
            val current = json.wireLong("currentRevision")
            require(ack in 0..current)
            epoch to ack
        }
    }

    fun state(session: StoredSession): ServerState {
        val origin = session.origin()
        val bytes = request("GET", "api/state", bearer(session), headers = sessionHeaders(session), origin = origin)
        return readResponse(origin) { parseState(bytes.responseJson()) }
    }

    fun waitForChanges(session: StoredSession): ServerState? {
        val s = session.state
        val origin = session.origin()
        requireUuid(s.epoch)
        val bytes = request("GET", "api/changes?epoch=${s.epoch}&after=${session.observedRevision}", bearer(session),
            headers = sessionHeaders(session), timeoutMs = 30_000, origin = origin)
        return bytes?.let { readResponse(origin) { parseState(it.responseJson()) } }
    }

    fun content(session: StoredSession, message: RemoteMessage): String {
        val origin = session.origin()
        requireUuid(message.id)
        val bytes = request("GET", "api/messages/${message.id}/content", bearer(session),
            headers = sessionHeaders(session), limit = SyncStore.MAX_TEXT_BYTES, origin = origin)
        return readResponse(origin) {
            Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(requireNotNull(bytes))).toString()
        }
    }

    fun send(session: StoredSession, outbox: Outbox): Long {
        val origin = session.origin()
        requireUuid(outbox.copy.id)
        val bytes = outbox.copy.text.toByteArray(Charsets.UTF_8)
        require(bytes.size <= SyncStore.MAX_TEXT_BYTES)
        val response = request("PUT", "api/messages/${outbox.copy.id}", bearer(session), bytes,
            "text/plain; charset=utf-8", headers = mapOf("X-RCS-Epoch" to session.state.epoch,
                "X-RCS-Base-Revision" to outbox.baseRevision.toString(),
                "X-RCS-Sensitive" to if (outbox.copy.sensitive) "1" else "0") + sessionHeaders(session), origin = origin)
        return readResponse(origin) {
            val reply = response.responseJson()
            require(reply.getString("epoch") == session.state.epoch && reply.getString("messageId") == outbox.copy.id)
            reply.wireLong("revision").also { require(it > outbox.baseRevision) }
        }
    }

    /** Returns null when cancelled, or the revision if the request had already committed. */
    fun cancel(session: StoredSession, outbox: Outbox): Long? {
        val origin = session.origin()
        requireUuid(outbox.copy.id)
        val bytes = request("DELETE", "api/messages/${outbox.copy.id}", bearer(session),
            headers = mapOf("X-RCS-Epoch" to session.state.epoch), origin = origin)
        return readResponse(origin) {
            val reply = bytes.responseJson()
            when (reply.getString("state")) {
                "cancelled" -> null
                "committed" -> reply.wireLong("revision").also { require(it > outbox.baseRevision) }
                else -> throw MalformedResponse(origin)
            }
        }
    }

    fun acknowledge(session: StoredSession, ack: Ack) {
        val origin = session.origin()
        val body = JSONObject().put("epoch", session.state.epoch).put("revision", ack.revision)
            .put("messageId", ack.id).put("result", ack.result).toString().toByteArray(Charsets.UTF_8)
        val bytes = request("POST", "api/ack", bearer(session), body, "application/json",
            headers = sessionHeaders(session), origin = origin)
        readResponse(origin) { require(bytes.responseJson().wireLong("ackRevision") >= ack.revision) }
    }

    internal fun bearer(session: StoredSession) = "Bearer ${session.state.deviceId}:${session.token}"

    internal fun parseState(j: JSONObject): ServerState {
        val epoch = j.getString("epoch").also(::requireUuid)
        val revision = j.wireLong("revision")
        val ack = j.wireLong("ackRevision")
        require(revision >= 0 && ack in 0..revision)
        require(j.has("messageId") && j.has("sourceDeviceId") && j.has("deliveryRevision") &&
            j.has("sensitive") && j.has("size"))
        val message = if (j.isNull("messageId")) null else {
            val id = j.getString("messageId").also(::requireUuid)
            val source = j.getString("sourceDeviceId").also(::requireUuid)
            require(!j.isNull("sensitive"))
            RemoteMessage(id, j.wireLong("deliveryRevision").also { require(it in 1..revision) }, source, j.wireBoolean("sensitive"))
        }
        if (message == null) require(j.isNull("sensitive") && j.isNull("deliveryRevision") && j.isNull("sourceDeviceId") && j.isNull("size"))
        val size = if (j.isNull("size")) null else j.wireLong("size")
        if (message != null) require(size != null && size in 0..SyncStore.MAX_TEXT_BYTES.toLong())
        return ServerState(epoch, revision, ack, message, size)
    }

    internal fun request(method: String, path: String, auth: String, body: ByteArray? = null,
                        contentType: String? = null, headers: Map<String, String> = emptyMap(),
                        timeoutMs: Int = 10_000, limit: Int = 16 * 1024, origin: RequestOrigin? = null): ByteArray? {
        try {
            return execute(method, path, auth, body, contentType, headers, timeoutMs, limit, origin)
        } catch (failure: TransportFailure) {
            throw failure
        } catch (failure: IOException) {
            throw TransportFailure("RustClipSync request failed", origin, failure)
        }
    }

    private fun execute(method: String, path: String, auth: String, body: ByteArray?,
                        contentType: String?, headers: Map<String, String>,
                        timeoutMs: Int, limit: Int, origin: RequestOrigin?): ByteArray? {
        val target: URL = base.resolve(path).toURL()
        check(target.protocol.equals("https", true) && target.host.equals(base.host, true) && target.port == base.port)
        val connection = target.openConnection() as HttpURLConnection
        try {
            connection.instanceFollowRedirects = false
            connection.useCaches = false
            connection.connectTimeout = 10_000
            connection.readTimeout = timeoutMs
            connection.requestMethod = method
            connection.setRequestProperty("Authorization", auth)
            connection.setRequestProperty("X-RCS-Protocol", PROTOCOL_VERSION)
            connection.setRequestProperty("Cache-Control", "no-store")
            headers.forEach { (key, value) -> connection.setRequestProperty(key, value) }
            if (body != null) {
                connection.doOutput = true
                connection.setRequestProperty("Content-Type", contentType)
                connection.setFixedLengthStreamingMode(body.size)
                connection.outputStream.use { it.write(body) }
            }
            val status = connection.responseCode
            val protocol = connection.getHeaderField("X-RCS-Protocol")
            if (protocol != PROTOCOL_VERSION && protocol?.toIntOrNull()?.let { it > 0 } == true)
                throw HttpFailure(426, "PROTOCOL_UNSUPPORTED", origin)
            if (status !in 200..299) {
                val code = runCatching { connection.errorStream?.use { it.readBytesBounded(4096) }.responseJson()
                    .optString("code", "").takeIf(String::isNotEmpty) }.getOrNull()
                val confirmed = code.takeIf { protocol == PROTOCOL_VERSION ||
                    (status == 426 && it == "PROTOCOL_UNSUPPORTED") }
                throw HttpFailure(status, confirmed, origin, fromProtocol = protocol == PROTOCOL_VERSION)
            }
            if (protocol != PROTOCOL_VERSION) throw MalformedResponse(origin)
            if (status == 204) return null
            if (connection.contentLength > limit) throw MalformedResponse(origin)
            return connection.inputStream.use { it.readBytesBounded(limit) }
        } finally {
            connection.disconnect()
        }
    }

    private fun sessionHeaders(session: StoredSession): Map<String, String> =
        mapOf("X-RCS-Sync-Session" to requireNotNull(session.control).sessionId)

    private fun java.io.InputStream.readBytesBounded(limit: Int): ByteArray {
        val output = ByteArrayOutputStream()
        val buffer = ByteArray(1024)
        while (true) {
            val n = read(buffer)
            if (n < 0) return output.toByteArray()
            if (output.size() + n > limit) throw IOException("response too large")
            output.write(buffer, 0, n)
        }
    }

    companion object {
        fun requireUuid(value: String) {
            val uuid = UUID.fromString(value)
            require(uuid.version() == 4 && uuid.toString() == value)
        }
    }
}
