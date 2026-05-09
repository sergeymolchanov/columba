package network.columba.app.reticulum.protocol

import android.util.Base64
import android.util.Log
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import network.reticulum.interfaces.Interface
import network.reticulum.interfaces.InterfaceAdapter
import network.reticulum.transport.Transport
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response

/**
 * HTTP packet bridge: POST outbound packets, GET inbound stream.
 *
 * Outbound: POST [url], header `X-Client-Id`, body = Base64(NO_WRAP) of raw packet bytes.
 * Inbound: GET same URL with `X-Client-Id` and `X-Client-Offset` (0 on first request);
 * next offset is taken from the response header `X-Client-Offset` when present.
 * Response body: one or more Base64 lines separated by newline.
 */
internal class HttpPacketInterface(
    name: String,
    private val url: String,
) : Interface(name) {
    companion object {
        private const val TAG = "HttpPacketInterface"
        private const val HEADER_CLIENT_ID = "X-Client-Id"
        private const val HEADER_OFFSET = "X-Client-Offset"
        private const val POLL_INTERVAL_MS = 1_000L
        private val BODY_MEDIA = "text/plain; charset=utf-8".toMediaType()
    }

    /** UUID string, assigned in [start]. */
    lateinit var clientId: String
        private set

    private val inboundOffset = AtomicLong(0L)

    private val httpClient =
        OkHttpClient
            .Builder()
            .connectTimeout(30, TimeUnit.SECONDS)
            .readTimeout(60, TimeUnit.SECONDS)
            .writeTimeout(60, TimeUnit.SECONDS)
            .build()

    private val ioScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var pollJob: Job? = null

    override fun start() {
        clientId = UUID.randomUUID().toString()
        inboundOffset.set(0L)
        setOnline(true)
        Log.i(TAG, "Started interface '$name' url=$url clientId=$clientId")
        pollJob =
            ioScope.launch {
                while (isActive && !detached.get()) {
                    try {
                        pullInboundOnce()
                    } catch (e: Exception) {
                        if (!detached.get()) {
                            Log.w(TAG, "Inbound poll failed for '$name': ${e.message}")
                        }
                    }
                    delay(POLL_INTERVAL_MS)
                }
            }
    }

    private fun pullInboundOnce() {
        if (detached.get()) return

        val request =
            Request
                .Builder()
                .url(url)
                .get()
                .header(HEADER_CLIENT_ID, clientId)
                .header(HEADER_OFFSET, inboundOffset.get().toString())
                .build()

        httpClient.newCall(request).execute().use { response ->
            applyOffsetFromHeaders(response)
            if (!response.isSuccessful) {
                Log.w(TAG, "GET '$name' HTTP ${response.code}")
                return
            }

            val body = response.body?.string().orEmpty().trim()
            if (body.isEmpty()) return

            val ifaceRef = InterfaceAdapter.getOrCreate(this)
            for (line in body.lineSequence()) {
                val trimmed = line.trim()
                if (trimmed.isEmpty()) continue
                try {
                    val decoded = Base64.decode(trimmed, Base64.NO_WRAP)
                    if (decoded.isEmpty()) continue
                    rxBytes.addAndGet(decoded.size.toLong())
                    Transport.inbound(decoded, ifaceRef)
                } catch (e: Exception) {
                    Log.w(TAG, "Failed to decode inbound line for '$name': ${e.message}")
                }
            }
        }
    }

    private fun applyOffsetFromHeaders(response: Response) {
        val headerVal = response.header(HEADER_OFFSET) ?: return
        val parsed =
            headerVal.toLongOrNull() ?: run {
                Log.w(TAG, "Invalid $HEADER_OFFSET header: $headerVal")
                return
            }
        inboundOffset.set(parsed)
    }

    override fun processOutgoing(data: ByteArray) {
        if (detached.get()) {
            Log.w(TAG, "Dropping outbound packet on detached interface '$name'")
            return
        }

        ioScope.launch {
            try {
                postPacket(data)
            } catch (e: Exception) {
                if (!detached.get()) {
                    Log.w(TAG, "POST failed for '$name': ${e.message}")
                }
            }
        }
    }

    private suspend fun postPacket(data: ByteArray) =
        withContext(Dispatchers.IO) {
            if (detached.get()) return@withContext

            val encoded = Base64.encodeToString(data, Base64.NO_WRAP)
            val body = encoded.toRequestBody(BODY_MEDIA)
            val request =
                Request
                    .Builder()
                    .url(url)
                    .post(body)
                    .header(HEADER_CLIENT_ID, clientId)
                    .build()

            httpClient.newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    Log.w(TAG, "POST '$name' HTTP ${response.code}")
                    return@withContext
                }
                txBytes.addAndGet(data.size.toLong())
            }
        }

    override fun detach() {
        if (detached.compareAndSet(false, true)) {
            pollJob?.cancel()
            pollJob = null
            ioScope.cancel()
            httpClient.dispatcher.cancelAll()
            setOnline(false)
            Log.i(TAG, "Detached interface '$name'")
        }
        super.detach()
    }
}
