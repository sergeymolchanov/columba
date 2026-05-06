package network.columba.app.reticulum.protocol

import android.util.Log
import network.reticulum.interfaces.Interface

/**
 * Native stub interface for HttpPacket.
 *
 * This mirrors the lifecycle of regular Reticulum interfaces (start, register,
 * processOutgoing, detach) but intentionally performs no network I/O yet.
 */
internal class HttpPacketInterface(
    name: String,
    private val url: String,
) : Interface(name) {
    companion object {
        private const val TAG = "HttpPacketInterface"
    }

    override fun start() {
        setOnline(true)
        Log.i(TAG, "Started stub interface '$name' url=$url")
    }

    override fun processOutgoing(data: ByteArray) {
        if (detached.get()) {
            Log.w(TAG, "Dropping outbound packet on detached interface '$name'")
            return
        }

        txBytes.addAndGet(data.size.toLong())
        Log.i(TAG, "Stub outbound packet: ${data.size} bytes via '$name' url=$url")
    }

    override fun detach() {
        if (detached.compareAndSet(false, true)) {
            setOnline(false)
            Log.i(TAG, "Detached stub interface '$name'")
        }
        super.detach()
    }
}
