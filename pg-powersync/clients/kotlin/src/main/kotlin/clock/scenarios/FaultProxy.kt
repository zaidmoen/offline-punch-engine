package clock.scenarios

import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.concurrent.thread

/**
 * Test harness only: an in-process TCP forwarder that simulates a device losing its network. When [online] is false,
 * every open connection is reset and new connections are closed immediately, so the PowerSync SDK and the HTTP client
 * see real socket failures (not mocked exceptions). Each simulated device gets its own proxies.
 */
class FaultProxy(private val targetHost: String, private val targetPort: Int) : AutoCloseable {
    private val server = ServerSocket().apply { bind(InetSocketAddress("127.0.0.1", 0)) }
    private val sockets = CopyOnWriteArrayList<Socket>()
    @Volatile var online = true
        set(value) { field = value; if (!value) dropAll() }
    val url get() = "http://127.0.0.1:${server.localPort}"

    init {
        thread(isDaemon = true, name = "proxy-$targetPort") {
            while (!server.isClosed) {
                val client = try { server.accept() } catch (_: IOException) { break }
                if (!online) { client.close(); continue }
                try {
                    val upstream = Socket(targetHost, targetPort)
                    sockets += client; sockets += upstream
                    pipe(client, upstream); pipe(upstream, client)
                } catch (_: IOException) { client.close() }
            }
        }
    }

    private fun pipe(from: Socket, to: Socket) = thread(isDaemon = true) {
        try { from.getInputStream().copyTo(to.getOutputStream()) } catch (_: IOException) {}
        finally { runCatching { from.close() }; runCatching { to.close() }; sockets -= from; sockets -= to }
    }

    private fun dropAll() = sockets.forEach { runCatching { it.setSoLinger(true, 0); it.close() } }

    override fun close() { online = false; server.close() }

    companion object {
        fun to(url: String): FaultProxy {
            val u = java.net.URI(url)
            return FaultProxy(u.host, if (u.port > 0) u.port else 80)
        }
    }
}
