package clock.client

/**
 * R15: one upload attempt in which EVERY credential that is transmitted has passed the gate first.
 *
 *   initial / proactively refreshed credential -> gate -> transmit
 *   HTTP 401                                   -> forced refresh -> gate the NEW credential -> transmit once more
 *
 * The gate always receives the same [Tokens] object whose access token is then sent, so a credential replaced
 * concurrently (refresh or enrollment on another thread) or a forced refresh that lands in another tenant can never
 * be transmitted unchecked. Server-side authorization is unchanged; this only stops the client from sending.
 * Pure (all effects injected), so it is unit-tested without a stack.
 */
internal class GatedSender<R>(
    private val credentials: suspend (forceRefresh: Boolean) -> Tokens,
    private val gate: suspend (Tokens) -> Unit,
    private val transmit: suspend (accessToken: String) -> R,
) {
    suspend fun send(): R {
        val first = credentials(false)
        gate(first)
        return try {
            transmit(first.accessToken)
        } catch (e: ApiException) {
            if (e.status != 401) throw e            // 5xx / 503: the SDK retries the batch later
            val refreshed = credentials(true)       // expired/rotated token, or a new scope
            gate(refreshed)                         // may throw TenantTransitionIncomplete: nothing is sent
            transmit(refreshed.accessToken)
        }
    }
}
