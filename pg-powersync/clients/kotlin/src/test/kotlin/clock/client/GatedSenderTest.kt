package clock.client

import kotlinx.coroutines.runBlocking
import org.json.JSONObject
import java.util.Base64
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame

/** R15: every transmitted credential passed the gate itself. Pure fakes, no stack. STATUS: NOT RUN. */
class GatedSenderTest {
    private fun token(tenant: String, location: String, sub: String = "dev_1"): Tokens {
        val payload = JSONObject().put("tenant_id", tenant).put("location_id", location).put("sub", sub).put("exp", 4_102_444_800L)
        val b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(payload.toString().toByteArray())
        return Tokens("h.$b64.s-$tenant-$location", "sid.$tenant-$location")
    }

    /** Gate as the connector applies it for a database that holds tenant-a data. */
    private val gated = mutableListOf<Tokens>()
    private val gate: suspend (Tokens) -> Unit = { t ->
        gated += t
        if (!SyncGate.allows("tenant-a", t.scope.tenantId)) throw TenantTransitionIncomplete("tenant-a", t.scope.tenantId)
    }
    private val sent = mutableListOf<String>()

    private fun sender(first: Tokens, refreshed: Tokens? = null, failFirstWith: Int? = null) = GatedSender(
        credentials = { force -> if (force) refreshed!! else first },
        gate = gate,
        transmit = { access -> sent += access; if (sent.size == 1 && failFirstWith != null) throw ApiException(failFirstWith, "x"); "ok" },
    )

    @Test fun `initial upload gates and sends the same credential`() = runBlocking {
        val a = token("tenant-a", "loc-a1")
        assertEquals("ok", sender(a).send())
        assertSame(a, gated.single()); assertEquals(listOf(a.accessToken), sent)
    }

    @Test fun `forced refresh into another tenant after 401 is never transmitted`() = runBlocking {
        val a = token("tenant-a", "loc-a1"); val b = token("tenant-b", "loc-b1")
        assertFailsWith<TenantTransitionIncomplete> { sender(a, refreshed = b, failFirstWith = 401).send() }
        assertEquals(listOf(a.accessToken), sent, "only the gated tenant-a token was sent")
        assertEquals(listOf(a, b), gated, "the refreshed credential itself was gated")
    }

    @Test fun `forced refresh to another location of the same tenant is gated and sent`() = runBlocking {
        val a1 = token("tenant-a", "loc-a1"); val a2 = token("tenant-a", "loc-a2")
        assertEquals("ok", sender(a1, refreshed = a2, failFirstWith = 401).send())
        assertEquals(listOf(a1.accessToken, a2.accessToken), sent)   // server judges queued ops by capture scope
    }

    @Test fun `a credential replaced concurrently after gating is not what gets sent`() = runBlocking {
        val a = token("tenant-a", "loc-a1"); val b = token("tenant-b", "loc-b1")
        var store = a                                                  // shared token store
        GatedSender(
            credentials = { store },
            gate = { t -> gate(t); store = b },                        // another thread swaps the store right after
            transmit = { access -> sent += access; "ok" },
        ).send()
        assertEquals(listOf(a.accessToken), sent, "the gated object, not the replaced store, was transmitted")
    }

    @Test fun `a tenant change already present on the first credential sends nothing`() = runBlocking {
        assertFailsWith<TenantTransitionIncomplete> { sender(token("tenant-b", "loc-b1")).send() }
        assertEquals(emptyList(), sent)
    }

    @Test fun `non-401 errors do not trigger a refresh`() = runBlocking {
        val a = token("tenant-a", "loc-a1")
        assertFailsWith<ApiException> { sender(a, refreshed = null, failFirstWith = 503).send() }
        assertEquals(1, gated.size); assertEquals(1, sent.size)
    }
}
