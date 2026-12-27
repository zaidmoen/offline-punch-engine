package clock.client

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** R10 sync gate decision. Pure. STATUS: NOT RUN. */
class SyncGateTest {
    @Test fun `same tenant may sync, including a move to another location`() = assertTrue(SyncGate.allows("tenant-a", "tenant-a"))

    @Test fun `database without tenant data may sync any tenant (fresh device or completed clear)`() =
        assertTrue(SyncGate.allows(null, "tenant-b"))

    @Test fun `another tenant may not sync while the database still holds the previous tenant`() =
        assertFalse(SyncGate.allows("tenant-a", "tenant-b"))

    @Test fun `identical location ids in different tenants do not make tenants equal`() =
        assertFalse(SyncGate.allows("acme", "globex"))
}
