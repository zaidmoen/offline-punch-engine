package clock.client

import java.io.File
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * R16 (explicit persistence errors) and R17 (original code required, never stored). STATUS: NOT RUN.
 * AuthClient points at an unreachable address: if anything were transmitted the failure would be a connection
 * error, so a journal/mismatch exception proves the request was refused BEFORE sending.
 */
class EnrollmentJournalTest {
    private val dir: File = Files.createTempDirectory("journal").toFile()
    private val code = "Xq3f9-synthetic-enrollment-code"
    private fun auth(journal: EnrollmentJournal) =
        AuthClient(BackendApi("http://127.0.0.1:9", timeoutMs = 500), FileTokenStore(File(dir, "tokens.json")), journal)

    @Test fun `missing journal means no pending attempt`() = assertNull(FileEnrollmentJournal(File(dir, "none.json")).pending())

    @Test fun `entry round-trips with a fingerprint and never contains the code`() {
        val f = File(dir, "j.json")
        FileEnrollmentJournal(f).begin("rid-1", enrollmentCodeFingerprint("rid-1", code))
        assertEquals(PendingEnrollment("rid-1", enrollmentCodeFingerprint("rid-1", code)), FileEnrollmentJournal(f).pending())
        assertFalse(f.readText().contains(code))
        assertFalse(File(dir, "j.json.tmp").exists(), "no temporary file left behind")
    }

    @Test fun `corrupted journal is reported, not treated as absent`() {
        val f = File(dir, "bad.json").apply { writeText("{not json") }
        assertEquals(JournalProblem.CORRUPTED, assertFailsWith<EnrollmentJournalException> { FileEnrollmentJournal(f).pending() }.kind)
        File(dir, "noid.json").writeText("""{"code_fingerprint":"x"}""")
        assertEquals(JournalProblem.CORRUPTED, assertFailsWith<EnrollmentJournalException> { FileEnrollmentJournal(File(dir, "noid.json")).pending() }.kind)
    }

    @Test fun `unreadable journal is reported`() {
        val f = File(dir, "isdir.json").apply { mkdirs() }
        assertEquals(JournalProblem.UNREADABLE, assertFailsWith<EnrollmentJournalException> { FileEnrollmentJournal(f).pending() }.kind)
    }

    @Test fun `failed durable write is reported`() {
        val f = File(dir, "missing-parent/j.json")
        assertEquals(JournalProblem.WRITE_FAILED, assertFailsWith<EnrollmentJournalException> { FileEnrollmentJournal(f).begin("r", "fp") }.kind)
    }

    @Test fun `failed cleanup is reported`() {
        val f = File(dir, "nonempty.json").apply { mkdirs(); File(this, "child").writeText("x") }
        assertEquals(JournalProblem.CLEANUP_FAILED, assertFailsWith<EnrollmentJournalException> { FileEnrollmentJournal(f).clear() }.kind)
    }

    @Test fun `enrollment is not transmitted when the id cannot be made durable`() {
        val e = assertFailsWith<EnrollmentJournalException> { auth(FileEnrollmentJournal(File(dir, "missing-parent/j.json"))).enroll(code, "kiosk") }
        assertEquals(JournalProblem.WRITE_FAILED, e.kind)
    }

    @Test fun `enrollment is not transmitted over a corrupted journal`() {
        val f = File(dir, "bad2.json").apply { writeText("[]") }
        assertEquals(JournalProblem.CORRUPTED, assertFailsWith<EnrollmentJournalException> { auth(FileEnrollmentJournal(f)).enroll(code, "kiosk") }.kind)
    }

    @Test fun `a pending attempt cannot be retried with another code`() {
        val f = File(dir, "pending.json")
        FileEnrollmentJournal(f).begin("rid-2", enrollmentCodeFingerprint("rid-2", code))
        val a = auth(FileEnrollmentJournal(f))
        assertTrue(a.hasPendingEnrollment())
        assertFailsWith<EnrollmentCodeMismatch> { a.enroll("another-code-issued-later", "kiosk") }
        assertEquals("rid-2", FileEnrollmentJournal(f).pendingRequestId(), "pending attempt untouched")
        a.abandonPendingEnrollment()
        assertFalse(a.hasPendingEnrollment())
    }

    @Test fun `entries written before fingerprints are still accepted for any code`() {
        val f = File(dir, "legacy.json").apply { writeText("""{"request_id":"rid-legacy"}""") }
        assertEquals(PendingEnrollment("rid-legacy", null), FileEnrollmentJournal(f).pending())
    }
}
