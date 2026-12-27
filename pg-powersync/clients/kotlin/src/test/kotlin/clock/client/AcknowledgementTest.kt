package clock.client

import org.json.JSONArray
import org.json.JSONObject
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * Acknowledgement contract (R2, R7). Pure: no stack, no SDK. STATUS: NOT RUN.
 * Each case states the invariant it protects: an incomplete or malformed response never yields an acknowledgement.
 */
class AcknowledgementTest {
    private val a = SentOp("aaaaaaaa-0000-4000-8000-000000000001", "11111111-0000-4000-8000-000000000001")
    private val b = SentOp("aaaaaaaa-0000-4000-8000-000000000002", "11111111-0000-4000-8000-000000000002")

    private fun accepted(op: SentOp) = JSONObject().put("op_id", op.opId).put("status", "ACCEPTED").put("punch_id", op.punchId)
    private fun quarantined(op: SentOp) = JSONObject().put("op_id", op.opId).put("status", "QUARANTINED").put("punch_id", op.punchId)
        .put("code", "EMPLOYEE_NOT_FOUND").put("stored_for_review", true).put("review_id", "rev-1")
    private fun response(vararg results: JSONObject, protocol: Any? = 2) =
        JSONObject().put("results", JSONArray(results.toList())).also { if (protocol != null) it.put("protocol", protocol) }

    private fun fails(kind: String, resp: JSONObject, sent: List<SentOp> = listOf(a, b)) =
        assertEquals(kind, assertFailsWith<AcknowledgementInvalid> { Acknowledgements.validate(resp, sent) }.kind)

    @Test fun `complete valid response yields typed acknowledgements`() {
        val acks = Acknowledgements.validate(response(accepted(a), quarantined(b)), listOf(a, b))
        assertEquals(listOf(OpAck.Committed(a.opId), OpAck.Quarantined(b.opId, "EMPLOYEE_NOT_FOUND", "rev-1")), acks)
    }

    // R2: protocol compatibility
    @Test fun `missing protocol (backend older than capture support) is incompatible`() =
        fails(AckProblem.INCOMPATIBLE_PROTOCOL, response(accepted(a), accepted(b), protocol = null))
    @Test fun `protocol 1 rendering is incompatible`() = fails(AckProblem.INCOMPATIBLE_PROTOCOL, response(accepted(a), accepted(b), protocol = 1))
    @Test fun `unsupported future protocol is incompatible`() = fails(AckProblem.INCOMPATIBLE_PROTOCOL, response(accepted(a), accepted(b), protocol = 3))
    @Test fun `protocol as a string is incompatible`() = fails(AckProblem.INCOMPATIBLE_PROTOCOL, response(accepted(a), accepted(b), protocol = "2"))

    // structure and completeness
    @Test fun `missing results array is malformed`() = fails(AckProblem.MALFORMED, JSONObject().put("protocol", 2))
    @Test fun `partial acknowledgement is refused`() = fails(AckProblem.COUNT_MISMATCH, response(accepted(a)))
    @Test fun `extra results are refused`() = fails(AckProblem.COUNT_MISMATCH, response(accepted(a), accepted(b), accepted(b)))
    @Test fun `non-object result is malformed`() =
        fails(AckProblem.MALFORMED, JSONObject().put("protocol", 2).put("results", JSONArray().put(accepted(a)).put("ok")))

    // identity
    @Test fun `results out of order are refused`() = fails(AckProblem.IDENTITY_MISMATCH, response(accepted(b), accepted(a)))
    @Test fun `missing op_id is refused`() = fails(AckProblem.IDENTITY_MISMATCH, response(accepted(a), accepted(b).apply { remove("op_id") }))
    @Test fun `punch_id of another punch is refused`() =
        fails(AckProblem.IDENTITY_MISMATCH, response(accepted(a), accepted(b).put("punch_id", a.punchId)))
    @Test fun `duplicate results are refused`() =
        fails(AckProblem.DUPLICATE_RESULT, response(accepted(a), accepted(a)), listOf(a, a.copy()))

    // status-specific requirements
    @Test fun `ACCEPTED without punch_id is malformed`() = fails(AckProblem.MALFORMED, response(accepted(a), accepted(b).apply { remove("punch_id") }))
    @Test fun `QUARANTINED without review_id is malformed`() =
        fails(AckProblem.MALFORMED, response(accepted(a), quarantined(b).apply { remove("review_id") }))
    @Test fun `QUARANTINED with blank review_id is malformed`() = fails(AckProblem.MALFORMED, response(accepted(a), quarantined(b).put("review_id", " ")))
    @Test fun `QUARANTINED without explicit stored_for_review true is malformed`() =
        fails(AckProblem.MALFORMED, response(accepted(a), quarantined(b).put("stored_for_review", "true")))
    @Test fun `REJECTED claiming server storage is malformed`() =
        fails(AckProblem.MALFORMED, response(accepted(a), JSONObject().put("op_id", b.opId).put("status", "REJECTED").put("code", "X").put("stored_for_review", true)))
    @Test fun `REJECTED without code is malformed`() =
        fails(AckProblem.MALFORMED, response(accepted(a), JSONObject().put("op_id", b.opId).put("status", "REJECTED")))
    @Test fun `unexpected status is refused`() =
        fails(AckProblem.UNEXPECTED_STATUS, response(accepted(a), JSONObject().put("op_id", b.opId).put("status", "OK")))

    @Test fun `REJECTED without storage and RETRY are typed, not acknowledgements of storage`() {
        val acks = Acknowledgements.validate(response(
            JSONObject().put("op_id", a.opId).put("status", "REJECTED").put("code", "CAPTURE_SCOPE_FOREIGN").put("stored_for_review", false),
            JSONObject().put("op_id", b.opId).put("status", "RETRY").put("code", "CONTENTION")), listOf(a, b))
        assertEquals(listOf(OpAck.Rejected(a.opId, "CAPTURE_SCOPE_FOREIGN"), OpAck.NotYet(b.opId, "RETRY")), acks)
    }
}
