package clock.client

import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException

/**
 * Upload acknowledgement contract (docs/postgres-powersync/protocol-and-acknowledgements.md), protocol 2.
 *
 * [Acknowledgements.validate] checks the WHOLE response before the connector applies any local side effect.
 * If anything is missing, malformed, duplicated, mismatched or of another protocol, it throws
 * [AcknowledgementInvalid] and the connector keeps the entire batch queued: an op is never dequeued on the basis of
 * an acknowledgement the client cannot fully interpret.
 */
class AcknowledgementInvalid(val kind: String, detail: String) : IOException("acknowledgement invalid ($kind): $detail")

object AckProblem {
    const val INCOMPATIBLE_PROTOCOL = "INCOMPATIBLE_PROTOCOL"   // missing or different "protocol": wrong/old backend
    const val MALFORMED = "MALFORMED"                           // not the documented structure
    const val COUNT_MISMATCH = "COUNT_MISMATCH"                 // partial or extra results
    const val IDENTITY_MISMATCH = "IDENTITY_MISMATCH"           // op_id / punch_id not the op that was sent
    const val DUPLICATE_RESULT = "DUPLICATE_RESULT"
    const val UNEXPECTED_STATUS = "UNEXPECTED_STATUS"
}

/** What was sent, per position: the identity every result must echo. */
data class SentOp(val opId: String, val punchId: String?)

sealed class OpAck {
    abstract val opId: String
    /** ACCEPTED or DUPLICATE: the punch is committed as attendance. */
    data class Committed(override val opId: String) : OpAck()
    /** Durably stored on the server for review (punch_review_queue). */
    data class Quarantined(override val opId: String, val code: String, val reviewId: String) : OpAck()
    /** Not applied and NOT stored by the server: the local record may be the only copy. */
    data class Rejected(override val opId: String, val code: String) : OpAck()
    /** RETRY / NOT_ATTEMPTED: valid, but not an acknowledgement. */
    data class NotYet(override val opId: String, val status: String) : OpAck()
}

object Acknowledgements {
    const val REQUIRED_PROTOCOL = 2

    fun validate(response: JSONObject, sent: List<SentOp>): List<OpAck> {
        val protocol = response.opt("protocol")
        if (protocol !is Int || protocol != REQUIRED_PROTOCOL) {
            throw AcknowledgementInvalid(AckProblem.INCOMPATIBLE_PROTOCOL, "protocol=${protocol ?: "missing"}, required $REQUIRED_PROTOCOL")
        }
        val results = response.opt("results") as? JSONArray ?: throw AcknowledgementInvalid(AckProblem.MALFORMED, "results missing")
        if (results.length() != sent.size) {
            throw AcknowledgementInvalid(AckProblem.COUNT_MISMATCH, "${results.length()} results for ${sent.size} ops")
        }
        val seen = HashSet<String>()
        return sent.mapIndexed { i, op ->
            val r = results.opt(i) as? JSONObject ?: throw AcknowledgementInvalid(AckProblem.MALFORMED, "result $i is not an object")
            val opId = str(r, "op_id") ?: ""
            if (!opId.equals(op.opId, ignoreCase = true)) {
                throw AcknowledgementInvalid(AckProblem.IDENTITY_MISMATCH, "result $i op_id '$opId' != sent '${op.opId}'")
            }
            if (!seen.add(opId.lowercase())) throw AcknowledgementInvalid(AckProblem.DUPLICATE_RESULT, "op_id $opId twice")
            val status = str(r, "status") ?: ""
            when (status) {
                "ACCEPTED", "DUPLICATE" -> {
                    requirePunch(r, op, i, required = true)
                    OpAck.Committed(op.opId)
                }
                "QUARANTINED" -> {
                    requirePunch(r, op, i, required = true)
                    if (r.opt("stored_for_review") != true) throw AcknowledgementInvalid(AckProblem.MALFORMED, "result $i QUARANTINED without stored_for_review=true")
                    val reviewId = str(r, "review_id")?.takeIf { it.isNotBlank() }
                        ?: throw AcknowledgementInvalid(AckProblem.MALFORMED, "result $i QUARANTINED without review_id")
                    OpAck.Quarantined(op.opId, requireCode(r, i), reviewId)
                }
                "REJECTED" -> {
                    // Protocol 2 renders every server-preserved outcome as QUARANTINED; a REJECTED claiming storage is
                    // contradictory and must not be trusted either way.
                    val stored = r.opt("stored_for_review")
                    if (stored != null && stored != false) throw AcknowledgementInvalid(AckProblem.MALFORMED, "result $i REJECTED with stored_for_review=$stored")
                    requirePunch(r, op, i, required = false)
                    OpAck.Rejected(op.opId, requireCode(r, i))
                }
                "RETRY", "NOT_ATTEMPTED" -> OpAck.NotYet(op.opId, status)
                else -> throw AcknowledgementInvalid(AckProblem.UNEXPECTED_STATUS, "result $i status '$status'")
            }
        }
    }

    private fun str(o: JSONObject, key: String): String? = (o.opt(key) as? String)

    private fun requireCode(r: JSONObject, i: Int): String =
        str(r, "code")?.takeIf { it.isNotBlank() } ?: throw AcknowledgementInvalid(AckProblem.MALFORMED, "result $i without code")

    private fun requirePunch(r: JSONObject, op: SentOp, i: Int, required: Boolean) {
        val echoed = str(r, "punch_id")
        if (echoed == null) {
            if (required) throw AcknowledgementInvalid(AckProblem.MALFORMED, "result $i without punch_id")
            return
        }
        if (op.punchId == null || !echoed.equals(op.punchId, ignoreCase = true)) {
            throw AcknowledgementInvalid(AckProblem.IDENTITY_MISMATCH, "result $i punch_id '$echoed' != sent '${op.punchId}'")
        }
    }
}
