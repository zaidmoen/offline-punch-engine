package com.example.punchsync

import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.time.Instant

/** In-memory model of the server contract (idempotent op_id, gap-free revisions) with fault injection. */
class FakeServer : SyncApi {
    val journal = mutableListOf<JSONObject>()
    private val ops = mutableMapOf<String, OpResult>()
    var failNextRequests = 0          // connection error before the server sees the request
    var loseNextResponses = 0         // server commits, response never arrives
    var rejectEmployees = setOf<String>()
    var expireTokens = false
    var refreshFails: String? = null
    var refreshCalls = 0
    var serverClock: () -> Instant = Instant::now

    override fun enroll(enrollmentCode: String, deviceLabel: String) = Tokens("at-0", "rt-0", 600)
    override fun refresh(refreshToken: String): Tokens {
        refreshCalls++
        refreshFails?.let { throw ApiException(401, it) }
        expireTokens = false
        return Tokens("at-$refreshCalls", "rt-$refreshCalls", 600)
    }

    private fun gate(token: String) {
        if (failNextRequests > 0) { failNextRequests--; throw IOException("connection reset") }
        if (expireTokens) throw ApiException(401, "token_expired")
    }

    var lastTraceparent: String? = null

    override fun push(ops: List<JSONObject>, accessToken: String, traceparent: String?): PushResponse {
        lastTraceparent = traceparent
        gate(accessToken)
        val results = ops.map { op ->
            val id = op.getString("op_id")
            this.ops[id]?.let { prev -> if (prev.status == "APPLIED") prev.copy(status = "DUPLICATE") else prev } ?: run {
                val p = op.getJSONObject("payload")
                val r = if (p.getString("employee_id") in rejectEmployees) OpResult(id, "REJECTED", null, "EMPLOYEE_NOT_FOUND")
                else {
                    val rev = journal.size + 1L
                    journal += JSONObject().put("rev", rev).put("punch_id", p.getString("punch_id"))
                        .put("employee_id", p.getString("employee_id")).put("punch_type", p.getString("punch_type"))
                        .put("device_time", p.getString("device_time")).put("effective_time", p.getString("device_time"))
                        .put("flags", JSONArray()).put("seq", op.getLong("seq"))
                    OpResult(id, "APPLIED", rev, null)
                }
                this.ops[id] = r
                r
            }
        }
        if (loseNextResponses > 0) { loseNextResponses--; throw IOException("read timed out") }
        return PushResponse(results, serverClock().toString())
    }

    override fun pull(cursor: Long, limit: Int, accessToken: String): PullResponse {
        gate(accessToken)
        val page = journal.filter { it.getLong("rev") > cursor }.take(limit)
        return PullResponse(page, page.lastOrNull()?.getLong("rev") ?: cursor,
            journal.count { it.getLong("rev") > cursor } > limit, serverClock().toString())
    }
}
