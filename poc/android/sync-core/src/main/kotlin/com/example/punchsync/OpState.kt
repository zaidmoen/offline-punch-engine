package com.example.punchsync

/**
 * Lifecycle of one outbox operation. Persisted in SQLite and enforced there by a trigger, so no
 * code path (including future ones) can make an illegal transition or delete an unreconciled op.
 *
 *   PENDING ──claim──▶ UPLOADING ──ack──▶ ACKED ──pulled──▶ (reconciled: row removed,
 *      ▲                  │  │  └─reject─▶ REJECTED (kept)     authoritative row in `punches`)
 *      └──crash recovery──┘  └──retry──▶ RETRY_SCHEDULED ──claim──▶ UPLOADING
 *
 * An acknowledgment or rejection is authoritative server state, so it is accepted from any
 * pre-acknowledgment state (another worker may have reset or retried the row meanwhile).
 */
enum class OpState(val coarse: OutboxState) {
    PENDING(OutboxState.PENDING),
    UPLOADING(OutboxState.PENDING),
    RETRY_SCHEDULED(OutboxState.PENDING),
    ACKED(OutboxState.ACKED),
    REJECTED(OutboxState.REJECTED);

    companion object {
        val LEGAL: Map<OpState, Set<OpState>> = mapOf(
            PENDING to setOf(UPLOADING, ACKED, REJECTED),
            RETRY_SCHEDULED to setOf(UPLOADING, ACKED, REJECTED),
            UPLOADING to setOf(PENDING, RETRY_SCHEDULED, ACKED, REJECTED),
            ACKED to emptySet(),
            REJECTED to emptySet(),
        )

        fun canTransition(from: OpState, to: OpState) = to in LEGAL.getValue(from)

        /** States from which [to] may be entered: used to build guarded UPDATE statements. */
        fun sourcesOf(to: OpState): List<OpState> = entries.filter { canTransition(it, to) }

        internal fun sqlIn(states: Collection<OpState>) = states.joinToString(",", "(", ")") { "'${it.name}'" }

        /** DDL that makes the database itself reject illegal transitions and silent discards. */
        internal fun guardTriggers(): List<String> {
            val legal = LEGAL.flatMap { (from, tos) -> tos.map { "(OLD.state='${from.name}' AND NEW.state='${it.name}')" } }
            return listOf(
                "DROP TRIGGER IF EXISTS outbox_legal_transition",
                """CREATE TRIGGER outbox_legal_transition BEFORE UPDATE OF state ON outbox
                   WHEN NEW.state <> OLD.state AND NOT (${legal.joinToString(" OR ")})
                   BEGIN SELECT RAISE(ABORT, 'illegal outbox state transition'); END""",
                "DROP TRIGGER IF EXISTS outbox_no_silent_discard",
                """CREATE TRIGGER outbox_no_silent_discard BEFORE DELETE ON outbox
                   WHEN OLD.state <> 'ACKED' OR NOT EXISTS (SELECT 1 FROM punches WHERE punches.rev = OLD.rev)
                   BEGIN SELECT RAISE(ABORT, 'only acknowledged and reconciled ops may leave the outbox'); END""",
            )
        }
    }
}

/** Coarse view for the UI and existing callers: queued, accepted-awaiting-pull, or quarantined. */
enum class OutboxState { PENDING, ACKED, REJECTED }
