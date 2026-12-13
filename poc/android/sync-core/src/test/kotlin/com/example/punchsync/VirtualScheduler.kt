package com.example.punchsync

import java.util.PriorityQueue

/** Deterministic virtual-time TaskScheduler: nothing runs until the test advances the clock. */
class VirtualScheduler(var now: Long = 0) : TaskScheduler {
    private class Timed(val at: Long, val id: Long, val task: () -> Unit) { var cancelled = false }

    private val timers = PriorityQueue<Timed>(compareBy<Timed>({ it.at }, { it.id }))
    private val ready = ArrayDeque<() -> Unit>()
    private var nextId = 0L

    override fun nowMs() = now
    override fun execute(task: () -> Unit) { ready.addLast(task) }
    override fun schedule(delayMs: Long, task: () -> Unit): Cancellable {
        val t = Timed(now + delayMs, nextId++, task)
        timers.add(t)
        return Cancellable { t.cancelled = true }
    }

    fun runReady() { while (ready.isNotEmpty()) ready.removeFirst()() }

    /** Advances time, firing due timers in order and running any work they enqueue. */
    fun advance(ms: Long) {
        val end = now + ms
        runReady()
        while (true) {
            val t = timers.peek() ?: break
            if (t.at > end) break
            timers.poll()
            now = t.at
            if (!t.cancelled) t.task()
            runReady()
        }
        now = end
    }

    /** Delay of the next live timer, or null when nothing is scheduled. */
    fun nextTimerIn(): Long? = timers.filter { !it.cancelled }.minOfOrNull { it.at - now }
}
