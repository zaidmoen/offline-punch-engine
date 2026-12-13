package com.example.punchsync

import java.sql.Connection
import java.sql.DriverManager

/** Real SQLite (file-backed, WAL, synchronous=FULL) for JVM tests. Android uses AndroidSqlDriver. */
class JdbcSqlDriver(path: String) : SqlDriver {
    private val conn: Connection = DriverManager.getConnection("jdbc:sqlite:$path").apply {
        createStatement().use { it.execute("PRAGMA journal_mode=WAL"); it.execute("PRAGMA synchronous=FULL") }
        autoCommit = true
    }

    @Synchronized
    override fun <T> transaction(block: (Tx) -> T): T {
        conn.createStatement().use { it.execute("BEGIN IMMEDIATE") }
        try {
            val result = block(object : Tx {
                override fun execute(sql: String, vararg args: Any?) {
                    conn.prepareStatement(sql).use { st -> args.forEachIndexed { i, a -> st.setObject(i + 1, a) }; st.executeUpdate() }
                }
                override fun query(sql: String, vararg args: Any?): List<Map<String, Any?>> =
                    conn.prepareStatement(sql).use { st ->
                        args.forEachIndexed { i, a -> st.setObject(i + 1, a) }
                        st.executeQuery().use { rs ->
                            val md = rs.metaData
                            buildList { while (rs.next()) add((1..md.columnCount).associate { md.getColumnLabel(it) to rs.getObject(it) }) }
                        }
                    }
            })
            conn.createStatement().use { it.execute("COMMIT") }
            return result
        } catch (t: Throwable) {
            conn.createStatement().use { it.execute("ROLLBACK") }
            throw t
        }
    }

    override fun close() = conn.close()
}
