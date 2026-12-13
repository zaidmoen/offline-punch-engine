package com.example.punchsync.android

import android.content.Context
import android.database.Cursor
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import android.database.sqlite.SQLiteStatement
import com.example.punchsync.SqlDriver
import com.example.punchsync.Tx

/** Framework SQLite with WAL. beginTransaction() is exclusive, matching BEGIN IMMEDIATE in the JVM driver. */
class AndroidSqlDriver(context: Context, name: String) : SqlDriver {
    private val helper = object : SQLiteOpenHelper(context, name, null, 1) {
        override fun onConfigure(db: SQLiteDatabase) {
            db.enableWriteAheadLogging()
            db.execSQL("PRAGMA synchronous=FULL")
        }
        override fun onCreate(db: SQLiteDatabase) = Unit // PunchStore creates its schema idempotently
        override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) = Unit
    }

    override fun <T> transaction(block: (Tx) -> T): T {
        val db = helper.writableDatabase
        db.beginTransaction()
        try {
            val result = block(object : Tx {
                override fun execute(sql: String, vararg args: Any?) {
                    db.compileStatement(sql).use { st -> bind(st, args); st.execute() }
                }

                override fun query(sql: String, vararg args: Any?): List<Map<String, Any?>> =
                    db.rawQuery(sql, args.map { it?.toString() }.toTypedArray()).use { c -> rows(c) }
            })
            db.setTransactionSuccessful()
            return result
        } finally {
            db.endTransaction()
        }
    }

    private fun bind(st: SQLiteStatement, args: Array<out Any?>) = args.forEachIndexed { i, a ->
        when (a) {
            null -> st.bindNull(i + 1)
            is Long -> st.bindLong(i + 1, a)
            is Int -> st.bindLong(i + 1, a.toLong())
            is Double -> st.bindDouble(i + 1, a)
            else -> st.bindString(i + 1, a.toString())
        }
    }

    private fun rows(c: Cursor): List<Map<String, Any?>> = buildList {
        while (c.moveToNext()) add((0 until c.columnCount).associate { i ->
            c.getColumnName(i) to when (c.getType(i)) {
                Cursor.FIELD_TYPE_NULL -> null
                Cursor.FIELD_TYPE_INTEGER -> c.getLong(i)
                Cursor.FIELD_TYPE_FLOAT -> c.getDouble(i)
                else -> c.getString(i)
            }
        })
    }

    override fun close() = helper.close()
}
