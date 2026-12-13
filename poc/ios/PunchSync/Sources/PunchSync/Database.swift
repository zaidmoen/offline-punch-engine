import Foundation
#if canImport(SQLite3)
import SQLite3
#else
import CSQLite
#endif

public enum DatabaseError: Error, CustomStringConvertible {
    case sqlite(code: Int32, message: String)
    public var description: String {
        switch self { case let .sqlite(code, message): return "SQLite \(code): \(message)" }
    }
}

public typealias Row = [String: Any?]

private let SQLITE_TRANSIENT_PTR = unsafeBitCast(-1, to: sqlite3_destructor_type.self)

/// Thin wrapper over the SQLite C API (system SQLite on iOS; libsqlite3 on Linux).
/// WAL + synchronous=FULL; every mutation goes through `transaction` (BEGIN IMMEDIATE ... COMMIT).
public final class Database {
    private var handle: OpaquePointer?
    private let lock = NSLock()

    public init(path: String) throws {
        guard sqlite3_open_v2(path, &handle, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, nil) == SQLITE_OK else {
            throw DatabaseError.sqlite(code: -1, message: "cannot open \(path)")
        }
        try exec("PRAGMA journal_mode=WAL")
        try exec("PRAGMA synchronous=FULL")
    }

    deinit { close() }

    /// Drops the connection without any other cleanup (used to simulate process death in tests).
    public func close() {
        if let h = handle { sqlite3_close_v2(h) }
        handle = nil
    }

    func exec(_ sql: String) throws {
        guard sqlite3_exec(handle, sql, nil, nil, nil) == SQLITE_OK else { throw error() }
    }

    public func transaction<T>(_ body: (Database) throws -> T) throws -> T {
        lock.lock(); defer { lock.unlock() }
        try exec("BEGIN IMMEDIATE")
        do {
            let result = try body(self)
            try exec("COMMIT")
            return result
        } catch {
            try? exec("ROLLBACK")
            throw error
        }
    }

    public func execute(_ sql: String, _ args: [Any?] = []) throws {
        let stmt = try prepare(sql, args)
        defer { sqlite3_finalize(stmt) }
        let rc = sqlite3_step(stmt)
        guard rc == SQLITE_DONE || rc == SQLITE_ROW else { throw error() }
    }

    public func query(_ sql: String, _ args: [Any?] = []) throws -> [Row] {
        let stmt = try prepare(sql, args)
        defer { sqlite3_finalize(stmt) }
        var rows: [Row] = []
        while true {
            let rc = sqlite3_step(stmt)
            if rc == SQLITE_DONE { break }
            guard rc == SQLITE_ROW else { throw error() }
            var row: Row = [:]
            for i in 0..<sqlite3_column_count(stmt) {
                let name = String(cString: sqlite3_column_name(stmt, i))
                switch sqlite3_column_type(stmt, i) {
                case SQLITE_NULL: row[name] = .some(nil)
                case SQLITE_INTEGER: row[name] = sqlite3_column_int64(stmt, i)
                case SQLITE_FLOAT: row[name] = sqlite3_column_double(stmt, i)
                default: row[name] = String(cString: sqlite3_column_text(stmt, i))
                }
            }
            rows.append(row)
        }
        return rows
    }

    private func prepare(_ sql: String, _ args: [Any?]) throws -> OpaquePointer? {
        var stmt: OpaquePointer?
        guard sqlite3_prepare_v2(handle, sql, -1, &stmt, nil) == SQLITE_OK else { throw error() }
        for (i, arg) in args.enumerated() {
            let idx = Int32(i + 1)
            switch arg {
            case nil: sqlite3_bind_null(stmt, idx)
            case let v as Int64: sqlite3_bind_int64(stmt, idx, v)
            case let v as Int: sqlite3_bind_int64(stmt, idx, Int64(v))
            case let v as Double: sqlite3_bind_double(stmt, idx, v)
            case let v as String: sqlite3_bind_text(stmt, idx, v, -1, SQLITE_TRANSIENT_PTR)
            default: sqlite3_bind_text(stmt, idx, "\(arg!)", -1, SQLITE_TRANSIENT_PTR)
            }
        }
        return stmt
    }

    private func error() -> DatabaseError {
        .sqlite(code: sqlite3_errcode(handle), message: String(cString: sqlite3_errmsg(handle)))
    }
}
