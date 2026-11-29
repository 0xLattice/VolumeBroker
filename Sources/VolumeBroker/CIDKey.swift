import cashew
#if canImport(SQLite3)
import SQLite3
#else
import VolumeBrokerSQLite
#endif

/// How the store keys a CID (a `cid` or `root` column): the 32-byte digest of
/// a standard CID spelled canonically, the content Lattice stores, and the
/// text of any other. SQLite compares and orders a blob apart from all text,
/// so each CID text has one key and each key one text. A digest is about half
/// the text's 59 bytes, so an index holds more keys a page and writes fewer.
enum CIDKey {
    /// Binds `cid`'s key to parameter `index`.
    @discardableResult
    static func bind(_ statement: OpaquePointer, _ index: Int32, _ cid: String) -> Int32 {
        guard let digest = standardCIDDigest(cid) else {
            return sqlite3_bind_text(statement, index, cid, -1, SQLITE_TRANSIENT_SHIM)
        }
        return digest.withUnsafeBytes {
            sqlite3_bind_blob(statement, index, $0.baseAddress, Int32($0.count), SQLITE_TRANSIENT_SHIM)
        }
    }

    /// The CID text the key in column `index` stands for, or nil when the
    /// column holds no key.
    static func column(_ statement: OpaquePointer, _ index: Int32) -> String? {
        switch sqlite3_column_type(statement, index) {
        case SQLITE_BLOB:
            guard sqlite3_column_bytes(statement, index) == 32,
                  let bytes = sqlite3_column_blob(statement, index) else { return nil }
            return standardCIDText(digest: Array(UnsafeRawBufferPointer(start: bytes, count: 32)))
        case SQLITE_TEXT:
            return sqlite3_column_text(statement, index).map { String(cString: $0) }
        default:
            return nil
        }
    }
}
