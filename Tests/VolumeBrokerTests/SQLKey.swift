import cashew
import Foundation

/// `cid`'s key as an SQL literal, as the store keys it (`CIDKey`): its digest
/// when it is a standard CID, else its text.
func sqlKey(_ cid: String) -> String {
    guard let digest = standardCIDDigest(cid) else { return "'\(cid)'" }
    return "X'" + digest.map { String(format: "%02x", $0) }.joined() + "'"
}
