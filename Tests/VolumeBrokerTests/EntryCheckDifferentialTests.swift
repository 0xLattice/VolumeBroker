import CID
import Foundation
import Multibase
@preconcurrency import Multicodec
import Multihash
import XCTest
@testable import VolumeBroker

/// Checking an entry by its digest alone, where its CID is the standard one
/// spelled canonically, accepts and refuses exactly what parsing the CID
/// did, with the same error.
final class EntryCheckDifferentialTests: XCTestCase {
    /// The check as VolumeBroker 10.3.5 shipped it, verbatim, kept only to
    /// test against.
        static func validateByParsing(cid rawCID: String, data: Data) throws {
            let expected: CID
            do { expected = try CID(rawCID) } catch { throw SerializedVolumeError.invalidCID(rawCID) }
            let canonical: CID
            do {
                canonical = try CID(
                    version: expected.version,
                    codec: expected.codec,
                    multihash: expected.multihash
                )
            } catch {
                throw SerializedVolumeError.invalidCID(rawCID)
            }
            guard canonical.toBaseEncodedString == rawCID else {
                throw SerializedVolumeError.invalidCID(rawCID)
            }
            guard let algorithm = expected.multihash.algorithm,
                  let digestLength = expected.multihash.length,
                  let expectedDigest = expected.multihash.digest,
                  digestLength > 0 else {
                throw SerializedVolumeError.invalidCID(rawCID)
            }
            if expected.version == .v0 {
                guard expected.codec == .dag_pb,
                      algorithm == .sha2_256,
                      digestLength == 32 else {
                    throw SerializedVolumeError.invalidCID(rawCID)
                }
            }

            if algorithm == .identity {
                guard expectedDigest.count == digestLength,
                      Data(expectedDigest) == data else {
                    throw SerializedVolumeError.contentAddressMismatch(rawCID)
                }
                return
            }

            let actualMultihash: Multihash
            do {
                actualMultihash = try Multihash(
                    raw: data,
                    hashedWith: algorithm,
                    customByteLength: digestLength
                )
            } catch {
                throw SerializedVolumeError.invalidCID(rawCID)
            }

            let actual: CID
            do {
                actual = try CID(
                    version: expected.version,
                    codec: expected.codec,
                    multihash: actualMultihash
                )
            } catch {
                throw SerializedVolumeError.invalidCID(rawCID)
            }

            guard actual == expected else {
                throw SerializedVolumeError.contentAddressMismatch(rawCID)
            }
        }

    private func answer(_ body: () throws -> Void) -> String {
        do { try body(); return "ok" } catch { return "error \(error)" }
    }

    private struct Generator: RandomNumberGenerator {
        var state: UInt64
        mutating func next() -> UInt64 {
            state &+= 0x9E37_79B9_7F4A_7C15
            var z = state
            z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
            z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
            return z ^ (z >> 31)
        }
    }

    /// A CID of `data` in some shape, in some spelling.
    private func cid(of data: Data, _ rng: inout Generator) throws -> String {
        let codecs: [Codecs] = [.dag_cbor, .dag_cbor, .dag_cbor, .raw, .dag_json, .dag_pb]
        let hashes: [(Codecs, Int?)] = [(.sha2_256, nil), (.sha2_256, nil), (.sha2_256, nil), (.sha2_256, 16),
                                        (.sha2_512, nil), (.identity, nil)]
        let (hash, length) = hashes.randomElement(using: &rng)!
        let multihash = try (try? Multihash(raw: data, hashedWith: hash, customByteLength: length))
            ?? Multihash(raw: data, hashedWith: .sha2_256)
        if Int.random(in: 0..<8, using: &rng) == 0, hash == .sha2_256, length == nil {
            return try CID(v0WithMultihash: multihash).toBaseEncodedString
        }
        let cid = try CID(version: .v1, codec: codecs.randomElement(using: &rng)!, multihash: multihash)
        let spellings: [BaseEncoding] = [.base32, .base32, .base32, .base32Upper, .base58btc, .base16]
        let base = spellings.randomElement(using: &rng)!
        return base == .base32 ? cid.toBaseEncodedString : base.encode(data: cid.rawData)
    }

    private func mutate(_ text: String, _ rng: inout Generator) -> String {
        var utf8 = Array(text.utf8)
        guard !utf8.isEmpty else { return "b" }
        let index = Int.random(in: 0..<utf8.count, using: &rng)
        let alphabet = Array("abcdefghijklmnopqrstuvwxyz234567ABCDEFGHIJKLMNOPQRSTUVWXYZ0189=".utf8)
        switch Int.random(in: 0..<4, using: &rng) {
        case 0: utf8[index] = alphabet.randomElement(using: &rng)!
        case 1: utf8.removeLast()
        case 2: utf8.append(alphabet.randomElement(using: &rng)!)
        default: utf8[utf8.count - 1] = alphabet.randomElement(using: &rng)!
        }
        return String(decoding: utf8, as: UTF8.self)
    }

    func testDigestCheckAgreesWithParsing() throws {
        var rng = Generator(state: 0x5EED)
        var cases = 0, accepted = 0
        var disagreements: [String] = []
        for _ in 0..<4_000 {
            let data = Data((0..<Int.random(in: 0..<96, using: &rng)).map { _ in UInt8.random(in: 0...255, using: &rng) })
            let named = try cid(of: data, &rng)
            let other = Data((0..<8).map { _ in UInt8.random(in: 0...255, using: &rng) })
            for (cid, content) in [(named, data), (named, other), (mutate(named, &rng), data)] {
                let old = answer { try Self.validateByParsing(cid: cid, data: content) }
                let new = answer { try SerializedVolume.validate(cid: cid, data: content) }
                cases += 1
                if old == "ok" { accepted += 1 }
                if old != new, disagreements.count < 20 { disagreements.append("\(cid): old \(old), new \(new)") }
            }
        }
        XCTAssertEqual(disagreements, [])
        XCTAssertGreaterThan(accepted, 1_000, "the cases include content each CID names")
        XCTAssertGreaterThan(cases - accepted, 1_000, "and content or text it does not")
    }
}
