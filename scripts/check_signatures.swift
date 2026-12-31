// check_signatures.swift KEY FILE...: whether every FILE.sig is the Ed25519 signature of FILE, as `axon update` checks it.
import CryptoKit
import Foundation

let arguments = CommandLine.arguments.dropFirst()
guard let first = arguments.first, let raw = Data(base64Encoded: first), arguments.count > 1,
      let key = try? Curve25519.Signing.PublicKey(rawRepresentation: raw)
else {
    print("usage: check_signatures.swift KEY FILE...")
    exit(2)
}
var isRight = true
for file in arguments.dropFirst() {
    let text = (try? String(contentsOfFile: file + ".sig", encoding: .utf8))?.trimmingCharacters(in: .whitespacesAndNewlines)
    guard let text, let signature = Data(base64Encoded: text), let bytes = FileManager.default.contents(atPath: file),
          key.isValidSignature(signature, for: bytes)
    else {
        print("the signature is wrong: \(file)")
        isRight = false
        continue
    }
}
exit(isRight ? 0 : 1)
