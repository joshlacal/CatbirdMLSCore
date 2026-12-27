@testable import CatbirdMLSCore
import Foundation
import Petrel
import Testing

@Suite("MLSChatCapabilityResolver Sliding-Window Concurrency Tests")
struct MLSCapabilityPoolConcurrencyTests {
  private static let pdsEndpoint = "https://pds.example.com"
  private static let kemPublicKey = "zDnaerDaTF5BXEavCrfRZEk316dpbLsfPDZ3WJ5hRTPFU2169"

  private static func validDocument(for did: String) -> DIDDocument {
    let atprotoKey = VerificationMethod(
      id: "\(did)#atproto",
      type: "Multikey",
      controller: did,
      publicKeyMultibase: "zQ3shXjHeiBuRCKmM36cuYnm7YEMzhGnCmCyW92sRJ9pribSF"
    )
    let kemKey = VerificationMethod(
      id: "\(did)#atproto_kem",
      type: "Multikey",
      controller: did,
      publicKeyMultibase: kemPublicKey
    )
    let pdsService = Service(
      id: "#atproto_pds",
      type: "AtprotoPersonalDataServer",
      serviceEndpoint: pdsEndpoint
    )
    return DIDDocument(
      id: did,
      verificationMethod: [atprotoKey, kemKey],
      service: [pdsService]
    )
  }

  /// Controlled source that can hold specific DIDs while tracking active concurrency and
  /// completed lookups.
  private actor ControlledCapabilitySource: MLSChatCapabilitySource {
    private let heldDIDs: Set<String>
    private var continuations: [String: CheckedContinuation<Void, Never>] = [:]
    private var startedWaiters: [String: CheckedContinuation<Void, Never>] = [:]
    private var completionWaiter: (targetCount: Int, continuation: CheckedContinuation<Void, Never>)?
    private var activeCount = 0
    private(set) var maxObservedConcurrency = 0
    private(set) var startedDIDs: [String] = []
    private(set) var completedDIDs: Set<String> = []
    private(set) var documentReadCounts: [String: Int] = [:]

    init(heldDIDs: Set<String> = []) {
      self.heldDIDs = heldDIDs
    }

    func didDocument(for did: String) async throws -> DIDDocument {
      documentReadCounts[did, default: 0] += 1
      startedDIDs.append(did)
      activeCount += 1
      if activeCount > maxObservedConcurrency {
        maxObservedConcurrency = activeCount
      }
      if let waiter = startedWaiters.removeValue(forKey: did) {
        waiter.resume()
      }

      if heldDIDs.contains(did) {
        await withCheckedContinuation { continuation in
          continuations[did] = continuation
        }
      }

      activeCount -= 1
      return MLSCapabilityPoolConcurrencyTests.validDocument(for: did)
    }

    func declarationState(for _: String, pds _: URL) async throws -> MLSChatDeclarationState {
      .valid
    }

    func declarationDetails(for _: String, pds _: URL) async throws -> MLSChatDeclarationDetails {
      .valid(allowIncoming: .all)
    }

    func deviceRecordCount(for did: String, pds _: URL) async throws -> Int {
      completedDIDs.insert(did)
      if let waiter = completionWaiter, completedDIDs.count >= waiter.targetCount {
        completionWaiter = nil
        waiter.continuation.resume()
      }
      return 1
    }

    func waitUntilStarted(_ did: String) async {
      if startedDIDs.contains(did) {
        return
      }
      await withCheckedContinuation { continuation in
        startedWaiters[did] = continuation
      }
    }

    func waitUntilCompleted(count: Int) async {
      if completedDIDs.count >= count {
        return
      }
      await withCheckedContinuation { continuation in
        completionWaiter = (count, continuation)
      }
    }

    func release(_ did: String) {
      continuations.removeValue(forKey: did)?.resume()
    }

    func releaseAll() {
      let pending = Array(continuations.values)
      continuations.removeAll()
      for continuation in pending {
        continuation.resume()
      }
    }
  }

  @Test("One slow DID does not block remaining DIDs beyond the worker cap")
  func slowDIDDoesNotBlockRemainingDIDs() async {
    let slowDID = "did:plc:slowpeer0000000000000001"
    let fastDIDs = (1 ... 10).map { index in
      String(format: "did:plc:fastpeer%016d", index)
    }
    let source = ControlledCapabilitySource(heldDIDs: [slowDID])
    let resolver = MLSChatCapabilityResolver(source: source, ttl: 60)

    let batchTask = Task {
      await resolver.capabilityInfos(for: [slowDID] + fastDIDs, maxConcurrent: 3)
    }

    // All 10 fast DIDs must finish while the slow DID is still held (no wave barrier).
    await source.waitUntilStarted(slowDID)
    await source.waitUntilCompleted(count: fastDIDs.count)

    let completedWhileSlowHeld = await source.completedDIDs
    #expect(completedWhileSlowHeld.count == fastDIDs.count)
    #expect(!completedWhileSlowHeld.contains(slowDID))

    await source.release(slowDID)
    let results = await batchTask.value

    #expect(results.count == fastDIDs.count + 1)
    #expect(results[slowDID]?.isCapable == true)
    for did in fastDIDs {
      #expect(results[did]?.isCapable == true)
    }
    let peak = await source.maxObservedConcurrency
    #expect(peak <= 3)
  }

  @Test("Fresh cached DIDs resolve without occupying worker slots")
  func cachedDIDsDoNotOccupyWorkerSlots() async {
    let cachedDIDs = (1 ... 6).map { index in
      String(format: "did:plc:cached00%016d", index)
    }
    let uncachedDIDs = (1 ... 3).map { index in
      String(format: "did:plc:fresh000%016d", index)
    }
    let source = ControlledCapabilitySource(heldDIDs: Set(uncachedDIDs))
    let resolver = MLSChatCapabilityResolver(source: source, ttl: 120)

    // Pre-warm the cache for the 6 cached DIDs.
    let warmed = await resolver.capabilityInfos(for: cachedDIDs, maxConcurrent: 3)
    #expect(warmed.count == cachedDIDs.count)

    // All 3 uncached DIDs should immediately occupy the 3 worker slots even though
    // 6 cached DIDs appear ahead of them in the input array.
    let batchTask = Task {
      await resolver.capabilityInfos(for: cachedDIDs + uncachedDIDs, maxConcurrent: 3)
    }

    for did in uncachedDIDs {
      await source.waitUntilStarted(did)
    }
    await source.releaseAll()
    let results = await batchTask.value

    #expect(results.count == cachedDIDs.count + uncachedDIDs.count)
    let reads = await source.documentReadCounts
    for did in cachedDIDs {
      #expect(reads[did] == 1)
    }
    for did in uncachedDIDs {
      #expect(reads[did] == 1)
    }
    let peak = await source.maxObservedConcurrency
    #expect(peak == 3)
  }

  @Test("Cancelling parent task prevents scheduling remaining uncached DIDs")
  func cancellingParentTaskPreventsSchedulingRemainingDIDs() async {
    let firstHeld = "did:plc:heldpeer0000000000000001"
    let secondHeld = "did:plc:heldpeer0000000000000002"
    let initialDIDs = [firstHeld, secondHeld]
    let queuedDIDs = (1 ... 6).map { index in
      String(format: "did:plc:queued00%016d", index)
    }
    let source = ControlledCapabilitySource(heldDIDs: Set(initialDIDs))
    let resolver = MLSChatCapabilityResolver(source: source, ttl: 60)

    let batchTask = Task {
      await resolver.capabilityInfos(for: initialDIDs + queuedDIDs, maxConcurrent: 2)
    }

    for did in initialDIDs {
      await source.waitUntilStarted(did)
    }

    batchTask.cancel()
    await source.releaseAll()
    _ = await batchTask.value

    let started = await source.startedDIDs
    for did in queuedDIDs {
      #expect(!started.contains(did))
    }
  }
}
