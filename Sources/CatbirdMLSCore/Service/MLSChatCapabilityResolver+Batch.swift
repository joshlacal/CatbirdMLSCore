import Foundation

public extension MLSChatCapabilityResolver {
  /// Capabilities and parsed `allowIncoming` policies for several accounts using a bounded
  /// sliding-window worker pool. Fresh cached entries return immediately without occupying
  /// worker slots, and cancellation stops scheduling remaining uncached lookups.
  func capabilityInfos(
    for dids: [String],
    forceRefresh: Bool = false,
    maxConcurrent: Int = MLSChatCapabilityResolver.defaultMaxConcurrentLookups
  ) async -> [String: MLSChatCapabilityInfo] {
    var (results, pending) = partitionCachedDIDs(dids, forceRefresh: forceRefresh)
    guard !pending.isEmpty, !Task.isCancelled else { return results }

    let workerCap = max(1, maxConcurrent)
    var iterator = pending.makeIterator()

    await withTaskGroup(of: (String, MLSChatCapabilityInfo?).self) { group in
      for _ in 0 ..< workerCap {
        guard scheduleNextLookup(from: &iterator, in: &group, forceRefresh: forceRefresh) else {
          break
        }
      }

      while let (did, info) = await group.next() {
        if let info {
          results[did] = info
        }
        _ = scheduleNextLookup(from: &iterator, in: &group, forceRefresh: forceRefresh)
      }
    }

    return results
  }

  private func partitionCachedDIDs(
    _ dids: [String],
    forceRefresh: Bool
  ) -> (cached: [String: MLSChatCapabilityInfo], pending: [String]) {
    var seen = Set<String>()
    seen.reserveCapacity(dids.count)
    var cachedResults: [String: MLSChatCapabilityInfo] = [:]
    cachedResults.reserveCapacity(dids.count)
    var pending: [String] = []
    pending.reserveCapacity(dids.count)

    for did in dids where seen.insert(did).inserted {
      let normalizedKey = did.trimmingCharacters(in: .whitespacesAndNewlines)
      if !forceRefresh, let cached = freshCachedInfo(forNormalizedKey: normalizedKey) {
        cachedResults[did] = cached
      } else {
        pending.append(did)
      }
    }

    return (cachedResults, pending)
  }

  private func scheduleNextLookup(
    from iterator: inout IndexingIterator<[String]>,
    in group: inout TaskGroup<(String, MLSChatCapabilityInfo?)>,
    forceRefresh: Bool
  ) -> Bool {
    guard !Task.isCancelled, let nextDID = iterator.next() else { return false }
    group.addTask {
      guard !Task.isCancelled else { return (nextDID, nil) }
      let info = await self.capabilityInfo(for: nextDID, forceRefresh: forceRefresh)
      return (nextDID, info)
    }
    return true
  }
}
