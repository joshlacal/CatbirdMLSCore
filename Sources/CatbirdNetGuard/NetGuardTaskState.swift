import Foundation
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

struct NetGuardTaskState {
  let policy: NetGuardHTTPRequestPolicy
  var checksPeer: Bool
  let target: NetGuardCompletionTarget
  let registeredAt: UInt64
  var activeHost: String?
  var redirects = 0
  var failure: NetGuardHTTPFetchError?
  var response: URLResponse?
  var mimeType: String
  var buffer = Data()
  var truncated = false
  var stoppedAtCap = false
  var cancelledByCaller = false
  var completed = false
  var completionError: (any Error)?
  var peers: [NetGuardPeerObservation]?

  init(
    policy: NetGuardHTTPRequestPolicy,
    checksPeer: Bool,
    target: NetGuardCompletionTarget,
    registeredAt: UInt64 = DispatchTime.now().uptimeNanoseconds
  ) {
    self.policy = policy
    self.checksPeer = checksPeer
    self.target = target
    self.registeredAt = registeredAt
    mimeType = policy.assumedMIMEType
  }

  mutating func recordResponse(_ incoming: URLResponse) -> Bool {
    response = incoming
    if let verdict = validateResponse(incoming) {
      if failure == nil {
        failure = verdict
      }
      return true
    }
    if incoming.expectedContentLength > 0 {
      buffer.reserveCapacity(min(Int(incoming.expectedContentLength), min(policy.maximumBytes, 4 * 1_048_576)))
    }
    return false
  }

  mutating func appendChunk(_ chunk: Data) -> Bool {
    guard failure == nil, !stoppedAtCap else {
      return true
    }
    let room = policy.maximumBytes - buffer.count
    if chunk.count <= room {
      buffer.append(chunk)
      return false
    }
    switch policy.oversizeBehavior {
    case .fail:
      failure = .tooLarge(limit: policy.maximumBytes)
    case .truncate:
      buffer.append(chunk.prefix(max(room, 0)))
      truncated = true
      stoppedAtCap = true
    }
    return true
  }

  mutating func markCompleted(error: (any Error)?) -> Bool {
    completed = true
    if let error, !stoppedAtCap {
      completionError = error
      let shouldTruncate = !cancelledByCaller && policy.oversizeBehavior == .truncate && !buffer.isEmpty && failure == nil
      if shouldTruncate {
        truncated = true
      }
    }
    return checksPeer && peers == nil
  }

  func buildOutcome(task: URLSessionTask) -> Result<NetGuardHTTPResponse, any Error> {
    if cancelledByCaller {
      return .failure(CancellationError())
    }
    if let failure {
      return .failure(failure)
    }
    if let error = completionError, !truncated {
      return .failure(NetGuardHTTPFetchError.underlying(error))
    }
    if checksPeer {
      let nonExemptPeers = (peers ?? []).filter { peer in
        guard let url = peer.requestURL else {
          return true
        }
        return !NetGuardFirstPartyExemption.covers(url, hosts: policy.exemptHosts)
      }
      if !NetGuardPeerObservation.allPublic(nonExemptPeers) {
        let offendingHost = nonExemptPeers.first(where: { !$0.isPublicOrProxy })?.requestURL?.host
          ?? activeHost
          ?? task.currentRequest?.url?.host
          ?? task.originalRequest?.url?.host
          ?? ""
        return .failure(NetGuardHTTPFetchError.blockedHost(offendingHost))
      }
    }
    guard let http = (response ?? task.response) as? HTTPURLResponse else {
      return .failure(NetGuardHTTPFetchError.nonHTTPResponse)
    }
    guard let finalURL = http.url ?? task.originalRequest?.url else {
      return .failure(NetGuardHTTPFetchError.invalidURL)
    }
    return .success(NetGuardHTTPResponse(
      data: buffer,
      response: http,
      finalURL: finalURL,
      mimeType: mimeType,
      wasTruncated: truncated
    ))
  }

  private mutating func validateResponse(_ incoming: URLResponse) -> NetGuardHTTPFetchError? {
    guard let http = incoming as? HTTPURLResponse else {
      return .nonHTTPResponse
    }
    if policy.requireSuccessStatus, !(200 ... 299).contains(http.statusCode) {
      return .httpStatus(http.statusCode)
    }
    let detectedType = (http.mimeType ?? policy.assumedMIMEType).lowercased()
    mimeType = detectedType
    guard policy.accepts(mimeType: detectedType) else {
      return .unsupportedContent(detectedType)
    }
    if policy.oversizeBehavior == .fail, http.expectedContentLength > Int64(policy.maximumBytes) {
      return .tooLarge(limit: policy.maximumBytes)
    }
    return nil
  }
}

/// Coordinates atomic `URLSession` invalidation with task creation, registration, and resumption so
/// `underlyingSession.dataTask(with:)` is never invoked on an invalidated `URLSession` (which
/// raises an uncatchable Objective-C exception that aborts across FFI) and in-flight task
/// registration never races `invalidateAndCancel()`.
final class NetGuardInvalidationState: @unchecked Sendable {
  private let lock = NSLock()
  private var invalidated = false

  var isInvalidated: Bool {
    lock.withLock { invalidated }
  }

  func ensureValid() throws {
    let wasInvalidated = lock.withLock { invalidated }
    if wasInvalidated {
      throw NetGuardHTTPFetchError.underlying(URLError(.cancelled))
    }
  }

  /// Marks the session invalidated. Returns `true` on the first transition only.
  @discardableResult
  func markInvalidated() -> Bool {
    lock.withLock {
      guard !invalidated else { return false }
      invalidated = true
      return true
    }
  }

  func startDataTask(
    on session: URLSession,
    with request: URLRequest,
    delegate: NetGuardSessionDelegate,
    initialState: NetGuardTaskState
  ) throws -> URLSessionDataTask {
    lock.lock()
    defer { lock.unlock() }
    guard !invalidated else {
      throw NetGuardHTTPFetchError.underlying(URLError(.cancelled))
    }
    let task = session.dataTask(with: request)
    delegate.register(task: task, initialState: initialState)
    task.resume()
    return task
  }
}

/// Bridges Swift cooperative task cancellation to an asynchronously created `URLSessionDataTask`
/// regardless of whether `onCancel` fires before or after `bind(_:delegate:)`.
final class NetGuardCancellationBox: @unchecked Sendable {
  private let lock = NSLock()
  private var task: URLSessionDataTask?
  private var cancelled = false

  func bind(_ createdTask: URLSessionDataTask, delegate: NetGuardSessionDelegate) {
    let shouldCancel = lock.withLock { () -> Bool in
      if cancelled {
        return true
      }
      task = createdTask
      return false
    }
    if shouldCancel {
      delegate.cancel(taskIdentifier: createdTask.taskIdentifier)
      createdTask.cancel()
    }
  }

  func cancel(delegate: NetGuardSessionDelegate) {
    let activeTask = lock.withLock { () -> URLSessionDataTask? in
      cancelled = true
      return task
    }
    if let activeTask {
      delegate.cancel(taskIdentifier: activeTask.taskIdentifier)
      activeTask.cancel()
    }
  }
}
