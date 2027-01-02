import Foundation
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

/// Pre-connect DNS and connected-peer verification guards for a `NetGuardBoundedSession`.
public struct NetGuardSessionGuards: Sendable {
  public enum ResolverKind: Sendable {
    case sync(NetGuardSyncResolver)
    case async(NetGuardAsyncResolver)
  }

  public var resolver: ResolverKind
  public var peerObserver: NetGuardPeerObserver
  /// How long to wait for task metrics after completion before treating the peer as unknown.
  public var metricsTimeout: TimeInterval

  public static let system = NetGuardSessionGuards(
    resolver: .sync(NetGuardDNSResolver.systemResolveSync),
    peerObserver: NetGuardPeerObservation.observations(from:),
    metricsTimeout: 2
  )

  public static let cachedSystem = NetGuardSessionGuards(
    resolver: .async { try await NetGuardDNSResolutionCache.shared.resolve($0, using: NetGuardDNSResolver.systemResolve) },
    peerObserver: NetGuardPeerObservation.observations(from:),
    metricsTimeout: 2
  )

  public init(
    resolver: ResolverKind = .sync(NetGuardDNSResolver.systemResolveSync),
    peerObserver: @escaping NetGuardPeerObserver = NetGuardPeerObservation.observations(from:),
    metricsTimeout: TimeInterval = 2
  ) {
    self.resolver = resolver
    self.peerObserver = peerObserver
    self.metricsTimeout = metricsTimeout
  }

  public func validateHostSync(of request: URLRequest) throws {
    guard let host = request.url?.host, !host.isEmpty else {
      throw NetGuardError.missingHost
    }
    switch resolver {
    case let .sync(syncResolver):
      try NetGuardDNSResolver.validateResolvedHostSync(host, resolver: syncResolver)
    case .async:
      preconditionFailure("NetGuardSessionGuards.validateHostSync requires a synchronous resolver")
    }
  }

  public func validateHostSync(
    of request: URLRequest,
    within timeout: TimeInterval,
    timeoutError: any Error
  ) throws {
    try NetGuardDeadlineRace.runSync(timeout: timeout, timeoutError: timeoutError) {
      try self.validateHostSync(of: request)
    }
  }

  public func validateHost(
    of request: URLRequest,
    within timeout: TimeInterval,
    timeoutError: any Error
  ) async throws {
    guard let host = request.url?.host, !host.isEmpty else {
      throw NetGuardError.missingHost
    }
    switch resolver {
    case let .sync(syncResolver):
      try await NetGuardDeadlineRace.runAsync(timeout: timeout, timeoutError: timeoutError) {
        try NetGuardDNSResolver.validateResolvedHostSync(host, resolver: syncResolver)
      }
    case let .async(asyncResolver):
      try await NetGuardDeadlineRace.runAsync(timeout: timeout, timeoutError: timeoutError) {
        try await NetGuardDNSResolver.validateResolvedHost(host, resolver: asyncResolver)
      }
    }
  }
}

/// Ephemeral bounded `URLSession` core supporting configurable redirect policies, `.fail`/`.truncate`
/// oversize handling, optional MIME checks, first-party host exemptions, custom TLS trust delegate
/// forwarding, connected-peer verification, and both async and synchronous (`performSync`) execution.
public final class NetGuardBoundedSession: @unchecked Sendable {
  private let sessionDelegate: NetGuardSessionDelegate
  private let delegateQueue: OperationQueue
  private let invalidation = NetGuardInvalidationState()
  public let underlyingSession: URLSession
  public let guards: NetGuardSessionGuards?

  public init(
    configuration: URLSessionConfiguration = .ephemeral,
    protocolClasses: [AnyClass]? = nil,
    trustDelegate: (any URLSessionDelegate)? = nil,
    guards: NetGuardSessionGuards? = .system
  ) {
    self.guards = guards
    let invalidationState = invalidation
    let delegate = NetGuardSessionDelegate(
      trustDelegate: trustDelegate,
      guards: guards,
      onDidBecomeInvalid: { invalidationState.markInvalidated() }
    )
    let underlyingQueue = DispatchQueue(
      label: "blue.catbird.netguard.bounded-url-session",
      qos: .userInitiated,
      attributes: .concurrent
    )
    let queue = OperationQueue()
    queue.name = "blue.catbird.netguard.bounded-url-session"
    queue.qualityOfService = .userInitiated
    queue.underlyingQueue = underlyingQueue

    configuration.httpCookieStorage = nil
    configuration.urlCredentialStorage = nil
    configuration.httpShouldSetCookies = false
    configuration.httpCookieAcceptPolicy = .never
    configuration.urlCache = nil
    configuration.requestCachePolicy = .reloadIgnoringLocalAndRemoteCacheData
    if let protocolClasses {
      configuration.protocolClasses = protocolClasses
    }

    sessionDelegate = delegate
    delegateQueue = queue
    underlyingSession = URLSession(configuration: configuration, delegate: delegate, delegateQueue: queue)
  }

  /// Cancels outstanding requests and shuts the session down. Later `perform` and `performSync`
  /// calls throw `NetGuardHTTPFetchError.underlying(URLError(.cancelled))`.
  public func invalidateAndCancel() {
    guard invalidation.markInvalidated() else { return }
    underlyingSession.invalidateAndCancel()
  }

  /// Executes a bounded async HTTP request.
  public func perform(
    _ request: URLRequest,
    policy: NetGuardHTTPRequestPolicy,
    validateInitialHop: (@Sendable (URL) async throws -> URL)? = nil
  ) async throws -> NetGuardHTTPResponse {
    precondition(policy.maximumBytes > 0, "maximumBytes must be positive")
    try invalidation.ensureValid()
    let started = DispatchTime.now().uptimeNanoseconds
    let activeGuards = activeGuards(for: request, exemptHosts: policy.exemptHosts)
    let validatedRequest = try await prepareAsyncRequest(
      request,
      policy: policy,
      activeGuards: activeGuards,
      validateInitialHop: validateInitialHop
    )
    let transferTimeout = try computeRemainingTimeout(totalTimeout: policy.totalTimeout, started: started)
    var effectivePolicy = policy
    effectivePolicy.totalTimeout = transferTimeout

    try Task.checkCancellation()
    try invalidation.ensureValid()
    let cancelBox = NetGuardCancellationBox()
    let checksPeer = activeGuards != nil
    do {
      let response = try await withTaskCancellationHandler {
        try await withCheckedThrowingContinuation { continuation in
          do {
            let initialState = NetGuardTaskState(
              policy: effectivePolicy,
              checksPeer: checksPeer,
              target: .async(continuation)
            )
            let task = try invalidation.startDataTask(
              on: underlyingSession,
              with: validatedRequest,
              delegate: sessionDelegate,
              initialState: initialState
            )
            cancelBox.bind(task, delegate: sessionDelegate)
          } catch {
            continuation.resume(throwing: error)
          }
        }
      } onCancel: {
        cancelBox.cancel(delegate: sessionDelegate)
      }
      try Task.checkCancellation()
      return response
    } catch {
      try Task.checkCancellation()
      throw error
    }
  }

  /// Synchronously executes a bounded HTTP request on `URLSession`'s dedicated `OperationQueue`,
  /// without blocking the main thread or spawning Swift cooperative `Task`s.
  public func performSync(
    _ request: URLRequest,
    policy: NetGuardHTTPRequestPolicy,
    timeoutSeconds: TimeInterval
  ) throws -> NetGuardHTTPResponse {
    precondition(!Thread.isMainThread, "NetGuardBoundedSession.performSync must never block the main thread")
    precondition(policy.maximumBytes > 0, "maximumBytes must be positive")
    precondition(timeoutSeconds > 0, "timeoutSeconds must be positive")
    try invalidation.ensureValid()

    let started = DispatchTime.now().uptimeNanoseconds
    let activeGuards = activeGuards(for: request, exemptHosts: policy.exemptHosts)
    if let activeGuards {
      try activeGuards.validateHostSync(
        of: request,
        within: timeoutSeconds,
        timeoutError: NetGuardHTTPFetchError.timedOut(seconds: timeoutSeconds)
      )
    }
    let remaining = NetGuardDNSResolver.remainingBudget(
      total: timeoutSeconds,
      elapsedNanoseconds: DispatchTime.now().uptimeNanoseconds - started
    )
    guard remaining > 0 else {
      throw NetGuardHTTPFetchError.timedOut(seconds: timeoutSeconds)
    }

    let waiter = NetGuardSyncWaiter()
    let initialState = NetGuardTaskState(
      policy: policy,
      checksPeer: activeGuards != nil,
      target: .sync(waiter)
    )
    let task = try invalidation.startDataTask(
      on: underlyingSession,
      with: request,
      delegate: sessionDelegate,
      initialState: initialState
    )

    guard let outcome = waiter.wait(timeoutSeconds: remaining) else {
      sessionDelegate.remove(taskIdentifier: task.taskIdentifier)
      task.cancel()
      throw NetGuardHTTPFetchError.timedOut(seconds: timeoutSeconds)
    }
    return try outcome.get()
  }

  private func activeGuards(for request: URLRequest, exemptHosts: Set<String>) -> NetGuardSessionGuards? {
    guard let guards, !NetGuardFirstPartyExemption.covers(request.url, hosts: exemptHosts) else {
      return nil
    }
    return guards
  }

  private func prepareAsyncRequest(
    _ request: URLRequest,
    policy: NetGuardHTTPRequestPolicy,
    activeGuards: NetGuardSessionGuards?,
    validateInitialHop: (@Sendable (URL) async throws -> URL)?
  ) async throws -> URLRequest {
    if let validateInitialHop {
      guard let url = request.url else {
        throw NetGuardHTTPFetchError.invalidURL
      }
      let timeout = policy.totalTimeout ?? request.timeoutInterval
      let validatedURL = try await NetGuardDeadlineRace.runAsync(
        timeout: timeout,
        timeoutError: NetGuardHTTPFetchError.timedOut(seconds: timeout)
      ) {
        try await validateInitialHop(url)
      }
      try Task.checkCancellation()
      var updated = request
      updated.url = validatedURL
      return updated
    }

    if let activeGuards {
      let timeout = policy.totalTimeout ?? request.timeoutInterval
      try await activeGuards.validateHost(
        of: request,
        within: timeout,
        timeoutError: NetGuardHTTPFetchError.timedOut(seconds: timeout)
      )
      try Task.checkCancellation()
    }
    return request
  }

  private func computeRemainingTimeout(totalTimeout: TimeInterval?, started: UInt64) throws -> TimeInterval? {
    guard let totalTimeout else {
      return nil
    }
    let remaining = NetGuardDNSResolver.remainingBudget(
      total: totalTimeout,
      elapsedNanoseconds: DispatchTime.now().uptimeNanoseconds - started
    )
    guard remaining > 0 else {
      throw NetGuardHTTPFetchError.timedOut(seconds: totalTimeout)
    }
    return remaining
  }
}
