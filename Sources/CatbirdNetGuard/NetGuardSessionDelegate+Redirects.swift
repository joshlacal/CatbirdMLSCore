import Foundation
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

extension NetGuardSessionDelegate {
  struct RedirectContext: Sendable {
    let policy: NetGuardHTTPRequestPolicy
    let count: Int
    let registeredAt: UInt64
  }

  private static let strippedRedirectHeaders: Set<String> = ["authorization", "cookie", "dpop", "proxy-authorization"]

  func prepareRedirectRequest(
    url: URL,
    context: RedirectContext,
    request: URLRequest,
    taskID: Int,
    validateHop: @Sendable (URL) async throws -> URL
  ) async throws -> URLRequest? {
    let validatedURL = try await validateHop(url)
    var next = request
    next.url = validatedURL
    next.httpShouldHandleCookies = false
    Self.stripSensitiveRedirectHeaders(from: &next)

    let isExempt = NetGuardFirstPartyExemption.covers(validatedURL, hosts: context.policy.exemptHosts)
    let shouldCheckPeer = !isExempt && guards != nil
    if shouldCheckPeer, let guards {
      let (hopTimeout, timeoutError) = try Self.redirectTimeoutBudget(
        totalTimeout: context.policy.totalTimeout,
        registeredAt: context.registeredAt,
        requestTimeout: next.timeoutInterval
      )
      try await guards.validateHost(
        of: next,
        within: hopTimeout,
        timeoutError: timeoutError
      )
    }

    let shouldContinue = recordFollowedRedirect(
      taskID: taskID,
      host: validatedURL.host,
      enablesPeerCheck: shouldCheckPeer
    )
    return shouldContinue ? next : nil
  }

  static func mapGuardError(_ error: NetGuardError) -> NetGuardHTTPFetchError {
    switch error {
    case let .blockedHost(host):
      .blockedHost(host)
    case .missingHost:
      .missingHost
    case .unresolvableHost:
      .unresolvableHost
    }
  }

  private func recordFollowedRedirect(
    taskID: Int,
    host: String?,
    enablesPeerCheck: Bool
  ) -> Bool {
    lock.withLock {
      guard var state = tasks[taskID],
            !state.completed,
            !state.cancelledByCaller,
            state.failure == nil
      else {
        return false
      }
      if let host, !host.isEmpty {
        state.activeHost = host
      }
      if enablesPeerCheck {
        state.checksPeer = true
      }
      tasks[taskID] = state
      return true
    }
  }

  private static func stripSensitiveRedirectHeaders(from request: inout URLRequest) {
    if let fields = request.allHTTPHeaderFields {
      for key in fields.keys where strippedRedirectHeaders.contains(key.lowercased()) {
        request.setValue(nil, forHTTPHeaderField: key)
      }
    }
    request.setValue(nil, forHTTPHeaderField: "Authorization")
    request.setValue(nil, forHTTPHeaderField: "Cookie")
    request.setValue(nil, forHTTPHeaderField: "DPoP")
    request.setValue(nil, forHTTPHeaderField: "Proxy-Authorization")
  }

  private static func redirectTimeoutBudget(
    totalTimeout: TimeInterval?,
    registeredAt: UInt64,
    requestTimeout: TimeInterval
  ) throws -> (TimeInterval, NetGuardHTTPFetchError) {
    if let totalTimeout {
      let now = DispatchTime.now().uptimeNanoseconds
      let elapsed = now >= registeredAt ? now - registeredAt : 0
      let remaining = NetGuardDNSResolver.remainingBudget(total: totalTimeout, elapsedNanoseconds: elapsed)
      guard remaining > 0 else {
        throw NetGuardHTTPFetchError.timedOut(seconds: totalTimeout)
      }
      return (remaining, .timedOut(seconds: totalTimeout))
    }
    return (requestTimeout, .timedOut(seconds: requestTimeout))
  }
}
