import Foundation

final class NetGuardSyncWaiter: @unchecked Sendable {
  private let lock = NSLock()
  private let semaphore = DispatchSemaphore(value: 0)
  private var completed = false
  private var result: Result<NetGuardHTTPResponse, any Error>?

  func finish(_ outcome: Result<NetGuardHTTPResponse, any Error>) {
    let shouldSignal = lock.withLock { () -> Bool in
      guard !completed else {
        return false
      }
      completed = true
      result = outcome
      return true
    }
    if shouldSignal {
      semaphore.signal()
    }
  }

  func wait(timeoutSeconds: TimeInterval) -> Result<NetGuardHTTPResponse, any Error>? {
    let nanos = Int64(max(1.0, NetGuardDNSResolver.boundedSeconds(timeoutSeconds) * 1_000_000_000.0))
    if semaphore.wait(timeout: .now() + .nanoseconds(Int(clamping: nanos))) == .timedOut {
      return lock.withLock {
        if completed, let result {
          return result
        }
        completed = true
        return nil
      }
    }
    return lock.withLock { result }
  }
}

enum NetGuardCompletionTarget {
  case async(CheckedContinuation<NetGuardHTTPResponse, any Error>)
  case sync(NetGuardSyncWaiter)

  func finish(_ outcome: Result<NetGuardHTTPResponse, any Error>) {
    switch self {
    case let .async(continuation):
      continuation.resume(with: outcome)
    case let .sync(waiter):
      waiter.finish(outcome)
    }
  }
}

struct NetGuardTaskState {
  let policy: NetGuardHTTPRequestPolicy
  let checksPeer: Bool
  let target: NetGuardCompletionTarget
  var redirects = 0
  var failure: NetGuardHTTPFetchError?
  var response: URLResponse?
  var mimeType: String
  var buffer = Data()
  var truncated = false
  var stoppedAtCap = false
  var completed = false
  var completionError: (any Error)?
  var peers: [NetGuardPeerObservation]?

  init(policy: NetGuardHTTPRequestPolicy, checksPeer: Bool, target: NetGuardCompletionTarget) {
    self.policy = policy
    self.checksPeer = checksPeer
    self.target = target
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

  func buildOutcome(task: URLSessionTask) -> Result<NetGuardHTTPResponse, any Error> {
    if let failure {
      return .failure(failure)
    }
    if let error = completionError, !truncated {
      return .failure(NetGuardHTTPFetchError.underlying(error))
    }
    if checksPeer, !NetGuardPeerObservation.allPublic(peers ?? []) {
      return .failure(NetGuardHTTPFetchError.blockedHost(task.originalRequest?.url?.host ?? ""))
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

final class NetGuardSessionDelegate: NSObject, URLSessionDataDelegate, @unchecked Sendable {
  private let trustDelegate: (any URLSessionDelegate)?
  private let guards: NetGuardSessionGuards?
  private let lock = NSLock()
  private var tasks: [Int: NetGuardTaskState] = [:]
  private let metricsFallbackQueue = DispatchQueue(label: "blue.catbird.netguard.bounded-url-session.metrics")

  init(trustDelegate: (any URLSessionDelegate)?, guards: NetGuardSessionGuards?) {
    self.trustDelegate = trustDelegate
    self.guards = guards
  }

  func register(
    task: URLSessionDataTask,
    policy: NetGuardHTTPRequestPolicy,
    checksPeer: Bool,
    target: NetGuardCompletionTarget
  ) {
    let taskID = task.taskIdentifier
    lock.withLock {
      tasks[taskID] = NetGuardTaskState(policy: policy, checksPeer: checksPeer, target: target)
    }
    if let deadline = policy.totalTimeout {
      scheduleTimeout(deadline, taskID: taskID, task: task)
    }
  }

  func remove(taskIdentifier: Int) {
    lock.withLock {
      _ = tasks.removeValue(forKey: taskIdentifier)
    }
  }

  func urlSession(
    _ session: URLSession,
    didReceive challenge: URLAuthenticationChallenge,
    completionHandler: @escaping @Sendable (URLSession.AuthChallengeDisposition, URLCredential?) -> Void
  ) {
    if let delegate = trustDelegate, let handle = delegate.urlSession(_:didReceive:completionHandler:) {
      handle(session, challenge, completionHandler)
    } else {
      completionHandler(.performDefaultHandling, nil)
    }
  }

  func urlSession(
    _: URLSession,
    task: URLSessionTask,
    willPerformHTTPRedirection response: HTTPURLResponse,
    newRequest request: URLRequest,
    completionHandler: @escaping @Sendable (URLRequest?) -> Void
  ) {
    let taskID = task.taskIdentifier
    let decision = lock.withLock { () -> (NetGuardRedirectPolicy, Int)? in
      guard var state = tasks[taskID] else {
        return nil
      }
      state.response = response
      state.redirects += 1
      let result = (state.policy.redirectPolicy, state.redirects)
      tasks[taskID] = state
      return result
    }
    guard let (redirectPolicy, count) = decision else {
      completionHandler(nil)
      return
    }
    handleRedirect(
      policy: redirectPolicy,
      count: count,
      request: request,
      task: task,
      completionHandler: completionHandler
    )
  }

  func urlSession(
    _: URLSession,
    dataTask: URLSessionDataTask,
    didReceive response: URLResponse,
    completionHandler: @escaping @Sendable (URLSession.ResponseDisposition) -> Void
  ) {
    let shouldCancel = lock.withLock {
      tasks[dataTask.taskIdentifier]?.recordResponse(response) ?? false
    }
    if shouldCancel {
      completionHandler(.cancel)
      dataTask.cancel()
    } else {
      completionHandler(.allow)
    }
  }

  func urlSession(_: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
    // Mutate in-place through Dictionary's `_modify` subscript so `state.buffer` stays uniquely
    // referenced and avoids O(N^2) Copy-on-Write reallocations per chunk.
    let shouldCancel = lock.withLock {
      tasks[dataTask.taskIdentifier]?.appendChunk(data) ?? false
    }
    if shouldCancel {
      dataTask.cancel()
    }
  }

  func urlSession(_: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
    guard let guards else {
      return
    }
    let observed = guards.peerObserver(metrics)
    lock.withLock {
      tasks[task.taskIdentifier]?.peers = observed
    }
    finishIfReady(task)
  }

  func urlSession(_: URLSession, task: URLSessionTask, didCompleteWithError error: (any Error)?) {
    let awaitingMetrics = lock.withLock { () -> Bool in
      guard tasks[task.taskIdentifier] != nil else {
        return false
      }
      tasks[task.taskIdentifier]?.completed = true
      if let error, tasks[task.taskIdentifier]?.stoppedAtCap == false {
        tasks[task.taskIdentifier]?.completionError = error
        if tasks[task.taskIdentifier]?.policy.oversizeBehavior == .truncate,
           tasks[task.taskIdentifier]?.buffer.isEmpty == false,
           tasks[task.taskIdentifier]?.failure == nil
        {
          tasks[task.taskIdentifier]?.truncated = true
        }
      }
      return tasks[task.taskIdentifier]?.checksPeer == true && tasks[task.taskIdentifier]?.peers == nil
    }

    if awaitingMetrics, let timeout = guards?.metricsTimeout {
      scheduleMetricsFallback(timeout, task: task)
    }
    finishIfReady(task)
  }

  private func scheduleTimeout(_ deadline: TimeInterval, taskID: Int, task: URLSessionDataTask) {
    DispatchQueue.global(qos: .utility).asyncAfter(
      deadline: .now() + NetGuardDNSResolver.boundedSeconds(deadline)
    ) { [weak self, weak task] in
      guard let self else {
        return
      }
      let timedOut = self.lock.withLock { () -> Bool in
        guard self.tasks[taskID]?.completed == false else {
          return false
        }
        if self.tasks[taskID]?.failure == nil {
          self.tasks[taskID]?.failure = .timedOut(seconds: deadline)
        }
        return true
      }
      if timedOut {
        task?.cancel()
      }
    }
  }

  private func scheduleMetricsFallback(_ timeout: TimeInterval, task: URLSessionTask) {
    metricsFallbackQueue.asyncAfter(
      deadline: .now() + NetGuardDNSResolver.boundedSeconds(timeout)
    ) { [weak self, weak task] in
      guard let self, let task else {
        return
      }
      self.lock.withLock {
        if self.tasks[task.taskIdentifier] != nil, self.tasks[task.taskIdentifier]?.peers == nil {
          self.tasks[task.taskIdentifier]?.peers = []
        }
      }
      self.finishIfReady(task)
    }
  }

  private func handleRedirect(
    policy: NetGuardRedirectPolicy,
    count: Int,
    request: URLRequest,
    task: URLSessionTask,
    completionHandler: @escaping @Sendable (URLRequest?) -> Void
  ) {
    switch policy {
    case .stopAndReturnResponse:
      completionHandler(nil)
    case let .follow(maxRedirects, validateHop):
      guard count <= maxRedirects else {
        completionHandler(nil)
        failTask(task, with: .tooManyRedirects)
        return
      }
      guard let url = request.url else {
        completionHandler(nil)
        failTask(task, with: .invalidURL)
        return
      }
      Task {
        do {
          _ = try await validateHop(url)
          var next = request
          next.httpShouldHandleCookies = false
          next.setValue(nil, forHTTPHeaderField: "Authorization")
          next.setValue(nil, forHTTPHeaderField: "Cookie")
          completionHandler(next)
        } catch let error as NetGuardHTTPFetchError {
          completionHandler(nil)
          self.failTask(task, with: error)
        } catch {
          completionHandler(nil)
          self.failTask(task, with: .underlying(error))
        }
      }
    }
  }

  private func failTask(_ task: URLSessionTask, with error: NetGuardHTTPFetchError) {
    lock.withLock {
      if tasks[task.taskIdentifier]?.failure == nil {
        tasks[task.taskIdentifier]?.failure = error
      }
    }
    task.cancel()
  }

  private func finishIfReady(_ task: URLSessionTask) {
    let state = lock.withLock { () -> NetGuardTaskState? in
      guard let current = tasks[task.taskIdentifier],
            current.completed,
            !current.checksPeer || current.peers != nil
      else {
        return nil
      }
      return tasks.removeValue(forKey: task.taskIdentifier)
    }
    guard let state else {
      return
    }
    state.target.finish(state.buildOutcome(task: task))
  }
}
