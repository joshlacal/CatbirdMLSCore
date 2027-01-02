import Foundation
#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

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

final class NetGuardSessionDelegate: NSObject, URLSessionDataDelegate, @unchecked Sendable {
  private let trustDelegate: (any URLSessionDelegate)?
  private let onDidBecomeInvalid: @Sendable () -> Void
  let guards: NetGuardSessionGuards?
  let lock = NSLock()
  var tasks: [Int: NetGuardTaskState] = [:]
  private let metricsFallbackQueue = DispatchQueue(label: "blue.catbird.netguard.bounded-url-session.metrics")

  init(
    trustDelegate: (any URLSessionDelegate)?,
    guards: NetGuardSessionGuards?,
    onDidBecomeInvalid: @escaping @Sendable () -> Void = {}
  ) {
    self.trustDelegate = trustDelegate
    self.guards = guards
    self.onDidBecomeInvalid = onDidBecomeInvalid
  }

  func register(
    task: URLSessionDataTask,
    initialState: NetGuardTaskState
  ) {
    let taskID = task.taskIdentifier
    lock.withLock {
      tasks[taskID] = initialState
    }
    if let deadline = initialState.policy.totalTimeout {
      scheduleTimeout(deadline, taskID: taskID, task: task)
    }
  }

  func remove(taskIdentifier: Int) {
    lock.withLock { _ = tasks.removeValue(forKey: taskIdentifier) }
  }

  func cancel(taskIdentifier: Int) {
    lock.withLock { tasks[taskIdentifier]?.cancelledByCaller = true }
  }

  func urlSession(_: URLSession, didBecomeInvalidWithError error: (any Error)?) {
    onDidBecomeInvalid()
    let pendingStates: [NetGuardTaskState] = lock.withLock {
      let drained = Array(tasks.values)
      tasks.removeAll()
      return drained
    }
    let terminalError: any Error = error ?? URLError(.cancelled)
    for state in pendingStates {
      if state.cancelledByCaller {
        state.target.finish(.failure(CancellationError()))
      } else if let failure = state.failure {
        state.target.finish(.failure(failure))
      } else {
        state.target.finish(.failure(NetGuardHTTPFetchError.underlying(terminalError)))
      }
    }
  }

  #if canImport(Darwin)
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
  #endif

  func urlSession(
    _: URLSession,
    task: URLSessionTask,
    willPerformHTTPRedirection response: HTTPURLResponse,
    newRequest request: URLRequest,
    completionHandler: @escaping @Sendable (URLRequest?) -> Void
  ) {
    let taskID = task.taskIdentifier
    let context = lock.withLock { () -> RedirectContext? in
      guard var state = tasks[taskID] else {
        return nil
      }
      state.response = response
      state.redirects += 1
      let result = RedirectContext(
        policy: state.policy,
        count: state.redirects,
        registeredAt: state.registeredAt
      )
      tasks[taskID] = state
      return result
    }
    guard let context else {
      completionHandler(nil)
      return
    }
    handleRedirect(context: context, request: request, task: task, completionHandler: completionHandler)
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
    let shouldCancel = lock.withLock { tasks[dataTask.taskIdentifier]?.appendChunk(data) ?? false }
    if shouldCancel {
      dataTask.cancel()
    }
  }

  func urlSession(_: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
    guard let guards else {
      return
    }
    let observed = guards.peerObserver(metrics)
    lock.withLock { tasks[task.taskIdentifier]?.peers = observed }
    finishIfReady(task)
  }

  func urlSession(_: URLSession, task: URLSessionTask, didCompleteWithError error: (any Error)?) {
    let awaitingMetrics = lock.withLock { tasks[task.taskIdentifier]?.markCompleted(error: error) ?? false }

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
    context: RedirectContext,
    request: URLRequest,
    task: URLSessionTask,
    completionHandler: @escaping @Sendable (URLRequest?) -> Void
  ) {
    switch context.policy.redirectPolicy {
    case .stopAndReturnResponse:
      completionHandler(nil)
    case let .follow(maxRedirects, validateHop):
      guard context.count <= maxRedirects else {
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
          let next = try await self.prepareRedirectRequest(
            url: url,
            context: context,
            request: request,
            taskID: task.taskIdentifier,
            validateHop: validateHop
          )
          completionHandler(next)
        } catch let error as NetGuardHTTPFetchError {
          completionHandler(nil)
          self.failTask(task, with: error)
        } catch let error as NetGuardError {
          completionHandler(nil)
          self.failTask(task, with: Self.mapGuardError(error))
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
