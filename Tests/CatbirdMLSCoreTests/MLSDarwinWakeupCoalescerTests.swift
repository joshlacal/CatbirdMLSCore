import CatbirdMLS
@testable import CatbirdMLSCore
import Dispatch
import Foundation
import Testing

@Suite("MLS Darwin Push Wakeup Coalescer")
struct MLSDarwinWakeupCoalescerTests {
  private final class WakeupProbe: @unchecked Sendable {
    private let lock = NSLock()
    private var activeCount = 0
    private var maxConcurrentCount = 0
    private var totalRuns = 0
    private var heldPasses: Set<Int> = []
    private var passOutcomes: [Int: Error] = [:]
    private var recordedFailures: [Error] = []
    private var handleClosed = false
    private let startedSemaphore = DispatchSemaphore(value: 0)
    private let releaseSemaphore = DispatchSemaphore(value: 0)
    private let completedSemaphore = DispatchSemaphore(value: 0)

    var maxConcurrent: Int {
      lock.withLock { maxConcurrentCount }
    }

    var runs: Int {
      lock.withLock { totalRuns }
    }

    var failures: [Error] {
      lock.withLock { recordedFailures }
    }

    var isHandleClosed: Bool {
      get { lock.withLock { handleClosed } }
      set { lock.withLock { handleClosed = newValue } }
    }

    func holdPass(_ passNumber: Int) {
      lock.withLock { _ = heldPasses.insert(passNumber) }
    }

    func failPass(_ passNumber: Int, with error: Error) {
      lock.withLock { passOutcomes[passNumber] = error }
    }

    func recordFailure(_ error: Error) {
      lock.withLock { recordedFailures.append(error) }
    }

    func releaseHeldPass() {
      releaseSemaphore.signal()
    }

    func waitForPassStart(timeout: DispatchTime = .now() + .seconds(3)) -> Bool {
      startedSemaphore.wait(timeout: timeout) == .success
    }

    func waitForPassCompletion(timeout: DispatchTime = .now() + .seconds(3)) -> Bool {
      completedSemaphore.wait(timeout: timeout) == .success
    }

    func runPass() throws {
      let (shouldHold, injectedError): (Bool, Error?) = lock.withLock {
        totalRuns += 1
        activeCount += 1
        maxConcurrentCount = max(maxConcurrentCount, activeCount)
        let current = totalRuns
        return (heldPasses.remove(current) != nil, passOutcomes.removeValue(forKey: current))
      }
      startedSemaphore.signal()
      defer {
        lock.withLock { activeCount -= 1 }
        completedSemaphore.signal()
      }
      if shouldHold {
        _ = releaseSemaphore.wait(timeout: .now() + .seconds(3))
      }
      if let injectedError {
        throw injectedError
      }
    }
  }

  @Test("Burst during an active pass coalesces to single-flight plus at most one trailing pass")
  func burstCoalescesToSingleFlightAndOneTrailingPass() {
    let probe = WakeupProbe()
    probe.holdPass(1)
    let coalescer = MLSDarwinPushWakeupCoalescer { probe.recordFailure($0) }
    let queue = DispatchQueue(label: "test.darwin.coalescer.burst", attributes: .concurrent)

    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    #expect(probe.waitForPassStart())

    DispatchQueue.concurrentPerform(iterations: 24) { _ in
      coalescer.schedule(
        on: queue,
        isHandleClosed: { probe.isHandleClosed },
        perform: { try probe.runPass() }
      )
    }
    #expect(probe.runs == 1)
    #expect(probe.maxConcurrent == 1)

    probe.releaseHeldPass()
    #expect(probe.waitForPassCompletion())
    #expect(probe.waitForPassStart())
    #expect(probe.waitForPassCompletion())

    // Drain queue barrier to ensure no 3rd pass was queued.
    queue.sync(flags: .barrier) {}
    #expect(probe.runs == 2)
    #expect(probe.maxConcurrent == 1)
    #expect(probe.failures.isEmpty)
  }

  @Test("Wakeups queued before the worker begins execute as a single pass")
  func preStartBurstRunsOnce() {
    let probe = WakeupProbe()
    let coalescer = MLSDarwinPushWakeupCoalescer { probe.recordFailure($0) }
    let queue = DispatchQueue(label: "test.darwin.coalescer.prestart", attributes: .concurrent)
    queue.suspend()

    for _ in 0 ..< 12 {
      coalescer.schedule(
        on: queue,
        isHandleClosed: { probe.isHandleClosed },
        perform: { try probe.runPass() }
      )
    }
    queue.resume()

    #expect(probe.waitForPassStart())
    #expect(probe.waitForPassCompletion())
    queue.sync(flags: .barrier) {}
    #expect(probe.runs == 1)
    #expect(probe.maxConcurrent == 1)
  }

  @Test("Sync failures are observed and logged without dropping the trailing pass")
  func failureIsObservedAndDoesNotDropTrailingPass() {
    let probe = WakeupProbe()
    let syncError = CatbirdMLS.MlsError.SyncIncomplete(
      message: "sync incomplete (1 applied): conversation 11111111-2222-4333-8444-555555555555: RateLimited"
    )
    probe.holdPass(1)
    probe.failPass(1, with: syncError)
    let coalescer = MLSDarwinPushWakeupCoalescer { probe.recordFailure($0) }
    let queue = DispatchQueue(label: "test.darwin.coalescer.failure", attributes: .concurrent)

    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    #expect(probe.waitForPassStart())

    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    probe.releaseHeldPass()

    #expect(probe.waitForPassCompletion())
    #expect(probe.waitForPassStart())
    #expect(probe.waitForPassCompletion())
    queue.sync(flags: .barrier) {}

    #expect(probe.runs == 2)
    #expect(probe.failures.count == 1)
    #expect(MLSDarwinPushWakeupCoalescer.errorCaseName(probe.failures[0]) == "SyncIncomplete")
  }

  @Test("Suspension cancels any queued trailing pass and resumes cleanly afterward")
  func suspensionDropsTrailingPassAndResumes() {
    let probe = WakeupProbe()
    probe.holdPass(1)
    let coalescer = MLSDarwinPushWakeupCoalescer { probe.recordFailure($0) }
    let queue = DispatchQueue(label: "test.darwin.coalescer.suspend", attributes: .concurrent)

    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    #expect(probe.waitForPassStart())

    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    coalescer.setSuspended(true)
    probe.releaseHeldPass()
    #expect(probe.waitForPassCompletion())
    queue.sync(flags: .barrier) {}
    #expect(probe.runs == 1)

    // Ignored while suspended.
    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    queue.sync(flags: .barrier) {}
    #expect(probe.runs == 1)

    // Works again after resuming.
    coalescer.setSuspended(false)
    coalescer.schedule(
      on: queue,
      isHandleClosed: { probe.isHandleClosed },
      perform: { try probe.runPass() }
    )
    #expect(probe.waitForPassStart())
    #expect(probe.waitForPassCompletion())
    #expect(probe.runs == 2)
  }
}
