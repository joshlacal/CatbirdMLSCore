import CatbirdMLS
import Foundation
import Testing
@testable import CatbirdMLSCore

/// A failing backup flush is reported, without repeating itself on every chat action.
@Suite("MLS Backup Flush Failure Log Tests")
struct MLSBackupFlushFailureLogTests {
  private struct Failure: Error, CustomStringConvertible {
    let description: String
  }

  @Test("The first failure is reported")
  func firstFailureIsReported() {
    let log = MLSBackupFlushFailureLog()
    #expect(log.failed(Failure(description: "xrpc 404")) == .failure("xrpc 404"))
  }

  @Test("The same failure on the next attempts is not repeated")
  func repeatedFailureIsQuiet() {
    let log = MLSBackupFlushFailureLog()
    _ = log.failed(Failure(description: "xrpc 404"))
    #expect(log.failed(Failure(description: "xrpc 404")) == nil)
    #expect(log.failed(Failure(description: "xrpc 404")) == nil)
  }

  @Test("A different failure is reported")
  func changedFailureIsReported() {
    let log = MLSBackupFlushFailureLog()
    _ = log.failed(Failure(description: "xrpc 404"))
    #expect(log.failed(Failure(description: "xrpc 403")) == .failure("xrpc 403"))
  }

  @Test("A success after a failure is reported once, and the failure can be reported again later")
  func recoveryIsReportedOnce() {
    let log = MLSBackupFlushFailureLog()
    #expect(log.succeeded() == nil)
    _ = log.failed(Failure(description: "xrpc 404"))
    #expect(log.succeeded() == .recovered)
    #expect(log.succeeded() == nil)
    #expect(log.failed(Failure(description: "xrpc 404")) == .failure("xrpc 404"))
  }

  @Test("Each account's last outcome is kept for a status screen")
  func lastOutcomeIsKeptPerAccount() {
    let log = MLSBackupFlushFailureLog()
    let first = Date(timeIntervalSince1970: 10)
    let second = Date(timeIntervalSince1970: 20)
    #expect(log.lastOutcome(account: "did:plc:a") == nil)

    _ = log.failed(Failure(description: "xrpc 404"), account: "did:plc:a", at: first)
    #expect(log.lastOutcome(account: "did:plc:a") == MLSBackupFlushOutcome(failure: "xrpc 404", date: first))
    #expect(log.lastOutcome(account: "did:plc:b") == nil)

    // A repeated failure is not logged again, but its time still moves forward.
    #expect(log.failed(Failure(description: "xrpc 404"), account: "did:plc:a", at: second) == nil)
    #expect(log.lastOutcome(account: "did:plc:a")?.date == second)

    _ = log.succeeded(account: "did:plc:a", at: second)
    #expect(log.lastOutcome(account: "did:plc:a") == MLSBackupFlushOutcome(failure: nil, date: second))
  }

  @Test("One account's failure does not hide the same failure on another account")
  func failuresAreTrackedPerAccount() {
    let log = MLSBackupFlushFailureLog()
    #expect(log.failed(Failure(description: "xrpc 404"), account: "did:plc:a") == .failure("xrpc 404"))
    #expect(log.failed(Failure(description: "xrpc 404"), account: "did:plc:b") == .failure("xrpc 404"))
    #expect(log.succeeded(account: "did:plc:a") == .recovered)
    #expect(log.failed(Failure(description: "xrpc 404"), account: "did:plc:b") == nil)
  }

  @Test("Non-flushed reports never fabricate timestamps; .idleFresh clears stale zero-queue failures honestly")
  func recordFlushReportOnlyRecordsFlushedState() {
    let log = MLSBackupFlushFailureLog()
    let account = "did:plc:honestflush"
    let t1 = Date(timeIntervalSince1970: 100)
    let t2 = Date(timeIntervalSince1970: 200)
    let t3 = Date(timeIntervalSince1970: 300)
    let t4 = Date(timeIntervalSince1970: 400)
    let t5 = Date(timeIntervalSince1970: 500)

    // Fresh account: .notEstablished, .disabled, and .idleFresh must not fabricate "Completed".
    for state in [LabyrinthFlushState.notEstablished, .disabled, .idleFresh] {
      let report = LabyrinthFlushReport(state: state, flushedCount: 0)
      #expect(log.recordFlushReport(report, account: account, at: t1) == nil)
      #expect(log.lastOutcome(account: account) == nil)
    }

    // Fresh account that failed before any .flushed: .idleFresh clears the stale failure back to nil
    // without fabricating a fake "Completed" timestamp.
    let noPriorSuccessAccount = "did:plc:failedthenidle"
    #expect(log.failed(Failure(description: "stale peer leaf"), account: noPriorSuccessAccount, at: t1) == .failure("stale peer leaf"))
    #expect(
      log.recordFlushReport(LabyrinthFlushReport(state: .idleFresh, flushedCount: 0), account: noPriorSuccessAccount, at: t2)
        == .recovered
    )
    #expect(log.lastOutcome(account: noPriorSuccessAccount) == nil)

    // Real .flushed sync records a completion timestamp.
    let flushedReport = LabyrinthFlushReport(state: .flushed, flushedCount: 2)
    #expect(log.recordFlushReport(flushedReport, account: account, at: t2) == nil)
    #expect(log.lastOutcome(account: account) == MLSBackupFlushOutcome(failure: nil, date: t2))

    // Subsequent no-op reports preserve the prior genuine .flushed timestamp unchanged.
    for state in [LabyrinthFlushState.idleFresh, .notEstablished, .disabled] {
      let report = LabyrinthFlushReport(state: state, flushedCount: 0)
      #expect(log.recordFlushReport(report, account: account, at: t3) == nil)
      #expect(log.lastOutcome(account: account) == MLSBackupFlushOutcome(failure: nil, date: t2))
    }

    // After a failure, .notEstablished and .disabled do NOT clear the failure.
    #expect(log.failed(Failure(description: "xrpc 503"), account: account, at: t4) == .failure("xrpc 503"))
    for state in [LabyrinthFlushState.notEstablished, .disabled] {
      let report = LabyrinthFlushReport(state: state, flushedCount: 0)
      #expect(log.recordFlushReport(report, account: account, at: t5) == nil)
      #expect(log.lastOutcome(account: account) == MLSBackupFlushOutcome(failure: "xrpc 503", date: t4))
    }

    // .idleFresh confirms the archive is established, fresh, and has 0 pending items -> clears
    // the stale failure and restores the last genuine .flushed timestamp (t2), never fabricating t5.
    #expect(
      log.recordFlushReport(LabyrinthFlushReport(state: .idleFresh, flushedCount: 0), account: account, at: t5)
        == .recovered
    )
    #expect(log.lastOutcome(account: account) == MLSBackupFlushOutcome(failure: nil, date: t2))

    // A subsequent failure recovers to the new timestamp on .flushed.
    #expect(log.failed(Failure(description: "xrpc 503"), account: account, at: t4) == .failure("xrpc 503"))
    let recoveredReport = LabyrinthFlushReport(state: .flushed, flushedCount: 0)
    #expect(log.recordFlushReport(recoveredReport, account: account, at: t5) == .recovered)
    #expect(log.lastOutcome(account: account) == MLSBackupFlushOutcome(failure: nil, date: t5))
  }
}
