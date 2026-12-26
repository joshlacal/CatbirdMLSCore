import Foundation
import XCTest

/// Enforces wall-clock latency ratio assertions on local runs (or when explicitly opted in via
/// `CATBIRD_MLS_ENFORCE_PERF_TIMING=1`), while skipping the timing ratio check on shared CI
/// runners (`CI` set) where CPU contention dominates short simulated WAN delays.
func assertPerformanceTimingRatioIfEnabled(
  measured: Double,
  baseline: Double,
  maxRatio: Double,
  _ message: String,
  file: StaticString = #filePath,
  line: UInt = #line
) {
  let env = ProcessInfo.processInfo.environment
  guard env["CI"] == nil || env["CATBIRD_MLS_ENFORCE_PERF_TIMING"] == "1" else {
    return
  }
  XCTAssertLessThan(measured, baseline * maxRatio, message, file: file, line: line)
}
