# Adaptive Relay Timeout Architecture

**Author**: Engineering Team  
**Date**: 2025-11-10  
**Status**: Validated - Ready for Implementation

## Problem Statement

ngit currently uses fixed timeouts (3s connection, 7s fetch) when querying nostr relays. This approach has two issues:

1. **Too aggressive**: Fast relays succeed, but slower (yet functional) relays timeout unnecessarily
2. **Too lenient**: When all relays are slow, users wait the full timeout on each before failing

**Goal**: Start with generous timeouts (60s) but switch to aggressive timeouts (7s) as soon as ANY relay succeeds, giving slow relays a fair chance while keeping overall latency low when fast relays are available.

## Architecture Overview

### Core Concept

Use **shared cancellation state** to coordinate timeout behavior across parallel relay operations:

```mermaid
graph TD
    A[fetch_all starts] --> B[Create Arc Notify signal]
    B --> C[Launch 15 parallel relay tasks]
    C --> D1[Relay 1: 60s timeout]
    C --> D2[Relay 2: 60s timeout]
    C --> D3[Relay N: 60s timeout]
    
    D1 --> E1{Completes?}
    D2 --> E2{Completes?}
    D3 --> E3{Completes?}
    
    E1 -->|Success| F[Trigger notify_waiters]
    E2 -->|Success| F
    E3 -->|Success| F
    
    F --> G[Other relays receive signal]
    G --> H[Switch to 7s timeout]
    H --> I[Complete or timeout quickly]
    
    E1 -->|Timeout| J[Return error]
    E2 -->|Timeout| J
    E3 -->|Timeout| J
```

### Key Components

1. **Shared State**: `Arc<tokio::sync::Notify>` 
   - Created in [`fetch_all()`](../src/lib/client.rs:408)
   - Cloned to each relay task
   - Triggered when first relay succeeds

2. **Task Wrapper**: Three-armed `tokio::select!`
   ```rust
   tokio::select! {
       // Main operation
       result = fetch_all_from_relay(...) => {
           if result.is_ok() {
               first_success.notify_waiters();
           }
           result
       }
       // Initial timeout (60s)
       _ = tokio::time::sleep(Duration::from_secs(60)) => {
           Err(anyhow!("timeout"))
       }
       // Switch to short timeout when first succeeds
       _ = first_success.notified() => {
           tokio::time::timeout(
               Duration::from_secs(7),
               fetch_all_from_relay(...)
           ).await
       }
   }
   ```

3. **Single Timeout Point**: 
   - Remove separate connection/fetch timeouts
   - Total operation timeout at `tokio::select!` level
   - Simplifies timeout logic in [`get_events_of()`](../src/lib/client.rs:661)

## Validation Strategy

We created comprehensive tests in [`tests/relay_cancellation_test.rs`](../tests/relay_cancellation_test.rs:1) to validate critical assumptions:

### Test Coverage (7/7 Passing ✅)

1. **Connection Cancellation** (`test_connect_cancellation_with_timeout`)
   - Validates `try_connect()` can be safely dropped mid-execution
   - Confirms no hanging TCP connections
   - Verifies relay object remains valid after timeout

2. **Fetch Cancellation - No Connection** (`test_fetch_cancellation_with_timeout`)
   - Tests cancellation during connection establishment
   - Validates error handling for unreachable relays

3. **Fetch Cancellation - With Active Connection** (`test_fetch_events_cancellation_with_mock_relay`) ⭐
   - **Critical test**: Uses mock relay to establish real connection
   - Cancels `fetch_events()` mid-stream while events are flowing
   - Confirms subscription cleanup and connection closure
   - Validates relay reusability after cancellation

4. **tokio::select! Pattern** (`test_select_pattern_for_relay_operations`)
   - Validates recommended cancellation pattern
   - Ensures timeout arm wins races correctly

5. **Concurrent Cancellations** (`test_multiple_concurrent_cancellations`)
   - Tests multiple simultaneous relay cancellations
   - Validates no race conditions or deadlocks

6. **Clean Exit** (`test_clean_exit_after_cancellation`)
   - Confirms process terminates without hanging
   - Validates no background tasks prevent shutdown

7. **Adaptive Pattern Simulation** (`test_adaptive_timeout_pattern`)
   - Integration test of the proposed architecture
   - Validates timeout adjustment logic

### Key Findings

✅ **Futures are safely cancellable** - Rust async drop semantics work correctly  
✅ **No manual cleanup needed** - WebSocket/subscription cleanup is automatic  
✅ **No resource leaks** - Memory, connections, and tasks clean up properly  
✅ **Process exits cleanly** - No orphaned background tasks  
✅ **Relay objects remain valid** - Can be reused immediately after timeout  
✅ **Active connections close properly** - Mid-stream cancellation works safely

### Why This Works

- **Tokio Runtime**: Implements proper future cancellation via Drop trait
- **nostr-sdk Design**: Built on async/await primitives that respect cancellation
- **WebSocket Layer**: Underlying library (tungstenite) handles connection cleanup via async drop
- **Rust Ownership**: Ensures all resources cleaned up when futures dropped

## Implementation Plan

### Phase 1: Update Constants and Shared State

**File**: [`src/lib/client.rs`](../src/lib/client.rs:1)

1. Replace timeout constants:
   ```rust
   // OLD:
   static CONNECTION_TIMEOUT: u64 = 3;
   static GET_EVENTS_TIMEOUT: u64 = 7;
   
   // NEW:
   static LONG_TIMEOUT: u64 = 60;
   static SHORT_TIMEOUT: u64 = 7;
   ```

2. Create cancellation signal in [`fetch_all()`](../src/lib/client.rs:408):
   ```rust
   let first_success = Arc::new(tokio::sync::Notify::new());
   ```

### Phase 2: Modify Task Execution

**File**: [`src/lib/client.rs`](../src/lib/client.rs:437-516)

3. Update task closure to wrap [`fetch_all_from_relay()`](../src/lib/client.rs:498) call:
   ```rust
   let first_success_clone = first_success.clone();
   
   .map(|request| async move {
       let timeout_duration = Duration::from_secs(LONG_TIMEOUT);
       
       tokio::select! {
           result = self.fetch_all_from_relay(...) => {
               if result.is_ok() {
                   first_success_clone.notify_waiters();
               }
               result
           }
           _ = tokio::time::sleep(timeout_duration) => {
               Err(anyhow!("timeout"))
           }
           _ = first_success_clone.notified() => {
               // Retry with short timeout
               match tokio::time::timeout(
                   Duration::from_secs(SHORT_TIMEOUT),
                   self.fetch_all_from_relay(...)
               ).await {
                   Ok(result) => result,
                   Err(_) => Err(anyhow!("short timeout"))
               }
           }
       }
   })
   ```

### Phase 3: Simplify Internal Timeout Logic

**File**: [`src/lib/client.rs`](../src/lib/client.rs:661-700)

4. Modify [`get_events_of()`](../src/lib/client.rs:661):
   - Remove `Duration` parameters from function signature
   - Remove internal `fetch_events()` timeout logic
   - Let outer `tokio::select!` handle all timing
   ```rust
   // Simplified - no timeout parameter
   async fn get_events_of(
       relay: &nostr_sdk::Relay,
       filters: Vec<nostr::Filter>,
       pb: &Option<ProgressBar>,
   ) -> Result<Vec<Event>>
   ```

5. Update all [`get_events_of()`](../src/lib/client.rs:617) call sites to remove timeout arguments

### Phase 4: Testing and Validation

6. Run existing test suite:
   ```bash
   cargo test
   cargo test --test relay_cancellation_test
   ```

7. Add integration test for adaptive timeout behavior:
   - Create test with mix of fast and sl slow relays
   - Verify fast relay completes with long timeout
   - Confirm slow relays switch to short timeout
   - Validate overall completion time is optimal

8. Test real-world scenarios:
   - All relays fast → completes quickly with any relay
   - Mix of fast/slow → fast relay succeeds, slow relays timeout
   - All relays slow → waits full 60s before failing
   - All relays unreachable → fails after 60s

## Rollout Strategy

### Stage 1: Implementation (Code mode)
- Implement changes in order listed above
- Ensure all tests pass
- Run `cargo clippy` for additional validation

### Stage 2: Review
- Code review focusing on timeout logic
- Verify no regressions in existing functionality
- Confirm cancellation behavior works as expected

### Stage 3: Testing
- Manual testing with various relay configurations
- Performance testing to measure latency improvements
- Edge case testing (network interruptions, etc.)

## Success Criteria

- ✅ All existing tests pass
- ✅ New cancellation tests pass (7/7)
- ✅ Slow relays get fair chance with 60s initial timeout
- ✅ Fast relays trigger quick 7s timeout for others
- ✅ No hanging connections or resource leaks
- ✅ Clean process termination
- ✅ User experience improves (faster overall response)

## Risks and Mitigations

| Risk | Impact | Mitigation |
|------|--------|------------|
| Future cancellation breaks in edge case | High | Comprehensive test coverage validates all scenarios |
| Resource leak on cancellation | High | Validated via tests and Rust's ownership model |
| Race condition in signal trigger | Medium | `Arc<Notify>` provides thread-safe coordination |
| Regression in existing functionality | Medium | Full test suite run before merge |

## Future Enhancements

- **Configurable timeouts**: Allow users to adjust via config
- **Adaptive algorithm**: Learn optimal timeouts per relay over time
- **Metrics collection**: Track relay performance for smarter selection
- **Progressive timeout**: Gradually increase timeout if all relays slow

## References

- **Test Suite**: [`tests/relay_cancellation_test.rs`](../tests/relay_cancellation_test.rs:1)
- **Implementation**: [`src/lib/client.rs`](../src/lib/client.rs:1)
- **Tokio Select Documentation**: https://docs.rs/tokio/latest/tokio/macro.select.html
- **Async Cancellation**: https://rust-lang.github.io/async-book/07_workarounds/04_recursion.html