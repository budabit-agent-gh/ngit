# Relay Connection Timeout Test

This is a standalone test to reproduce and diagnose the relay connection timeout issue in ngit.

## Issue Description

**Expected Behavior:** When connecting to a relay with a 60-second timeout, the connection attempt should wait up to 60 seconds before timing out.

**Actual Behavior:** The timeout occurs in <500ms immediately, much faster than the configured 60 seconds.

## Setup

```bash
cd timeout_test
cargo build
```

## Running the Test

```bash
cargo run
```

## What the Test Does

The test connects to **9 production relays concurrently**, exactly replicating how ngit works in production:

- wss://relay.damus.io
- wss://ngit.danconwaydev.com
- wss://relay.nostr.band
- wss://haven.danconwaydev.com/inbox
- wss://gitnostr.com
- wss://nos.lol
- wss://eden.nostr.land
- wss://haven.danconwaydev.com
- wss://relay.ngit.dev

The test uses `buffer_unordered(15)` to process connections concurrently, matching ngit's actual connection pattern.

## Expected Output

You'll see real-time output as each relay is tested:

```
 ✓ wss://gitnostr.com connected (1.234s)
 ✗ wss://relay.damus.io ⚠ FAST TIMEOUT (0.123s, expected ~60s)
 ✓ wss://ngit.danconwaydev.com connected (0.456s)
```

At the end, you'll see a summary:

```
--- Summary ---
Total time: 5.67s
✓ Successful connections: 4
✗ Timeouts: 5

⚠ WARNING: 5 relays timed out in <500ms (expected ~60s)
This indicates the bug is present!
```

## Reproducing the Bug

If the bug is present, you'll see multiple relays timing out in <500ms with the warning:
```
⚠ FAST TIMEOUT (0.123s, expected ~60s)
```

This matches the production behavior you reported where connection timeouts happen immediately instead of waiting the full 60 seconds.

## Environment Information

The test uses:
- `nostr-sdk = "0.43.0"` (same version as ngit)
- `tokio` with full features
- Same client configuration as ngit:
  - `RelayLimits::disable()`
  - `verify_subscriptions(true)`

## Relevant Code

The test replicates the connection logic from [`src/lib/client.rs:194-197`](../src/lib/client.rs):

```rust
relay
    .try_connect(std::time::Duration::from_secs(LONG_TIMEOUT))
    .await
    .context("failed to connect to relay")?;
```

Where `LONG_TIMEOUT = 60` seconds.

## For Maintainers

This standalone test can help diagnose whether the issue is:

1. **In nostr-sdk:** If the bug reproduces here, it's likely an upstream issue in nostr-sdk's `try_connect()` method
2. **In ngit's usage:** If the bug doesn't reproduce here but happens in ngit, there may be something else in ngit's setup affecting the timeout
3. **Environment-specific:** If behavior varies between environments, it could be a platform or network configuration issue

## Additional Debug Information

To get more verbose output from nostr-sdk, you can set the `RUST_LOG` environment variable:

```bash
RUST_LOG=nostr_sdk=debug,nostr_relay_pool=debug cargo run
```

This will show detailed connection activity and may reveal what's causing the early timeout.