//! Standalone test to reproduce relay connection timeout issue
//!
//! Expected behavior: Should wait 60 seconds before timing out
//! Actual behavior: Times out in <500ms
//!
//! Run with: cargo run
//!
//! This test replicates production relay connection patterns by connecting
//! to multiple relays concurrently, similar to how ngit actually works.

use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::stream::{self, StreamExt};
use nostr_sdk::{ClientBuilder, ClientOptions, RelayUrl, prelude::RelayLimits};

const LONG_TIMEOUT: u64 = 60;

#[tokio::main]
async fn main() -> Result<()> {
    println!("=== Relay Connection Timeout Test (Concurrent Mode) ===\n");
    println!("Testing multiple relays concurrently to replicate production behavior\n");

    // Production relays from the user's output
    let relays = vec![
        "wss://relay.damus.io",
        "wss://ngit.danconwaydev.com",
        "wss://relay.nostr.band",
        "wss://haven.danconwaydev.com/inbox",
        "wss://gitnostr.com",
        "wss://nos.lol",
        "wss://eden.nostr.land",
        "wss://haven.danconwaydev.com",
        "wss://relay.ngit.dev",
    ];

    test_relays_concurrently(relays).await?;

    println!("\n=== Test completed ===");
    Ok(())
}

async fn test_relays_concurrently(relays: Vec<&str>) -> Result<()> {
    println!("Connecting to {} relays concurrently...\n", relays.len());

    let start_time = Instant::now();

    // Create futures for each relay connection test
    let futures: Vec<_> = relays
        .into_iter()
        .map(|relay_url| async move { test_relay_concurrent(relay_url).await })
        .collect();

    // Run all futures concurrently with buffer_unordered (like ngit does)
    let results: Vec<_> = stream::iter(futures).buffer_unordered(15).collect().await;

    let total_elapsed = start_time.elapsed();

    // Print summary
    println!("\n--- Summary ---");
    println!("Total time: {:.2}s", total_elapsed.as_secs_f64());

    let mut success_count = 0;
    let mut timeout_count = 0;
    let mut fast_timeout_count = 0;

    for result in &results {
        match result {
            Ok((_, _, _)) => {
                success_count += 1;
            }
            Err((_, elapsed, _)) => {
                if elapsed.as_millis() < 500 {
                    fast_timeout_count += 1;
                }
                timeout_count += 1;
            }
        }
    }

    println!("✓ Successful connections: {}", success_count);
    println!("✗ Timeouts: {}", timeout_count);

    if fast_timeout_count > 0 {
        println!(
            "\n⚠ WARNING: {} relays timed out in <500ms (expected ~60s)",
            fast_timeout_count
        );
        println!("This indicates the bug is present!");
    } else if timeout_count > 0 {
        println!("\n✓ All timeouts occurred after the expected duration");
    }

    Ok(())
}

async fn test_relay_concurrent(
    relay_url: &str,
) -> Result<(String, Duration, bool), (String, Duration, String)> {
    let start = Instant::now();

    // Create client similar to ngit's setup
    let client = ClientBuilder::new()
        .opts(
            ClientOptions::new()
                .relay_limits(RelayLimits::disable())
                .verify_subscriptions(true),
        )
        .build();

    let url = match RelayUrl::parse(relay_url) {
        Ok(u) => u,
        Err(e) => {
            let elapsed = start.elapsed();
            let error = format!("parse error: {}", e);
            println!(
                " ✗ {} {} ({:.3}s)",
                relay_url,
                error,
                elapsed.as_secs_f64()
            );
            return Err((relay_url.to_string(), elapsed, error));
        }
    };

    // Add relay
    if let Err(e) = client.add_relay(&url).await {
        let elapsed = start.elapsed();
        let error = format!("add error: {}", e);
        println!(
            " ✗ {} {} ({:.3}s)",
            relay_url,
            error,
            elapsed.as_secs_f64()
        );
        return Err((relay_url.to_string(), elapsed, error));
    }

    // Get relay handle
    let relay = match client.relay(&url).await {
        Ok(r) => r,
        Err(e) => {
            let elapsed = start.elapsed();
            let error = format!("relay error: {}", e);
            println!(
                " ✗ {} {} ({:.3}s)",
                relay_url,
                error,
                elapsed.as_secs_f64()
            );
            return Err((relay_url.to_string(), elapsed, error));
        }
    };

    // Test connection
    if !relay.is_connected() {
        match relay.try_connect(Duration::from_secs(LONG_TIMEOUT)).await {
            Ok(_) => {
                let elapsed = start.elapsed();
                println!(" ✓ {} connected ({:.3}s)", relay_url, elapsed.as_secs_f64());
                client.disconnect().await;
                Ok((relay_url.to_string(), elapsed, true))
            }
            Err(e) => {
                let elapsed = start.elapsed();
                let error = format!("connection timeout: {}", e);

                if elapsed.as_millis() < 500 {
                    println!(
                        " ✗ {} ⚠ FAST TIMEOUT ({:.3}s, expected ~{}s)",
                        relay_url,
                        elapsed.as_secs_f64(),
                        LONG_TIMEOUT
                    );
                } else {
                    println!(" ✗ {} timeout ({:.3}s)", relay_url, elapsed.as_secs_f64());
                }

                client.disconnect().await;
                Err((relay_url.to_string(), elapsed, error))
            }
        }
    } else {
        let elapsed = start.elapsed();
        println!(
            " ✓ {} already connected ({:.3}s)",
            relay_url,
            elapsed.as_secs_f64()
        );
        client.disconnect().await;
        Ok((relay_url.to_string(), elapsed, true))
    }
}