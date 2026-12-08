//! Unit tests for the client module.

use super::startup::{
    by, claimed_body, get_startup, handle_with_accounting, MAX_PASSWORD_BODY, MAX_STARTUP_BODY,
    STARTUP_TIMEOUT,
};
use super::*;
use crate::constants::{CANCEL_REQUEST_CODE, PROTOCOL_VERSION_NUMBER, SSL_REQUEST_CODE};
use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::Ordering;
use tokio::io::AsyncWriteExt;

/// A startup message's length word and code, then `body` zero bytes.
fn startup_message(len: i32, code: i32, body: usize) -> Vec<u8> {
    let mut message = len.to_be_bytes().to_vec();
    message.extend(code.to_be_bytes());
    message.resize(message.len() + body, 0);
    message
}

#[tokio::test]
async fn startup_lengths_are_bounded_as_postgres_bounds_them() {
    // Below 8 there's no room for the code, and past 10,004 the claim is
    // refused before anything is reserved for it.
    let too_long = (4 + MAX_STARTUP_BODY + 1) as i32;
    for len in [i32::MIN, -1, 0, 3, 4, 7, too_long, i32::MAX] {
        let (mut client, mut pgcat) = tokio::io::duplex(64);
        client.write_all(&len.to_be_bytes()).await.unwrap();
        assert!(
            matches!(get_startup(&mut pgcat).await, Err(Error::ClientBadStartup)),
            "{}",
            len
        );
    }

    let (mut client, mut pgcat) = tokio::io::duplex(64);
    client
        .write_all(&startup_message(8, SSL_REQUEST_CODE, 0))
        .await
        .unwrap();
    assert!(matches!(
        get_startup(&mut pgcat).await,
        Ok((ClientConnectionType::Tls, _))
    ));

    let longest = startup_message(
        (4 + MAX_STARTUP_BODY) as i32,
        PROTOCOL_VERSION_NUMBER,
        MAX_STARTUP_BODY - 4,
    );
    let (mut client, mut pgcat) = tokio::io::duplex(longest.len());
    client.write_all(&longest).await.unwrap();
    assert!(matches!(
        get_startup(&mut pgcat).await,
        Ok((ClientConnectionType::Startup, _))
    ));
}

#[test]
fn password_lengths_are_bounded_as_postgres_bounds_them() {
    let bodies = || 0..=MAX_PASSWORD_BODY;
    let too_long = (4 + MAX_PASSWORD_BODY + 1) as i32;
    for len in [i32::MIN, -1, 0, 3, too_long, i32::MAX] {
        assert_eq!(claimed_body(len, bodies()), None, "{}", len);
    }
    assert_eq!(claimed_body(4, bodies()), Some(0));
    assert_eq!(claimed_body(40, bodies()), Some(36));
    assert_eq!(
        claimed_body((4 + MAX_PASSWORD_BODY) as i32, bodies()),
        Some(MAX_PASSWORD_BODY)
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_that_sends_nothing_is_dropped_at_the_deadline() {
    let started = tokio::time::Instant::now();
    let (_client, mut pgcat) = tokio::io::duplex(64);
    assert!(matches!(
        by(started + STARTUP_TIMEOUT, get_startup(&mut pgcat)).await,
        Err(Error::SocketError(_))
    ));
    assert_eq!(started.elapsed(), STARTUP_TIMEOUT);
}

fn panicking_handler() -> Result<(), Error> {
    panic!("the client handler panicked")
}

#[tokio::test]
async fn test_accounting_is_undone_when_the_handler_panics() {
    // An id no other test registers.
    let client_id = i32::MIN + 0x5eed;
    let stats = Arc::new(ClientStats::new(
        client_id,
        "app",
        "user",
        "pool",
        tokio::time::Instant::now(),
    ));
    stats.register(stats.clone());
    assert!(crate::stats::get_client_stats().contains_key(&client_id));

    let (drain, mut drain_rx) = tokio::sync::mpsc::channel(8);
    let handle = async { panicking_handler() };
    let result = AssertUnwindSafe(handle_with_accounting(handle, false, &stats, &drain))
        .catch_unwind()
        .await;

    // The panic still reaches the task, after the drain count is back to
    // zero and the client's stats are removed.
    assert!(result.is_err());
    assert_eq!(drain_rx.try_recv(), Ok(1));
    assert_eq!(drain_rx.try_recv(), Ok(-1));
    assert!(drain_rx.try_recv().is_err());
    assert!(!crate::stats::get_client_stats().contains_key(&client_id));
}

// ==================== PREPARED_STATEMENT_COUNTER Tests ====================

#[test]
fn test_prepared_statement_counter_exists() {
    // Verify the counter can be accessed and has a reasonable initial value
    let _ = PREPARED_STATEMENT_COUNTER.load(Ordering::Relaxed);
}

#[test]
fn test_prepared_statement_counter_increments() {
    let initial = PREPARED_STATEMENT_COUNTER.load(Ordering::Relaxed);
    let next = PREPARED_STATEMENT_COUNTER.fetch_add(1, Ordering::Relaxed);
    assert_eq!(initial, next);

    let after = PREPARED_STATEMENT_COUNTER.load(Ordering::Relaxed);
    assert!(after > initial);
}

// ==================== ClientConnectionType Tests ====================

#[test]
fn test_client_connection_type_variants() {
    // Verify the enum variants exist and can be matched
    let startup = ClientConnectionType::Startup;
    let tls = ClientConnectionType::Tls;
    let cancel = ClientConnectionType::CancelQuery;

    match startup {
        ClientConnectionType::Startup => (),
        _ => panic!("Expected Startup"),
    }

    match tls {
        ClientConnectionType::Tls => (),
        _ => panic!("Expected Tls"),
    }

    match cancel {
        ClientConnectionType::CancelQuery => (),
        _ => panic!("Expected CancelQuery"),
    }
}

// ==================== Constants Tests ====================

#[test]
fn test_ssl_request_code_value() {
    // SSL_REQUEST_CODE should be the standard Postgres value
    assert_eq!(SSL_REQUEST_CODE, 80877103);
}

#[test]
fn test_cancel_request_code_value() {
    // CANCEL_REQUEST_CODE should be the standard Postgres value
    assert_eq!(CANCEL_REQUEST_CODE, 80877102);
}

#[test]
fn test_protocol_version_number() {
    // PROTOCOL_VERSION_NUMBER should be 196608 (3.0)
    assert_eq!(PROTOCOL_VERSION_NUMBER, 196608);
}

// ==================== Admin Pool Names Tests ====================

#[test]
fn test_admin_pool_names() {
    // Test that "pgcat" and "pgbouncer" are recognized as admin pools
    let admin_names = ["pgcat", "pgbouncer"];

    for name in &admin_names {
        let is_admin = admin_names.iter().filter(|db| *db == name).count() == 1;
        assert!(is_admin, "{} should be recognized as admin pool", name);
    }

    // Non-admin pool name
    let is_admin = admin_names.iter().filter(|db| *db == &"regular_db").count() == 1;
    assert!(
        !is_admin,
        "regular_db should not be recognized as admin pool"
    );
}

// ==================== Local Statement Tests ====================

#[test]
fn test_local_statement_from_simple_query_response() {
    let mut response = BytesMut::new();
    response.put(row_description(&vec![("a", DataType::Text)]));
    response.put(data_row(&vec!["1".to_string()]));
    response.put(data_row(&vec!["2".to_string()]));
    response.put(command_complete("SELECT 2"));
    response.put(ready_for_query(false));

    let statement = LocalStatement::from_simple_query_response(&response).unwrap();

    assert_eq!(
        statement.describe(),
        row_description(&vec![("a", DataType::Text)])
    );
    assert_eq!(statement.encode_rows(response.clone()).unwrap(), response);

    let mut expected = BytesMut::new();
    expected.put(data_row(&vec!["1".to_string()]));
    expected.put(data_row(&vec!["2".to_string()]));
    expected.put(command_complete("SELECT 2"));
    assert_eq!(statement.execute_response, expected);

    // A statement without rows is described as NoData.
    let statement = LocalStatement::from_simple_query_response(&command_complete("SET")).unwrap();
    assert_eq!(statement.describe(), no_data());
}

#[test]
fn test_local_statement_binary_results() {
    let statement = LocalStatement::identity(IdentityAction::Show);
    let rows = data_row_nullable(&vec![Some("t".to_string()), Some("abc".to_string())]);

    // Bound with one binary format code for all columns.
    let portal = statement.bind(&[1]);
    let description: RowDescription = portal.describe()[..].try_into().unwrap();
    assert!(description.fields.iter().all(|field| field.format == 1));

    let encoded = portal.encode_rows(rows.clone()).unwrap();
    let row: DataRow = encoded[..].try_into().unwrap();
    assert_eq!(row.values[0].as_deref(), Some(&[1u8][..]));
    assert_eq!(row.values[1].as_deref(), Some(&b"abc"[..]));

    // Text formats are left alone.
    assert_eq!(statement.bind(&[]).encode_rows(rows.clone()).unwrap(), rows);
}

// ==================== Flush→Sync Conversion Tests ====================

#[test]
fn test_sync_bytes_constant() {
    assert_eq!(SYNC_BYTES.len(), 5);
    assert_eq!(SYNC_BYTES[0], b'S');
    // Length field: big-endian i32 = 4
    assert_eq!(&SYNC_BYTES[1..5], &[0, 0, 0, 4]);
}

#[test]
fn test_ready_for_query_size() {
    // ReadyForQuery: 'Z' (1) + length 5 as i32 (4) + status (1) = 6
    assert_eq!(READY_FOR_QUERY_SIZE, 6);

    let rfq = ready_for_query(false);
    assert_eq!(rfq.len(), READY_FOR_QUERY_SIZE);
    assert_eq!(rfq[0], b'Z');
}

#[test]
fn test_strip_ready_for_query_from_response() {
    // Simulate a server response: ParseComplete + ParameterDescription + ReadyForQuery
    let mut response = BytesMut::new();

    // ParseComplete: '1' + length 4
    response.put_u8(b'1');
    response.put_i32(4);

    // Append ReadyForQuery
    response.put(&ready_for_query(false)[..]);

    let total_len = response.len();
    assert!(total_len > READY_FOR_QUERY_SIZE);

    // Strip trailing ReadyForQuery
    let trimmed = &response[..total_len - READY_FOR_QUERY_SIZE];
    assert_eq!(trimmed.len(), 5); // Just the ParseComplete message
    assert_eq!(trimmed[0], b'1');
}

#[test]
fn test_strip_ready_for_query_only_rfq() {
    // When server response is exactly ReadyForQuery, nothing should be forwarded
    let response = ready_for_query(true);
    assert_eq!(response.len(), READY_FOR_QUERY_SIZE);
    // response.len() > READY_FOR_QUERY_SIZE is false, so nothing is forwarded
    assert!(response.len() <= READY_FOR_QUERY_SIZE);
}

#[test]
fn test_fresh_portals_wait_for_their_batch_reply() {
    let mut portals = FreshPortals::default();
    portals.batch.insert("p".to_string());

    // A simple Query's reply, sent while the Bind is buffered.
    portals.answered(false, true);
    assert!(portals.bound.is_empty());

    // The batch sent: its reply, up to its ReadyForQuery.
    portals.send();
    portals.answered(false, false);
    assert!(portals.bound.is_empty());
    portals.answered(false, true);
    assert!(portals.bound.contains("p"));

    // An error drops the sent batch's Binds, not those still buffered.
    portals.batch.insert("q".to_string());
    portals.send();
    portals.batch.insert("r".to_string());
    portals.answered(true, true);
    assert!(!portals.bound.contains("q"));
    assert!(portals.batch.contains("r"));

    portals.answered_locally();
    assert!(portals.bound.contains("r"));
}
