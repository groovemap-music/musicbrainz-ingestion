use super::*;

#[test]
fn test_exchange_names_default_prefix() {
    let mq = MessageQueue {
        connection: Arc::new(RwLock::new(None)),
        channel: Arc::new(RwLock::new(None)),
        reconnect_mutex: tokio::sync::Mutex::new(()),
        url: String::new(),
        max_retries: 1,
        exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
        binding_check_skipped: std::sync::atomic::AtomicBool::new(false),
    };
    assert_eq!(mq.exchange_name(DataType::Artists), "groovemap-musicbrainz-artists");
    assert_eq!(mq.exchange_name(DataType::Labels), "groovemap-musicbrainz-labels");
    assert_eq!(mq.exchange_name(DataType::ReleaseGroups), "groovemap-musicbrainz-release-groups");
    assert_eq!(mq.exchange_name(DataType::Releases), "groovemap-musicbrainz-releases");
}

#[test]
fn test_exchange_names_custom_prefix() {
    let mq = MessageQueue {
        connection: Arc::new(RwLock::new(None)),
        channel: Arc::new(RwLock::new(None)),
        reconnect_mutex: tokio::sync::Mutex::new(()),
        url: String::new(),
        max_retries: 1,
        exchange_prefix: "groovemap-musicbrainz".to_string(),
        binding_check_skipped: std::sync::atomic::AtomicBool::new(false),
    };
    assert_eq!(mq.exchange_name(DataType::Artists), "groovemap-musicbrainz-artists");
    assert_eq!(mq.exchange_name(DataType::Labels), "groovemap-musicbrainz-labels");
    assert_eq!(mq.exchange_name(DataType::Releases), "groovemap-musicbrainz-releases");
}

#[test]
fn test_normalize_amqp_url_with_trailing_slash() {
    // Trailing slash should be removed to use default vhost
    let url = "amqp://user:pass@host:5672/";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    assert_eq!(normalized, "amqp://user:pass@host:5672");
}

#[test]
fn test_normalize_amqp_url_without_trailing_slash() {
    // No trailing slash should remain unchanged
    let url = "amqp://user:pass@host:5672";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    assert_eq!(normalized, "amqp://user:pass@host:5672");
}

#[test]
fn test_normalize_amqp_url_with_explicit_vhost() {
    // Explicit vhost should be preserved
    let url = "amqp://user:pass@host:5672/groovemap";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    assert_eq!(normalized, "amqp://user:pass@host:5672/groovemap");
}

#[test]
fn test_normalize_amqp_url_with_encoded_default_vhost() {
    // URL-encoded default vhost %2F should be preserved
    let url = "amqp://user:pass@host:5672/%2F";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    assert_eq!(normalized, "amqp://user:pass@host:5672/%2F");
}

#[test]
fn test_normalize_amqp_url_minimal() {
    // Minimal URL without credentials
    let url = "amqp://localhost:5672/";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    assert_eq!(normalized, "amqp://localhost:5672");
}

#[test]
fn test_normalize_amqp_url_invalid() {
    // Invalid URL should return error
    let url = "not-a-valid-url";
    let result = MessageQueue::normalize_amqp_url(url);
    assert!(result.is_err());
}

#[test]
fn test_normalize_amqp_url_empty() {
    let result = MessageQueue::normalize_amqp_url("");
    assert!(result.is_err());
}

#[test]
fn test_normalize_amqp_url_different_ports() {
    let url1 = "amqp://host:5672/";
    let url2 = "amqp://host:15672/";

    let normalized1 = MessageQueue::normalize_amqp_url(url1).unwrap();
    let normalized2 = MessageQueue::normalize_amqp_url(url2).unwrap();

    assert_eq!(normalized1, "amqp://host:5672");
    assert_eq!(normalized2, "amqp://host:15672");
}

#[test]
fn test_normalize_amqp_url_with_query_params() {
    let url = "amqp://host:5672/?heartbeat=30";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    // Query params should be preserved
    assert!(normalized.contains("heartbeat=30"));
}

#[test]
fn test_message_serialization_data() {
    let data_msg = DataMessage {
        id: "123".to_string(),
        sha256: "abc".to_string(),
        data: serde_json::json!({"key": "value"}),
        dump_version: "20260101".to_string(),
    };

    let message = Message::Data(data_msg);
    let serialized = serde_json::to_vec(&message).unwrap();
    let deserialized: Message = serde_json::from_slice(&serialized).unwrap();

    match deserialized {
        Message::Data(msg) => {
            assert_eq!(msg.id, "123");
            assert_eq!(msg.sha256, "abc");
        }
        _ => panic!("Expected Data message"),
    }
}

#[test]
fn test_message_serialization_file_complete() {
    let file_complete_msg = FileCompleteMessage {
        data_type: "artists".to_string(),
        timestamp: chrono::Utc::now(),
        total_processed: 100,
        file: "test.xml".to_string(),
        skipped_lines: 0,
    };

    let message = Message::FileComplete(file_complete_msg.clone());
    let serialized = serde_json::to_vec(&message).unwrap();
    let deserialized: Message = serde_json::from_slice(&serialized).unwrap();

    match deserialized {
        Message::FileComplete(msg) => {
            assert_eq!(msg.data_type, "artists");
            assert_eq!(msg.total_processed, 100);
            assert_eq!(msg.file, "test.xml");
        }
        _ => panic!("Expected FileComplete message"),
    }
}

#[test]
fn test_constants() {
    assert_eq!(DEFAULT_EXCHANGE_PREFIX, "groovemap-musicbrainz");
    assert_eq!(AMQP_EXCHANGE_TYPE, ExchangeKind::Fanout);
}

#[test]
fn test_message_properties_persistent_delivery() {
    let props = MessageQueue::message_properties();
    // delivery_mode 2 = persistent (messages survive broker restart)
    assert_eq!(props.delivery_mode(), &Some(2));
    assert!(props.content_type().is_some());
    let encoding = props.content_encoding().as_ref().expect("content_encoding should be set");
    assert_eq!(encoding.as_str(), "UTF-8", "content_encoding should be UTF-8");
}

#[tokio::test]
async fn test_new_connection_failure() {
    // Use an invalid port so the connection will fail, with only 1 retry to keep the test fast
    let result = MessageQueue::new("amqp://localhost:59999", 1, DEFAULT_EXCHANGE_PREFIX).await;
    assert!(result.is_err());
    let err_msg = format!("{}", result.err().unwrap());
    assert!(err_msg.contains("Failed to connect to AMQP broker after retries"), "Unexpected error: {}", err_msg);
}

#[test]
fn test_extraction_complete_message_roundtrip() {
    let mut record_counts = std::collections::HashMap::new();
    record_counts.insert("artists".to_string(), 9957079);
    record_counts.insert("releases".to_string(), 18952204);

    let msg = ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: chrono::Utc::now(),
        started_at: chrono::Utc::now(),
        record_counts: record_counts.clone(),
        skipped_line_counts: Default::default(),
    };

    let message = Message::ExtractionComplete(msg);
    let serialized = serde_json::to_vec(&message).unwrap();
    let deserialized: Message = serde_json::from_slice(&serialized).unwrap();

    match deserialized {
        Message::ExtractionComplete(m) => {
            assert_eq!(m.version, "20260101");
            assert_eq!(m.record_counts["artists"], 9957079);
            assert_eq!(m.record_counts["releases"], 18952204);
        }
        _ => panic!("Expected ExtractionComplete message"),
    }
}

#[test]
fn test_normalize_amqp_url_with_credentials_special_chars() {
    // URL with percent-encoded special characters in credentials
    let url = "amqp://user%40domain:p%40ss@host:5672/%2F";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    // Credentials with special chars and explicit %2F vhost should be preserved
    assert!(normalized.contains("user%40domain"));
    assert!(normalized.contains("p%40ss"));
    assert!(normalized.contains("/%2F"));
}

#[test]
fn test_normalize_amqp_url_amqps_scheme() {
    // TLS scheme should be preserved
    let url = "amqps://user:pass@host:5671/";
    let normalized = MessageQueue::normalize_amqp_url(url).unwrap();
    assert!(normalized.starts_with("amqps://"), "Expected amqps:// scheme, got: {}", normalized);
    assert_eq!(normalized, "amqps://user:pass@host:5671");
}

#[test]
fn test_file_complete_message_serialization_format() {
    let file_complete_msg = FileCompleteMessage {
        data_type: "artists".to_string(),
        timestamp: chrono::Utc::now(),
        total_processed: 42,
        file: "artist.jsonl.xz".to_string(),
        skipped_lines: 0,
    };

    let message = Message::FileComplete(file_complete_msg);
    let json_str = serde_json::to_string(&message).unwrap();

    // Verify the tagged enum produces "type": "file_complete"
    assert!(json_str.contains(r#""type":"file_complete""#), "Expected type tag, got: {}", json_str);
    assert!(json_str.contains(r#""data_type":"artists""#), "Expected data_type field, got: {}", json_str);
    assert!(json_str.contains(r#""total_processed":42"#), "Expected total_processed field, got: {}", json_str);
    assert!(json_str.contains(r#""file":"artist.jsonl.xz""#), "Expected file field, got: {}", json_str);
    assert!(json_str.contains(r#""timestamp""#), "Expected timestamp field, got: {}", json_str);
}

#[test]
fn test_data_message_serialization_format() {
    let data_msg = DataMessage {
        id: "456".to_string(),
        sha256: "deadbeef".to_string(),
        data: serde_json::json!({"name": "Test Artist"}),
        dump_version: "20260101".to_string(),
    };

    let message = Message::Data(data_msg);
    let json_str = serde_json::to_string(&message).unwrap();

    // Verify the tagged enum produces "type": "data"
    assert!(json_str.contains(r#""type":"data""#), "Expected type tag, got: {}", json_str);
    assert!(json_str.contains(r#""id":"456""#), "Expected id field, got: {}", json_str);
    assert!(json_str.contains(r#""sha256":"deadbeef""#), "Expected sha256 field, got: {}", json_str);
    // DataMessage uses #[serde(flatten)] on data, so fields appear at top level
    assert!(json_str.contains(r#""name":"Test Artist""#), "Expected flattened data field, got: {}", json_str);
}

#[test]
fn test_message_properties_content_type() {
    let props = MessageQueue::message_properties();
    let content_type = props.content_type().as_ref().expect("content_type should be set");
    assert_eq!(content_type.as_str(), "application/json");
}

#[tokio::test]
async fn test_get_channel_with_no_channel_triggers_reconnect() {
    // When channel is None, get_channel should attempt to reconnect.
    // With an invalid URL, reconnection fails — exercising the slow path
    // including the reconnect_mutex lock and double-check pattern.
    let mq = MessageQueue {
        connection: Arc::new(RwLock::new(None)),
        channel: Arc::new(RwLock::new(None)),
        reconnect_mutex: tokio::sync::Mutex::new(()),
        url: "amqp://localhost:59999".to_string(),
        max_retries: 1,
        exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
        binding_check_skipped: std::sync::atomic::AtomicBool::new(false),
    };

    let result = mq.get_channel().await;
    assert!(result.is_err(), "Expected error when channel is None and reconnect fails");
    let err_msg = format!("{}", result.err().unwrap());
    assert!(err_msg.contains("Failed to connect") || err_msg.contains("Failed to get channel"), "Unexpected error: {}", err_msg);
}

#[tokio::test]
async fn test_close_with_no_channel_or_connection_is_ok() {
    // Regression: close() must be a best-effort no-op
    // (never early-return via `?`) when there's nothing to close — the
    // happy-path baseline for the "always attempt both closes" contract.
    let mq = MessageQueue {
        connection: Arc::new(RwLock::new(None)),
        channel: Arc::new(RwLock::new(None)),
        reconnect_mutex: tokio::sync::Mutex::new(()),
        url: String::new(),
        max_retries: 1,
        exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
        binding_check_skipped: std::sync::atomic::AtomicBool::new(false),
    };

    let result = mq.close().await;
    assert!(result.is_ok(), "close() with no channel/connection must succeed: {:?}", result.err());
    // Both slots must remain drained (taken) after close().
    assert!(mq.channel.read().await.is_none());
    assert!(mq.connection.read().await.is_none());
}

#[tokio::test]
async fn test_new_connection_failure_with_retries() {
    // Use 2 retries to exercise the retry backoff loop (lines 72-75):
    // - First attempt: try_connect fails, retry_count=1 < 2, warn + sleep(1s) + backoff doubled
    // - Second attempt: try_connect fails, retry_count=2 >= 2, return error
    let result = MessageQueue::new("amqp://localhost:59999", 2, DEFAULT_EXCHANGE_PREFIX).await;
    assert!(result.is_err());
    let err_msg = format!("{}", result.err().unwrap());
    assert!(err_msg.contains("Failed to connect to AMQP broker after retries"), "Unexpected error: {}", err_msg);
}

// ── Publisher-confirm timeout ────────────────────────────

#[tokio::test]
async fn test_await_confirm_accepts_ack() {
    let result = MessageQueue::await_confirm(async { Ok(Confirmation::Ack(None)) }).await;
    assert!(result.is_ok(), "an acked publish must succeed");
}

#[tokio::test]
async fn test_await_confirm_passes_nack_through() {
    // Nack rejection itself lives in check_confirmation;
    // await_confirm's contract is to surface the confirmation for that check.
    let confirm = MessageQueue::await_confirm(async { Ok(Confirmation::Nack(None)) }).await.expect("a resolved confirm must not error");
    assert!(!confirm.is_ack(), "a nack must surface to the caller for check_confirmation");
}

#[tokio::test(start_paused = true)]
async fn test_await_confirm_times_out_on_stall() {
    // A broker under a memory / disk_free alarm keeps the connection up while
    // withholding acks, so the confirm future never resolves. Without a
    // deadline the publisher task parks forever, the bounded batch channel
    // fills, the batcher blocks, and the whole per-file pipeline wedges —
    // SIGTERM cannot break it because the shutdown flag is only polled between
    // files.
    let stalled = std::future::pending::<lapin::Result<Confirmation>>();

    let result = MessageQueue::await_confirm(stalled).await;

    let err = result.expect_err("a stalled confirm must time out, not hang");
    assert!(err.to_string().contains("Timed out"), "unexpected error: {}", err);
}

#[test]
fn test_publish_confirm_timeout_is_bounded() {
    assert!(PUBLISH_CONFIRM_TIMEOUT > Duration::ZERO);
    assert!(PUBLISH_CONFIRM_TIMEOUT <= Duration::from_secs(60));
}

/// Regression: publishes must be mandatory, otherwise the broker
/// acks and silently drops messages that route to zero queues.
#[test]
fn test_publish_options_are_mandatory() {
    let options = MessageQueue::publish_options();
    assert!(options.mandatory, "publishes must be mandatory so unroutable messages are returned, not dropped");
    assert!(!options.immediate, "immediate is deprecated by RabbitMQ and must stay off");
}

#[test]
fn test_confirmation_ack_without_return() {
    // The healthy case: acked and routed.
    assert!(check_confirmation("groovemap-musicbrainz-artists", true, None).is_ok());
}

#[test]
fn test_confirmation_returned_is_failure() {
    // RabbitMQ answers a mandatory publish that matched no queue with basic.return
    // FOLLOWED BY basic.ack — the ack alone must not be read as delivery.
    let err = check_confirmation("groovemap-musicbrainz-artists", true, Some((312, "NO_ROUTE".to_string())))
        .expect_err("an unroutable message must fail the publish");
    let message = err.to_string();
    assert!(message.contains("groovemap-musicbrainz-artists"), "error should name the exchange: {message}");
    assert!(message.contains("NO_ROUTE") && message.contains("312"), "error should carry the broker's reason: {message}");
}

#[test]
fn test_confirmation_nack_is_failure() {
    let err = check_confirmation("groovemap-musicbrainz-artists", false, None).expect_err("a nack must fail the publish");
    assert!(err.to_string().contains("not acknowledged"), "unexpected error: {err}");
}

#[test]
fn test_confirmation_nack_with_return() {
    // A nack that also carries a returned message reports the routing failure.
    let err = check_confirmation("groovemap-musicbrainz-releases", false, Some((312, "NO_ROUTE".to_string()))).expect_err("must fail");
    assert!(err.to_string().contains("unroutable"), "unexpected error: {err}");
}

/// A publish made from inside a PRODUCER span carries the W3C trace context on the message
/// properties, and a consumer extracting those headers joins the producer's trace.
///
/// There is no way to build a `lapin::Channel` without a broker, so this exercises the
/// publish path at the seam that actually writes the wire frame: the properties every
/// `basic_publish` in this module is handed.
#[test]
fn test_message_properties_carry_the_trace_context() {
    use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;

    opentelemetry::global::set_text_map_propagator(opentelemetry_sdk::propagation::TraceContextPropagator::new());

    let provider = SdkTracerProvider::builder().with_simple_exporter(InMemorySpanExporter::default()).build();
    let subscriber = tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-queue-tests")));

    let (properties, trace_id) = crate::test_logging::with_default(subscriber, || {
        let span = telemetry::publish_span("groovemap-musicbrainz-artists");
        let _entered = span.enter();
        (MessageQueue::message_properties(), span.context().span().span_context().trace_id())
    });

    let headers = properties.headers().as_ref().expect("a traced publish must carry a header table");
    assert!(headers.contains_key(telemetry::TRACEPARENT_HEADER), "traceparent must be on the published properties, saw {headers:?}");

    let extracted = telemetry::extract_trace_context(headers);
    assert_eq!(extracted.span().span_context().trace_id(), trace_id, "a consumer extracting the published headers must join the producer's trace");

    // The rest of the contract is untouched by the injection.
    assert_eq!(properties.delivery_mode(), &Some(2));
    assert_eq!(properties.content_type().as_ref().expect("content_type").as_str(), "application/json");
}

/// A `tracing` writer that collects every formatted event, so a test can read the log line a
/// caller would see.
#[derive(Clone, Default)]
struct LogBuffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// A refused connection must be logged with its cause ("refused"), not only the outermost
/// context ("Failed to establish AMQP connection"), and never with the URL's password.
#[tokio::test(start_paused = true)]
async fn test_refused_amqp_connection_logs_its_cause_without_the_password() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let logs = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt().with_writer(logs.clone()).with_ansi(false).finish();
    let _guard = crate::test_logging::set_default(subscriber);

    let url = format!("amqp://user:s3cr3t-pass@127.0.0.1:{port}/");
    let err = match MessageQueue::new(&url, 2, "groovemap-musicbrainz").await {
        Ok(_) => panic!("nothing listens on port {port}"),
        Err(err) => err,
    };

    let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(text.contains("Failed to connect to AMQP (attempt 1/2)"), "the retry warning is logged: {text}");
    assert!(text.to_lowercase().contains("refused"), "the log names the cause: {text}");
    assert!(!text.contains("s3cr3t-pass"), "the password must never be logged: {text}");
    assert!(!format!("{err:#}").contains("s3cr3t-pass"), "the returned error must not carry the password: {err:#}");
}

fn data_message(id: &str) -> DataMessage {
    DataMessage { id: id.to_string(), sha256: "0".repeat(64), data: serde_json::json!({"id": id}), dump_version: "20260101".to_string() }
}

/// Every message of a batch is sent before any confirm is awaited, and the confirms are
/// collected together. A nack in the middle costs only that message: the ones after it were
/// already sent and are confirmed, so they are counted and not sent again, and the nacked one
/// comes back to be published again.
#[tokio::test]
async fn test_publish_pipelined_gives_back_only_the_message_the_broker_nacked() {
    let sent = std::sync::Mutex::new(Vec::<usize>::new());
    let confirmed_before_last_send = std::sync::Mutex::new(false);
    let messages: Vec<DataMessage> = (0..5).map(|n| data_message(&format!("m{n}"))).collect();
    let started = std::sync::atomic::AtomicUsize::new(0);
    let awaited = std::sync::atomic::AtomicUsize::new(0);

    let error = publish_pipelined(messages, |_payload| {
        let n = started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        sent.lock().unwrap().push(n);
        if n == 4 && awaited.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            *confirmed_before_last_send.lock().unwrap() = true;
        }
        let awaited = &awaited;
        async move {
            Ok(async move {
                awaited.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 2 {
                    check_confirmation("groovemap-musicbrainz-releases", false, None)
                } else {
                    Ok(())
                }
            })
        }
    })
    .await
    .unwrap_err();

    assert_eq!(*sent.lock().unwrap(), [0, 1, 2, 3, 4], "every message is sent");
    assert!(!*confirmed_before_last_send.lock().unwrap(), "no confirm is awaited before the last message is sent");
    assert_eq!(error.confirmed, 4);
    assert!(format!("{error:#}").contains("not acknowledged"), "{error:#}");
    let unsent: Vec<&str> = error.unsent.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(unsent, ["m2"], "only the nacked message comes back, to be published again");
    assert!(error.is_transient(), "a nack can clear up once the broker recovers");
}

/// A confirm lost in the middle (the broker dropped the connection) loses nothing: every message
/// is either counted as confirmed or given back, in the order of the batch, never both.
#[tokio::test]
async fn test_publish_pipelined_loses_no_message_when_confirms_fail_in_the_middle() {
    let messages: Vec<DataMessage> = (0..10).map(|n| data_message(&format!("m{n}"))).collect();
    let mut n = 0usize;
    let error = publish_pipelined(messages, |_payload| {
        let i = n;
        n += 1;
        async move {
            Ok(async move {
                match i {
                    3 => Err(anyhow::anyhow!("Timed out after 30s waiting for publisher confirm")),
                    6 | 7 => check_confirmation("groovemap-musicbrainz-releases", false, None),
                    _ => Ok(()),
                }
            })
        }
    })
    .await
    .unwrap_err();

    assert_eq!(error.confirmed, 7);
    let unsent: Vec<&str> = error.unsent.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(unsent, ["m3", "m6", "m7"]);
    assert_eq!(error.confirmed as usize + error.unsent.len(), 10);
}

/// When a send itself fails (the connection is gone) nothing after it is sent. The confirms of the
/// messages sent before it are still collected.
#[tokio::test]
async fn test_publish_pipelined_stops_sending_at_a_failed_send() {
    let messages: Vec<DataMessage> = (0..5).map(|n| data_message(&format!("m{n}"))).collect();
    let mut n = 0usize;
    let error = publish_pipelined(messages, |_payload| {
        let i = n;
        n += 1;
        async move {
            if i == 3 {
                Err(anyhow::anyhow!("Failed to publish message: connection closed"))
            } else {
                Ok(async { Ok(()) })
            }
        }
    })
    .await
    .unwrap_err();

    assert_eq!(n, 4, "nothing is sent after the failed send");
    assert_eq!(error.confirmed, 3);
    let unsent: Vec<&str> = error.unsent.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(unsent, ["m3", "m4"]);
}

/// A message returned as unroutable decides the batch's cause, even when a nack came first: it is
/// the one failure that publishing again cannot clear.
#[tokio::test]
async fn test_publish_pipelined_reports_an_unroutable_message_over_a_nack() {
    let messages: Vec<DataMessage> = (0..3).map(|n| data_message(&format!("m{n}"))).collect();
    let mut n = 0usize;
    let error = publish_pipelined(messages, |_payload| {
        let i = n;
        n += 1;
        async move {
            Ok(async move {
                match i {
                    0 => check_confirmation("groovemap-musicbrainz-artists", false, None),
                    1 => check_confirmation("groovemap-musicbrainz-artists", true, Some((312, "NO_ROUTE".to_string()))),
                    _ => Ok(()),
                }
            })
        }
    })
    .await
    .unwrap_err();
    assert!(!error.is_transient());
    assert_eq!(error.confirmed, 1);
}

/// Only a message returned as unroutable is not worth publishing again: a lost connection, a nack
/// and a confirm timeout all clear up once the broker is back.
#[test]
fn test_is_transient_is_false_only_for_an_unroutable_message() {
    let unroutable = check_confirmation("groovemap-musicbrainz-artists", true, Some((312, "NO_ROUTE".to_string()))).unwrap_err();
    assert!(!is_transient(&unroutable));
    assert!(!is_transient(&unroutable.context("Failed to send extraction_complete")), "found through context too");

    let nack = check_confirmation("groovemap-musicbrainz-artists", false, None).unwrap_err();
    assert!(is_transient(&nack));
    assert!(is_transient(&anyhow::anyhow!("Timed out after 30s waiting for publisher confirm")));
    assert!(is_transient(&anyhow::anyhow!("Failed to establish AMQP connection: Connection refused")));
}

#[tokio::test]
async fn test_publish_pipelined_confirms_a_whole_batch() {
    let messages = (0..3).map(|n| data_message(&format!("m{n}"))).collect();
    assert!(publish_pipelined(messages, |_payload| async { Ok(async { Ok(()) }) }).await.is_ok());
}

fn queue_at(url: String) -> MessageQueue {
    MessageQueue {
        connection: Arc::new(RwLock::new(None)),
        channel: Arc::new(RwLock::new(None)),
        reconnect_mutex: tokio::sync::Mutex::new(()),
        url,
        max_retries: 1,
        exchange_prefix: DEFAULT_EXCHANGE_PREFIX.to_string(),
        binding_check_skipped: std::sync::atomic::AtomicBool::new(false),
    }
}

/// The bindings are read from the management API with the connection's own credentials, for the
/// connection's vhost, URL-encoded; an exchange with no binding is `NoQueueBound`, one with a
/// binding passes.
#[tokio::test]
async fn test_check_bindings_reads_the_management_api() {
    let mut server = mockito::Server::new_async().await;
    let port = server.socket_address().port();
    let mq = queue_at("amqp://us%40er:p%2Fw@127.0.0.1:5672/my%2Fvhost".to_string());
    let path = "/api/exchanges/my%2Fvhost/groovemap-musicbrainz-artists/bindings/source";
    let unbound = server
        .mock("GET", path)
        .match_header("authorization", mockito::Matcher::Regex("^Basic ".into()))
        .with_status(200)
        .with_body("[]")
        .create_async()
        .await;

    let err = mq.check_bindings(DataType::Artists, port).await.unwrap_err();
    assert!(err.is::<NoQueueBound>() && !is_transient(&err), "{err:#}");
    unbound.assert_async().await;

    let bound = server
        .mock("GET", path)
        .with_status(200)
        .with_body(r#"[{"destination":"q","destination_type":"queue"}]"#)
        .create_async()
        .await;
    // mockito answers with the most recently created matching mock.
    mq.check_bindings(DataType::Artists, port).await.expect("a bound exchange passes");
    bound.assert_async().await;
}

/// A refused login, a user without the management tag, a missing plugin and a silent port each skip
/// the check, once, instead of failing the run or waiting.
#[tokio::test]
async fn test_check_bindings_is_skipped_when_the_api_cannot_be_read() {
    let mut server = mockito::Server::new_async().await;
    let port = server.socket_address().port();
    for status in [401, 403, 404, 500] {
        server.reset();
        server.mock("GET", mockito::Matcher::Any).with_status(status).create_async().await;
        let mq = queue_at("amqp://u:p@127.0.0.1:5672".to_string());
        mq.check_bindings(DataType::Labels, port).await.unwrap_or_else(|e| panic!("HTTP {status}: {e:#}"));
        assert!(mq.binding_check_skipped.load(std::sync::atomic::Ordering::SeqCst), "HTTP {status}");
    }

    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let mq = queue_at("amqp://u:p@127.0.0.1:5672".to_string());
    let reason = mq.exchange_bindings("x", closed).await.unwrap_err();
    assert!(reason.contains("unreachable") && !reason.contains("u:p"), "{reason}");
    let refused = {
        server.reset();
        server.mock("GET", mockito::Matcher::Any).with_status(403).create_async().await;
        mq.exchange_bindings("x", port).await.unwrap_err()
    };
    assert!(refused.contains("management") && !refused.contains("u:p"), "{refused}");
}

/// Publish rate of one batch size against a real broker, one confirm per message (the previous
/// behaviour) and the whole batch confirmed together. Not part of `just check`; run it with
/// `BENCH_AMQP_URL=amqp://user:pass@127.0.0.1:5672 cargo test --release bench_batch_confirm_rate -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "needs a broker: set BENCH_AMQP_URL"]
async fn bench_batch_confirm_rate() {
    let Ok(url) = std::env::var("BENCH_AMQP_URL") else { return };
    let mq = MessageQueue::new(&url, 1, "bench-confirm").await.unwrap();
    mq.setup_exchange(DataType::Artists).await.unwrap();
    let channel = mq.get_channel().await.unwrap();
    channel
        .queue_declare("bench-confirm-q".into(), QueueDeclareOptions { durable: true, ..Default::default() }, FieldTable::default())
        .await
        .unwrap();
    channel
        .queue_bind("bench-confirm-q".into(), "bench-confirm-artists".into(), "".into(), QueueBindOptions::default(), FieldTable::default())
        .await
        .unwrap();

    let batch_size: usize = std::env::var("BENCH_BATCH").ok().and_then(|v| v.parse().ok()).unwrap_or(100);
    let batches = 100;
    let make = |n: usize| (0..batch_size).map(|i| data_message(&format!("m{n}-{i}"))).collect::<Vec<_>>();

    let started = std::time::Instant::now();
    for n in 0..batches {
        for message in make(n) {
            let payload = serde_json::to_vec(&Message::Data(message)).unwrap();
            mq.publish_payload(&channel, "bench-confirm-artists", &payload).await.unwrap();
        }
    }
    let one_by_one = started.elapsed();

    let started = std::time::Instant::now();
    for n in 0..batches {
        mq.publish_batch(make(n), DataType::Artists).await.unwrap();
    }
    let pipelined = started.elapsed();

    let total = (batches * batch_size) as f64;
    println!(
        "batch size {batch_size}: one confirm per message {:.0} msg/s, batch confirmed together {:.0} msg/s",
        total / one_by_one.as_secs_f64(),
        total / pipelined.as_secs_f64()
    );
    channel.queue_delete("bench-confirm-q".into(), QueueDeleteOptions::default()).await.unwrap();
}
