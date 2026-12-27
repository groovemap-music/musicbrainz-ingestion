use anyhow::{Context, Result};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ExchangeKind, options::*, types::FieldTable};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time::sleep;
use tracing::{Instrument, debug, error, info, warn};
use url::Url;

use async_trait::async_trait;

use crate::telemetry;
use crate::types::{DataMessage, DataType, ExtractionCompleteMessage, FileCompleteMessage, Message};

#[cfg(test)]
const DEFAULT_EXCHANGE_PREFIX: &str = crate::generated::catalog_contract::DEFAULT_EXCHANGE_PREFIX;
const AMQP_EXCHANGE_TYPE: ExchangeKind = ExchangeKind::Fanout;

/// Deadline for a publisher-confirm to come back from the broker.
///
/// Publisher confirms are enabled (`confirm_select`), and awaiting the confirm
/// future had no timeout. When RabbitMQ trips a memory or `disk_free` alarm it
/// stops acking publishes while leaving the connection TCP-connected, so
/// `get_channel`'s reconnect path — which only fires on a DISCONNECTED channel —
/// never triggers. The publisher task then parks forever, the bounded
/// batch channel fills, the batcher blocks on `send().await`, and the whole
/// per-file pipeline wedges. The shutdown flag is only polled BETWEEN files, so
/// SIGTERM cannot break it and the container is SIGKILLed.
const PUBLISH_CONFIRM_TIMEOUT: Duration = Duration::from_secs(30);

/// Decide whether a publisher confirm actually proves delivery.
///
/// A broker ack only proves the message was RECEIVED, not that it was ROUTED: a fanout
/// exchange with zero bound queues acks and drops. Publishing with `mandatory` makes the
/// broker return such a message, and `returned` carries that `basic.return` — which must
/// be treated as a failure so the file stays pending instead of being durably marked
/// Completed while every record was discarded.
///
/// Scope limit: `mandatory` only detects total unroutability. If one consumer has
/// declared and bound its queue but another has not, the message is routable and this
/// check passes — partial-consumer loss is out of scope here.
pub(crate) fn check_confirmation(exchange_name: &str, acked: bool, returned: Option<(u16, String)>) -> Result<()> {
    if let Some((reply_code, reply_text)) = returned {
        return Err(Unroutable { exchange: exchange_name.to_string(), reply_code, reply_text }.into());
    }

    if !acked {
        return Err(anyhow::anyhow!("Message was not acknowledged by broker"));
    }

    Ok(())
}

/// The broker returned a message because no queue is bound to its exchange.
///
/// Unlike a lost connection, a nack or a confirm that does not come back in time, this does not
/// clear up when the broker comes back: a consumer has to declare and bind its queue. Publishing
/// it again cannot help, so the publisher fails at once instead of waiting out an outage.
#[derive(Debug, thiserror::Error)]
#[error("Message to exchange '{exchange}' was returned as unroutable ({reply_code} {reply_text}) — no consumer queue is bound")]
pub struct Unroutable {
    pub exchange: String,
    pub reply_code: u16,
    pub reply_text: String,
}

/// No queue is bound to an exchange the producer declared, so nothing it publishes would reach a
/// consumer. Like [`Unroutable`], publishing again cannot help until a consumer declares and binds
/// its queue.
#[derive(Debug, thiserror::Error)]
#[error(
    "No queue is bound to exchange '{exchange}': nothing published to it would reach a consumer. Declare the consumer queue and bind it to the exchange (the consumer service does this when it starts; see the README's broker setup)"
)]
pub struct NoQueueBound {
    pub exchange: String,
}

/// Whether publishing again could succeed where `cause` failed: anything but a message the
/// broker returned as unroutable (see [`Unroutable`]). A connection that dropped, a channel that
/// closed, a nack and a confirm that timed out all happen while a broker restarts or sits under
/// a resource alarm, and clear up once it is back.
pub fn is_transient(cause: &anyhow::Error) -> bool {
    !cause.chain().any(|e| e.is::<Unroutable>() || e.is::<NoQueueBound>())
}

/// A batch the broker did not confirm in full.
///
/// The messages of a batch are sent one after the other without waiting, and their confirms are
/// collected together afterwards. Each message is confirmed or not on its own: `confirmed` counts
/// the ones the broker acked and routed, and `unsent` gives back every other one, in the order of
/// the batch, so the caller can publish exactly those again. A message is never in both, so a
/// message the broker confirmed is not sent twice, and one it refused or dropped is not lost. A
/// message whose confirm was lost, not refused, may have reached the broker, so publishing it
/// again can deliver it twice; consumers treat a record they already hold as a no-op.
#[derive(Debug, thiserror::Error)]
#[error("{confirmed} message(s) of the batch confirmed, then: {cause:#}")]
pub struct BatchPublishError {
    pub confirmed: u64,
    /// The messages of the batch the broker did not confirm, in order.
    pub unsent: Vec<DataMessage>,
    pub cause: anyhow::Error,
}

impl BatchPublishError {
    /// A failure before any message of the batch was confirmed.
    pub fn none_confirmed(unsent: Vec<DataMessage>, cause: anyhow::Error) -> Self {
        Self { confirmed: 0, unsent, cause }
    }

    /// Whether publishing `unsent` again could succeed (see [`is_transient`]).
    pub fn is_transient(&self) -> bool {
        is_transient(&self.cause)
    }
}

/// Publish a batch with `send`, which writes one payload to the broker and returns the future of
/// that message's confirm, and count the messages the broker confirmed.
///
/// Every message is sent before any confirm is awaited, so a batch costs one round trip to the
/// broker instead of one per message. The confirms are then awaited together, each on its own.
/// A message whose send failed ends the sending (the connection is gone, so the rest would fail
/// too); it and every message after it are given back unsent, and the confirms of the messages
/// sent before it are still collected, so none of those is sent again.
pub(crate) async fn publish_pipelined<S, SF, CF>(messages: Vec<DataMessage>, mut send: S) -> std::result::Result<(), BatchPublishError>
where
    S: FnMut(Vec<u8>) -> SF,
    SF: std::future::Future<Output = Result<CF>>,
    CF: std::future::Future<Output = Result<()>>,
{
    let mut in_flight = Vec::with_capacity(messages.len());
    let mut unsent: Vec<(usize, DataMessage)> = Vec::new();
    let mut cause: Option<anyhow::Error> = None;
    // Keep the most useful cause: a message the broker returned as unroutable cannot clear up by
    // publishing again, so it wins over a nack or a lost connection.
    let note = |cause: &mut Option<anyhow::Error>, new: anyhow::Error| {
        if cause.as_ref().is_none_or(|old| is_transient(old) && !is_transient(&new)) {
            *cause = Some(new);
        }
    };

    for (index, message) in messages.into_iter().enumerate() {
        if cause.is_some() {
            unsent.push((index, message));
            continue;
        }
        let wrapped = Message::Data(message);
        let sent = match serde_json::to_vec(&wrapped).context("Failed to serialize message") {
            Ok(payload) => send(payload).await,
            Err(e) => Err(e),
        };
        let Message::Data(message) = wrapped else { unreachable!("wrapped as Message::Data above") };
        match sent {
            Ok(confirm) => in_flight.push((index, message, confirm)),
            Err(e) => {
                note(&mut cause, e);
                unsent.push((index, message));
            }
        }
    }

    let mut confirmed = 0u64;
    for (index, message, confirm) in in_flight {
        match confirm.await {
            Ok(()) => confirmed += 1,
            Err(e) => {
                note(&mut cause, e);
                unsent.push((index, message));
            }
        }
    }

    match cause {
        None => Ok(()),
        Some(cause) => {
            unsent.sort_by_key(|(index, _)| *index);
            Err(BatchPublishError { confirmed, unsent: unsent.into_iter().map(|(_, m)| m).collect(), cause })
        }
    }
}

#[cfg_attr(feature = "test-support", mockall::automock)]
#[async_trait]
pub trait MessagePublisher: Send + Sync {
    async fn setup_exchange(&self, data_type: DataType) -> Result<()>;
    /// Fail if no queue is bound to the exchange of `data_type`, so a missing consumer queue
    /// shows before the download starts instead of after it. It asks the broker's management API
    /// (on `management_port`), because AMQP cannot list bindings and any probe message would reach
    /// the consumers. When the broker cannot be asked (no management plugin, or this user may not
    /// read it) the check is skipped and the first publish's `mandatory` return stays the guard.
    async fn check_bindings(&self, _data_type: DataType, _management_port: u16) -> Result<()> {
        Ok(())
    }
    async fn publish(&self, message: Message, data_type: DataType) -> Result<()>;
    /// Publish a batch and wait for its confirms together. On failure the error says how many of
    /// the batch's messages the broker confirmed and gives back the others.
    async fn publish_batch(&self, messages: Vec<DataMessage>, data_type: DataType) -> std::result::Result<(), BatchPublishError>;
    async fn send_file_complete(&self, data_type: DataType, file_name: &str, total_processed: u64, skipped_lines: u64) -> Result<()>;
    async fn send_extraction_complete(
        &self,
        version: &str,
        started_at: chrono::DateTime<chrono::Utc>,
        record_counts: std::collections::HashMap<String, u64>,
        skipped_line_counts: std::collections::HashMap<String, u64>,
        data_types: &[DataType],
    ) -> Result<()>;
    async fn close(&self) -> Result<()>;
}

pub struct MessageQueue {
    connection: Arc<RwLock<Option<Connection>>>,
    channel: Arc<RwLock<Option<Channel>>>,
    reconnect_mutex: tokio::sync::Mutex<()>,
    url: String,
    max_retries: u32,
    exchange_prefix: String,
    /// Whether the skipped binding check has been reported on this connection.
    binding_check_skipped: std::sync::atomic::AtomicBool,
}

impl MessageQueue {
    /// Build the fanout exchange name for a given data type (for example,
    /// `groovemap-musicbrainz-artists`).
    fn exchange_name(&self, data_type: DataType) -> String {
        format!("{}-{}", self.exchange_prefix, data_type)
    }

    pub async fn new(url: &str, max_retries: u32, exchange_prefix: &str) -> Result<Self> {
        // Normalize the AMQP URL to handle trailing slash consistently with Python extractor
        let normalized_url = Self::normalize_amqp_url(url)?;

        let mq = Self {
            connection: Arc::new(RwLock::new(None)),
            channel: Arc::new(RwLock::new(None)),
            reconnect_mutex: tokio::sync::Mutex::new(()),
            url: normalized_url,
            max_retries,
            exchange_prefix: exchange_prefix.to_string(),
            binding_check_skipped: std::sync::atomic::AtomicBool::new(false),
        };

        mq.connect().await?;
        Ok(mq)
    }

    /// Normalize AMQP URL to ensure compatibility with Python extractor
    ///
    /// Handles the case where a trailing slash in the URL (e.g., amqp://host:5672/)
    /// should be interpreted as the default vhost "/" rather than an empty vhost.
    /// This matches the behavior of Python's aio-pika library.
    pub(crate) fn normalize_amqp_url(url: &str) -> Result<String> {
        let mut parsed_url = Url::parse(url).context("Failed to parse AMQP URL")?;

        // Get the path (which represents the vhost)
        let path = parsed_url.path();

        // If path is "/" (trailing slash with no vhost), it means default vhost
        // lapin interprets this as empty vhost, so we need to remove the trailing slash
        // to make it connect to the default vhost "/"
        if path == "/" {
            parsed_url.set_path("");
        }
        // If path is empty, lapin correctly uses default vhost
        // If path is something else (e.g., "/groovemap"), lapin uses that vhost

        Ok(parsed_url.to_string())
    }

    async fn connect(&self) -> Result<()> {
        let mut retry_count = 0;
        let mut backoff = Duration::from_secs(1);

        loop {
            match self.try_connect().await {
                Ok(_) => {
                    info!("✅ Successfully connected to AMQP broker");
                    return Ok(());
                }
                Err(e) => {
                    retry_count += 1;
                    if retry_count >= self.max_retries {
                        return Err(e).context("Failed to connect to AMQP broker after retries");
                    }
                    warn!("⚠️ Failed to connect to AMQP (attempt {}/{}): {:#}", retry_count, self.max_retries, e);
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
        }
    }

    async fn try_connect(&self) -> Result<()> {
        // lapin's error already prints its cause (and lists it again as its source), so the cause
        // is formatted once here instead of chained: "IO error: Connection refused", not twice.
        let conn = Connection::connect(&self.url, ConnectionProperties::default())
            .await
            .map_err(|e| anyhow::anyhow!("Failed to establish AMQP connection: {e}"))?;

        let channel = conn.create_channel().await.context("Failed to create AMQP channel")?;

        // Enable publisher confirms
        channel.confirm_select(ConfirmSelectOptions::default()).await.context("Failed to enable publisher confirms")?;

        *self.connection.write().await = Some(conn);
        *self.channel.write().await = Some(channel);

        Ok(())
    }

    /// Properties for every published message, carrying the W3C trace context of the
    /// producer span this is called from.
    ///
    /// The header table is attached only when the propagator actually wrote something, so a
    /// build with traces disabled publishes exactly the frame it published before: the
    /// global propagator is then the SDK's no-op and the table stays empty.
    fn message_properties() -> BasicProperties {
        let mut headers = FieldTable::default();
        telemetry::inject_trace_context(&mut headers);

        let properties = BasicProperties::default()
            .with_content_type("application/json".into())
            .with_content_encoding("UTF-8".into())
            .with_delivery_mode(2); // Persistent

        if headers.inner().is_empty() {
            properties
        } else {
            properties.with_headers(headers)
        }
    }

    /// Await a publisher-confirm under a bounded deadline.
    ///
    /// A stalled broker (resource alarm / flow control) keeps the connection up
    /// while withholding acks, so an unbounded await never resolves. Timing out
    /// turns the wedge into an error the caller can count and retry, and lets
    /// the task fail cleanly instead of parking the whole pipeline.
    #[cfg(test)]
    async fn await_confirm<F>(confirm_future: F) -> Result<Confirmation>
    where
        F: std::future::Future<Output = lapin::Result<Confirmation>>,
    {
        Self::await_confirm_until(confirm_future, tokio::time::Instant::now() + PUBLISH_CONFIRM_TIMEOUT).await
    }

    /// [`MessageQueue::await_confirm`] with the deadline fixed by the caller, so the confirms of a
    /// batch each get [`PUBLISH_CONFIRM_TIMEOUT`] from when their message was sent, and a stalled
    /// broker costs the batch one timeout, not one per message.
    async fn await_confirm_until<F>(confirm_future: F, deadline: tokio::time::Instant) -> Result<Confirmation>
    where
        F: std::future::Future<Output = lapin::Result<Confirmation>>,
    {
        match tokio::time::timeout_at(deadline, confirm_future).await {
            Ok(result) => result.context("Failed to confirm message delivery"),
            Err(_) => {
                error!("❌ Publisher confirm timed out after {:?} — broker may be under a resource alarm", PUBLISH_CONFIRM_TIMEOUT);
                Err(anyhow::anyhow!("Timed out after {:?} waiting for publisher confirm", PUBLISH_CONFIRM_TIMEOUT))
            }
        }
    }

    /// Publish options for every extractor publish.
    ///
    /// `mandatory` is required for correctness, not politeness: a publisher confirm on a
    /// fanout exchange with zero bound queues still returns `basic.ack`, so without this
    /// flag the broker silently drops the message and the extractor records the file as
    /// Completed. With `mandatory` set, an unroutable message comes back as a
    /// `basic.return` attached to the confirmation and is treated as a delivery failure.
    fn publish_options() -> BasicPublishOptions {
        BasicPublishOptions { mandatory: true, ..Default::default() }
    }

    /// Write one already-serialized payload to the broker and return the future of its confirm,
    /// which requires both a broker ack and proof that the message was routable. The confirm is
    /// not awaited here, so a batch can send every message before it waits for any of them.
    async fn send_payload(
        &self,
        channel: &Channel,
        exchange_name: &str,
        payload: &[u8],
    ) -> Result<impl std::future::Future<Output = Result<()>> + use<>> {
        let publish = channel
            .basic_publish(exchange_name.into(), "".into(), Self::publish_options(), payload, Self::message_properties())
            .await
            .context("Failed to publish message")?;

        let sent_at = tokio::time::Instant::now();
        let exchange_name = exchange_name.to_string();
        Ok(async move {
            // Time only the confirm wait, not serialization or the basic_publish write — this is
            // the broker-side latency the `groovemap.extraction.publish.confirm.duration`
            // histogram is meant to show, and the signal that goes flat when RabbitMQ trips a
            // resource alarm. In a batch it runs from the send, so it includes the sends after it.
            let confirm = Self::await_confirm_until(publish, sent_at + PUBLISH_CONFIRM_TIMEOUT).await;
            telemetry::record_publish_confirm(sent_at.elapsed());
            let confirm = confirm?;

            let acked = confirm.is_ack();
            let returned = confirm.take_message().map(|returned| (returned.reply_code, returned.reply_text.to_string()));

            let result = check_confirmation(&exchange_name, acked, returned);
            if result.is_ok() {
                // Only a confirmed, routable message counts as sent.
                telemetry::record_messages_sent(&exchange_name, 1);
            }
            result
        })
    }

    /// Publish one payload and wait for its confirm.
    async fn publish_payload(&self, channel: &Channel, exchange_name: &str, payload: &[u8]) -> Result<()> {
        self.send_payload(channel, exchange_name, payload).await?.await
    }

    /// How many bindings have `exchange_name` as their source, read from the management API on
    /// `management_port` of the broker host with the connection's own credentials. An error says
    /// why the broker could not be asked, which is not the same as there being no binding.
    async fn exchange_bindings(&self, exchange_name: &str, management_port: u16) -> std::result::Result<usize, String> {
        let url = Url::parse(&self.url).map_err(|e| e.to_string())?;
        let host = url.host_str().ok_or("the AMQP URL has no host")?;
        let host = if host.contains(':') { format!("[{host}]") } else { host.to_string() };
        let vhost = match url.path().trim_start_matches('/') {
            "" => "/".to_string(),
            path => urlencoding::decode(path).map_err(|e| e.to_string())?.into_owned(),
        };
        let endpoint = format!(
            "http://{host}:{management_port}/api/exchanges/{}/{}/bindings/source",
            urlencoding::encode(&vhost),
            urlencoding::encode(exchange_name)
        );
        let user = urlencoding::decode(url.username()).map_err(|e| e.to_string())?.into_owned();
        let password = urlencoding::decode(url.password().unwrap_or("")).map_err(|e| e.to_string())?.into_owned();

        // Short timeouts: a silent port must not hold up a run.
        let client = reqwest::Client::builder()
            // Credentials go straight to the broker host, never through a proxy from the environment.
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| e.to_string())?;
        let response = client
            .get(&endpoint)
            .basic_auth(user, Some(password))
            .send()
            .await
            .map_err(|e| format!("{host}:{management_port} is unreachable: {}", e.without_url()))?;
        match response.status() {
            status if status.is_success() => {}
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => {
                return Err(format!("{host}:{management_port} refused the login or the user has no `management` tag (HTTP {})", response.status()));
            }
            status => return Err(format!("{host}:{management_port} answered HTTP {status}")),
        }
        let bindings: Vec<serde_json::Value> = response.json().await.map_err(|e| format!("unreadable answer: {e}"))?;
        Ok(bindings.len())
    }

    async fn get_channel(&self) -> Result<Channel> {
        if let Some(channel) = self.connected_channel().await {
            return Ok(channel);
        }

        // Slow path: serialize reconnection attempts to prevent multiple
        // concurrent callers from racing to create separate connections.
        let _reconnect_guard = self.reconnect_mutex.lock().await;

        // Re-check after acquiring the mutex — another caller may have
        // already reconnected while we were waiting.
        if let Some(channel) = self.connected_channel().await {
            return Ok(channel);
        }

        warn!("⚠️ AMQP channel lost, attempting to reconnect...");
        telemetry::record_reconnect(telemetry::MESSAGING_SYSTEM_RABBITMQ);
        self.connect().await?;

        self.channel.read().await.as_ref().cloned().ok_or_else(|| anyhow::anyhow!("Failed to get channel after reconnection"))
    }

    async fn connected_channel(&self) -> Option<Channel> {
        self.channel.read().await.as_ref().filter(|channel| channel.status().connected()).cloned()
    }
}

#[async_trait]
impl MessagePublisher for MessageQueue {
    async fn setup_exchange(&self, data_type: DataType) -> Result<()> {
        let channel = self.get_channel().await?;
        let exchange_name = self.exchange_name(data_type);

        channel
            .exchange_declare(
                exchange_name.as_str().into(),
                AMQP_EXCHANGE_TYPE,
                ExchangeDeclareOptions { durable: true, auto_delete: false, ..Default::default() },
                FieldTable::default(),
            )
            .await
            .context(format!("Failed to declare fanout exchange for {}", data_type))?;

        debug!("✅ Declared fanout exchange: {}", exchange_name);

        Ok(())
    }

    async fn check_bindings(&self, data_type: DataType, management_port: u16) -> Result<()> {
        let exchange_name = self.exchange_name(data_type);
        match self.exchange_bindings(&exchange_name, management_port).await {
            Ok(0) => Err(NoQueueBound { exchange: exchange_name }.into()),
            Ok(bound) => {
                debug!("✅ Exchange {} has {} binding(s)", exchange_name, bound);
                Ok(())
            }
            Err(reason) => {
                // One line per connection, not per exchange and poll: the cause is the same.
                if !self.binding_check_skipped.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    warn!(
                        "⚠️ Skipping the check that a queue is bound to each exchange: the broker's management API could not be read ({}). A queue that is not bound will show only after the download, when the first publish is returned as unroutable. To enable the check, give the broker user the `management` tag and set RABBITMQ_MANAGEMENT_PORT",
                        reason
                    );
                }
                Ok(())
            }
        }
    }

    async fn publish(&self, message: Message, data_type: DataType) -> Result<()> {
        let channel = self.get_channel().await?;
        let exchange_name = self.exchange_name(data_type);
        let payload = serde_json::to_vec(&message).context("Failed to serialize message")?;

        // A control message (file-complete, extraction-complete) is a batch of one, and gets
        // the same PRODUCER span as a data batch so every published frame carries a
        // `traceparent` a consumer can hang its `process` span off.
        let span = telemetry::publish_span(&exchange_name);
        self.publish_payload(&channel, &exchange_name, &payload).instrument(span).await
    }

    async fn publish_batch(&self, messages: Vec<DataMessage>, data_type: DataType) -> std::result::Result<(), BatchPublishError> {
        let channel = match self.get_channel().await {
            Ok(channel) => channel,
            Err(cause) => return Err(BatchPublishError::none_confirmed(messages, cause)),
        };
        let exchange_name = self.exchange_name(data_type);

        // One PRODUCER span per BATCH, not per message: a monthly dump is O(100M) records
        // and a span each would swamp the collector for no added detail. Every message in
        // the batch is injected with this span's context.
        let span = telemetry::publish_span(&exchange_name);

        let (channel, exchange_name) = (&channel, exchange_name.as_str());
        publish_pipelined(messages, move |payload| async move { self.send_payload(channel, exchange_name, &payload).await })
            .instrument(span)
            .await
    }

    async fn send_file_complete(&self, data_type: DataType, file_name: &str, total_processed: u64, skipped_lines: u64) -> Result<()> {
        let message = FileCompleteMessage {
            data_type: data_type.to_string(),
            timestamp: chrono::Utc::now(),
            total_processed,
            file: file_name.to_string(),
            skipped_lines,
        };

        self.publish(Message::FileComplete(message), data_type).await?;

        info!("🎉 File processing complete for {}! Total records processed: {}, lines skipped: {}", data_type, total_processed, skipped_lines);

        Ok(())
    }

    async fn send_extraction_complete(
        &self,
        version: &str,
        started_at: chrono::DateTime<chrono::Utc>,
        record_counts: std::collections::HashMap<String, u64>,
        skipped_line_counts: std::collections::HashMap<String, u64>,
        data_types: &[DataType],
    ) -> Result<()> {
        let message =
            ExtractionCompleteMessage { version: version.to_string(), timestamp: chrono::Utc::now(), started_at, record_counts, skipped_line_counts };

        // Publish to specified data type exchanges so every consumer queue receives it
        // Attempt all exchanges before returning, so a single failure doesn't prevent
        // other consumers from receiving the signal
        let mut errors = Vec::new();
        let mut permanent = None;
        for data_type in data_types {
            if let Err(e) = self.publish(Message::ExtractionComplete(message.clone()), *data_type).await {
                error!("❌ Failed to send extraction_complete to {}: {:#}", data_type, e);
                errors.push(format!("{}: {:#}", data_type, e));
                if permanent.is_none() && !is_transient(&e) {
                    permanent = Some(e);
                }
            }
        }

        if errors.is_empty() {
            info!("🏁 Extraction complete message sent to all {} exchanges (version: {})", data_types.len(), version,);
        } else {
            let succeeded = data_types.len() - errors.len();
            warn!("⚠️ Extraction complete sent to {}/{} exchanges (version: {})", succeeded, data_types.len(), version,);
            let summary = format!("Failed to send extraction_complete to {} exchange(s): {}", errors.len(), errors.join("; "));
            // Keep a failure that sending again cannot fix in the chain, so the caller does not
            // wait out an outage for it (see `is_transient`).
            return Err(match permanent {
                Some(e) => e.context(summary),
                None => anyhow::anyhow!(summary),
            });
        }

        Ok(())
    }

    async fn close(&self) -> Result<()> {
        // Best-effort on both halves: a channel-close error (typical when the
        // broker already dropped the connection) must not skip the connection
        // close. Every call site except one already treats close() as
        // best-effort (`let _ = mq.close().await;`); make the implementation
        // match that contract instead of early-returning via `?` and leaving
        // the connection open.
        if let Some(channel) = self.channel.write().await.take()
            && let Err(e) = channel.close(200, "Normal shutdown".into()).await
        {
            warn!("⚠️ Failed to close AMQP channel cleanly: {:#}", e);
        }

        if let Some(conn) = self.connection.write().await.take()
            && let Err(e) = conn.close(200, "Normal shutdown".into()).await
        {
            warn!("⚠️ Failed to close AMQP connection cleanly: {:#}", e);
        }

        info!("🔌 AMQP connection closed");
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/message_queue_tests.rs"]
mod tests;
