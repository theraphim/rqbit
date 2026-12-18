use std::collections::HashSet;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use backon::BackoffBuilder;
use backon::ExponentialBuilder;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::Either;
use futures::stream::BoxStream;
use futures::stream::FuturesUnordered;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::trace_span;
use url::Url;

use crate::tracker_comms_http;
use crate::tracker_comms_udp;
use crate::tracker_comms_udp::UdpTrackerClient;
use librqbit_core::hash_id::Id20;

pub struct TrackerComms;

struct TrackerCommsInner {
    info_hash: Id20,
    peer_id: Id20,
    key: u32,
    // This MUST be set as trackers don't work with 0 port.
    announce_port: u16,
    force_tracker_interval: Option<Duration>,
    reqwest_client: reqwest::Client,
    udp_client: UdpTrackerClient,
    stats: Box<dyn TorrentStatsProvider>,
    trackers: Vec<TrackedTracker>,
    completed_flag: AtomicBool,
    completed_notify: Notify,
    stop_token: CancellationToken,
    stopped_sent: AtomicBool,
}

struct TrackedTracker {
    url: SupportedTracker,
    announced: AtomicBool,
    tracker_id: Mutex<Option<Vec<u8>>>,
    announced_udp_addrs: Mutex<Vec<SocketAddr>>,
}

#[derive(Clone)]
pub struct TrackerCommsHandle {
    inner: Arc<TrackerCommsInner>,
}

impl TrackerCommsHandle {
    pub fn key(&self) -> u32 {
        self.inner.key
    }

    pub fn has_announced(&self) -> bool {
        self.inner
            .trackers
            .iter()
            .any(|t| t.announced.load(Ordering::Acquire))
    }

    pub fn notify_completed(&self) {
        self.inner.completed_flag.store(true, Ordering::Release);
        self.inner.completed_notify.notify_waiters();
    }

    pub async fn stop(&self, final_stats: TrackerCommsStats, timeout: Duration) {
        self.inner.stop_token.cancel();
        if self.inner.stopped_sent.swap(true, Ordering::AcqRel) {
            return;
        }
        let announced: Vec<&TrackedTracker> = self
            .inner
            .trackers
            .iter()
            .filter(|t| t.announced.load(Ordering::Acquire))
            .collect();
        if announced.is_empty() {
            return;
        }
        let _ = tokio::time::timeout(
            timeout,
            futures::future::join_all(
                announced
                    .into_iter()
                    .map(|t| self.inner.send_stopped(t, &final_stats, timeout)),
            ),
        )
        .await;
    }
}

#[derive(Default)]
pub enum TrackerCommsStatsState {
    #[default]
    None,
    Initializing,
    Paused,
    Live,
}

#[derive(Default)]
pub struct TrackerCommsStats {
    pub uploaded_bytes: u64,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub torrent_state: TrackerCommsStatsState,
}

impl TrackerCommsStats {
    pub fn get_left_to_download_bytes(&self) -> u64 {
        let total = self.total_bytes;
        let down = self.downloaded_bytes;
        if total >= down {
            return total - down;
        }
        0
    }

    pub fn is_completed(&self) -> bool {
        self.total_bytes > 0 && self.downloaded_bytes >= self.total_bytes
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;
}

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        Default::default()
    }
}

type Sender = tokio::sync::mpsc::Sender<SocketAddr>;

enum SupportedTracker {
    Udp(Url),
    Http(Url),
}

impl std::fmt::Debug for SupportedTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SupportedTracker::Udp(u) => std::fmt::Display::fmt(u, f),
            SupportedTracker::Http(u) => std::fmt::Display::fmt(u, f),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum UdpTrackerResolveResult {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
) -> anyhow::Result<UdpTrackerResolveResult> {
    let res = match host {
        url::Host::Domain(name) => {
            // Use the first IPv4 and the first IPv6 addresses only.

            let mut v4: Option<SocketAddrV4> = None;
            let mut v6: Option<SocketAddrV6> = None;
            for addr in tokio::net::lookup_host((name, port))
                .await
                .with_context(|| format!("error looking up hostname {name}"))?
            {
                match (v4, v6, addr) {
                    (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
                    (_, None, SocketAddr::V6(addr)) => v6 = Some(addr),
                    _ => continue,
                }
            }
            let res = match (v4, v6) {
                (Some(v4), Some(v6)) => UdpTrackerResolveResult::Two(v4, v6),
                (Some(v4), None) => UdpTrackerResolveResult::One(v4.into()),
                (None, Some(v6)) => UdpTrackerResolveResult::One(v6.into()),
                _ => anyhow::bail!("zero addresses returned looking up {name}"),
            };
            trace!(?res, "resolved");
            res
        }
        url::Host::Ipv4(addr) => UdpTrackerResolveResult::One((addr, port).into()),
        url::Host::Ipv6(addr) => UdpTrackerResolveResult::One((addr, port).into()),
    };
    Ok(res)
}

fn build_http_tracker_url(tracker_url: &Url, request: &tracker_comms_http::TrackerRequest<'_>) -> Url {
    let mut url = tracker_url.clone();
    let mut queries = request.as_querystring();
    if let Some(url_query) = url.query() {
        queries.push_str(&format!("&{}", url_query));
    }
    url.set_query(Some(&queries));
    url
}

fn record_announced_udp_addr(tracker: &TrackedTracker, addr: SocketAddr) {
    let mut addrs = tracker.announced_udp_addrs.lock();
    if !addrs.contains(&addr) {
        addrs.push(addr);
    }
}

enum WaitOutcome {
    Stopped,
    Completed,
    Elapsed,
}

impl TrackerComms {
    // TODO: fix too many args
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        info_hash: Id20,
        peer_id: Id20,
        trackers: HashSet<Url>,
        stats: Box<dyn TorrentStatsProvider>,
        force_interval: Option<Duration>,
        announce_port: u16,
        reqwest_client: reqwest::Client,
        udp_client: UdpTrackerClient,
    ) -> Option<(BoxStream<'static, SocketAddr>, TrackerCommsHandle)> {
        let trackers = trackers
            .into_iter()
            .filter_map(|t| match t.scheme() {
                "http" | "https" => Some(TrackedTracker {
                    url: SupportedTracker::Http(t),
                    announced: AtomicBool::new(false),
                    tracker_id: Mutex::new(None),
                    announced_udp_addrs: Mutex::new(Vec::new()),
                }),
                "udp" => Some(TrackedTracker {
                    url: SupportedTracker::Udp(t),
                    announced: AtomicBool::new(false),
                    tracker_id: Mutex::new(None),
                    announced_udp_addrs: Mutex::new(Vec::new()),
                }),
                _ => {
                    debug!("unsupported tracker URL: {}", t);
                    None
                }
            })
            .collect::<Vec<_>>();
        if trackers.is_empty() {
            debug!(?info_hash, "trackers list is empty");
            return None;
        }

        tracing::trace!(
            trackers = ?trackers.iter().map(|t| &t.url).collect::<Vec<_>>()
        );

        let inner = Arc::new(TrackerCommsInner {
            info_hash,
            peer_id,
            key: rand::random(),
            announce_port,
            force_tracker_interval: force_interval,
            reqwest_client,
            udp_client,
            stats,
            trackers,
            completed_flag: AtomicBool::new(false),
            completed_notify: Notify::new(),
            stop_token: CancellationToken::new(),
            stopped_sent: AtomicBool::new(false),
        });
        let handle = TrackerCommsHandle {
            inner: inner.clone(),
        };

        let s = async_stream::stream! {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<SocketAddr>(16);
            let mut futures = FuturesUnordered::new();
            for tracker in &inner.trackers {
                futures.push(inner.add_tracker(tracker, tx.clone()));
            }
            drop(tx);
            while !futures.is_empty() {
                tokio::select! {
                    _ = inner.stop_token.cancelled() => {
                        break;
                    }
                    addr = rx.recv() => {
                        if let Some(addr) = addr {
                            yield addr;
                        }
                    }
                    e = futures.next(), if !futures.is_empty() => {
                        if let Some(Err(e)) = e {
                            debug!("error: {e}");
                        }
                    }
                }
            }
        };

        Some((s.boxed(), handle))
    }
}

impl TrackerCommsInner {
    async fn wait_or_event(&self, duration: Duration, watch_completed: bool) -> WaitOutcome {
        if self.stop_token.is_cancelled() {
            return WaitOutcome::Stopped;
        }
        let notified = self.completed_notify.notified();
        tokio::pin!(notified);
        if watch_completed {
            // Register the waiter before loading completed_flag so no wakeup can be lost.
            notified.as_mut().enable();
            if self.completed_flag.load(Ordering::Acquire) {
                return WaitOutcome::Completed;
            }
        }
        tokio::select! {
            _ = self.stop_token.cancelled() => WaitOutcome::Stopped,
            _ = notified, if watch_completed => WaitOutcome::Completed,
            _ = tokio::time::sleep(duration) => WaitOutcome::Elapsed,
        }
    }

    async fn send_stopped(
        &self,
        tracker: &TrackedTracker,
        final_stats: &TrackerCommsStats,
        timeout: Duration,
    ) {
        match &tracker.url {
            SupportedTracker::Http(tracker_url) => {
                let saved_tracker_id = tracker.tracker_id.lock().clone();
                let request = tracker_comms_http::TrackerRequest {
                    info_hash: &self.info_hash,
                    peer_id: &self.peer_id,
                    port: self.announce_port,
                    uploaded: final_stats.uploaded_bytes,
                    downloaded: final_stats.downloaded_bytes,
                    left: final_stats.get_left_to_download_bytes(),
                    compact: true,
                    no_peer_id: false,
                    event: Some(tracker_comms_http::TrackerRequestEvent::Stopped),
                    ip: None,
                    numwant: Some(0),
                    key: Some(self.key),
                    trackerid: saved_tracker_id.as_deref(),
                };
                let url = build_http_tracker_url(tracker_url, &request);
                let response = match self.reqwest_client.get(url).timeout(timeout).send().await {
                    Ok(r) => r,
                    Err(e) => {
                        debug!(tracker = %tracker_url, "error sending stopped to HTTP tracker: {e:#}");
                        return;
                    }
                };
                if !response.status().is_success() {
                    debug!(
                        tracker = %tracker_url,
                        status = ?response.status(),
                        "HTTP tracker returned non-success status for stopped"
                    );
                    return;
                }
                if let Ok(bytes) = response.bytes().await
                    && let Ok((error, _)) =
                        bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
                {
                    debug!(
                        tracker = %tracker_url,
                        failure_reason = %error.failure_reason,
                        "HTTP tracker returned failure for stopped"
                    );
                }
            }
            SupportedTracker::Udp(tracker_url) => {
                let addrs = tracker.announced_udp_addrs.lock().clone();
                if addrs.is_empty() {
                    return;
                }
                let futs = addrs.into_iter().map(|addr| {
                    let fields = tracker_comms_udp::AnnounceFields {
                        info_hash: self.info_hash,
                        peer_id: self.peer_id,
                        downloaded: final_stats.downloaded_bytes,
                        left: final_stats.get_left_to_download_bytes(),
                        uploaded: final_stats.uploaded_bytes,
                        event: tracker_comms_udp::EVENT_STOPPED,
                        key: self.key,
                        num_want: 0,
                        port: self.announce_port,
                    };
                    async move {
                        if let Err(e) = self.udp_client.announce(addr, fields).await {
                            debug!(
                                tracker = %tracker_url,
                                ?addr,
                                "error sending stopped to UDP tracker: {e:#}"
                            );
                        }
                    }
                });
                futures::future::join_all(futs).await;
            }
        }
    }

    fn add_tracker<'a>(
        &'a self,
        tracker: &'a TrackedTracker,
        tx: Sender,
    ) -> Either<
        impl std::future::Future<Output = anyhow::Result<()>> + 'a + Send,
        impl std::future::Future<Output = anyhow::Result<()>> + 'a + Send,
    > {
        let info_hash = self.info_hash;
        match &tracker.url {
            SupportedTracker::Udp(url) => {
                let span = debug_span!(
                    parent: None,
                    "udp_tracker",
                    tracker = %url,
                    info_hash = ?info_hash
                );
                self.task_single_tracker_monitor_udp(tracker, url, tx)
                    .instrument(span)
                    .right_future()
            }
            SupportedTracker::Http(url) => {
                let span = debug_span!(
                    parent: None,
                    "http_tracker",
                    tracker = %url,
                    info_hash = ?info_hash
                );
                self.task_single_tracker_monitor_http(tracker, url, tx)
                    .instrument(span)
                    .left_future()
            }
        }
    }

    async fn task_single_tracker_monitor_http(
        &self,
        tracker: &TrackedTracker,
        tracker_url: &Url,
        tx: Sender,
    ) -> anyhow::Result<()> {
        trace!(url = %tracker_url, "starting monitor");
        let mut started_sent = false;
        let mut completed_sent = false;

        loop {
            if self.stop_token.is_cancelled() {
                return Ok(());
            }

            let event = if !started_sent {
                Some(tracker_comms_http::TrackerRequestEvent::Started)
            } else if self.completed_flag.load(Ordering::Acquire) && !completed_sent {
                Some(tracker_comms_http::TrackerRequestEvent::Completed)
            } else {
                None
            };

            let mut backoff = ExponentialBuilder::new()
                .without_max_times()
                .with_jitter()
                .with_factor(2.)
                .with_min_delay(Duration::from_secs(10))
                .with_max_delay(Duration::from_secs(600))
                .build();

            let interval = loop {
                if self.stop_token.is_cancelled() {
                    return Ok(());
                }
                let res = tokio::select! {
                    _ = self.stop_token.cancelled() => return Ok(()),
                    r = self.tracker_one_request_http(tracker, tracker_url, event, &tx) => r,
                };
                match res {
                    Ok(interval) => break Some(interval),
                    Err(err) => {
                        let retry_in = backoff.next().unwrap_or(Duration::from_secs(600));
                        debug!(?retry_in, "error calling tracker: {err:#}");
                        // Only wake early for completion when retrying a periodic (None) request;
                        // retrying Started must finish first, and retrying Completed must back off.
                        let watch_completed = event.is_none() && started_sent && !completed_sent;
                        match self.wait_or_event(retry_in, watch_completed).await {
                            WaitOutcome::Stopped => return Ok(()),
                            WaitOutcome::Completed => break None,
                            WaitOutcome::Elapsed => {}
                        }
                    }
                }
            };

            let Some(interval) = interval else {
                continue;
            };

            match event {
                Some(tracker_comms_http::TrackerRequestEvent::Started) => {
                    started_sent = true;
                    tracker.announced.store(true, Ordering::Release);
                }
                Some(tracker_comms_http::TrackerRequestEvent::Completed) => {
                    completed_sent = true;
                }
                Some(tracker_comms_http::TrackerRequestEvent::Stopped) | None => {}
            }

            if !completed_sent && self.completed_flag.load(Ordering::Acquire) {
                continue;
            }

            let interval = self.force_tracker_interval.unwrap_or(interval);
            debug!("sleeping for {:?} after calling tracker", interval);
            match self.wait_or_event(interval, !completed_sent).await {
                WaitOutcome::Stopped => return Ok(()),
                WaitOutcome::Completed | WaitOutcome::Elapsed => {}
            }
        }
    }

    async fn tracker_one_request_http(
        &self,
        tracker: &TrackedTracker,
        tracker_url: &Url,
        event: Option<tracker_comms_http::TrackerRequestEvent>,
        tx: &Sender,
    ) -> anyhow::Result<Duration> {
        let stats = self.stats.get();
        let saved_tracker_id = tracker.tracker_id.lock().clone();
        let request = tracker_comms_http::TrackerRequest {
            info_hash: &self.info_hash,
            peer_id: &self.peer_id,
            port: self.announce_port,
            uploaded: stats.uploaded_bytes,
            downloaded: stats.downloaded_bytes,
            left: stats.get_left_to_download_bytes(),
            compact: true,
            no_peer_id: false,
            event,
            ip: None,
            numwant: None,
            key: Some(self.key),
            trackerid: saved_tracker_id.as_deref(),
        };

        let url = build_http_tracker_url(tracker_url, &request);

        let response: reqwest::Response = self.reqwest_client.get(url).send().await?;
        if !response.status().is_success() {
            anyhow::bail!("tracker responded with {:?}", response.status());
        }
        let bytes = response.bytes().await?;
        if let Ok((error, _)) =
            bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
        {
            anyhow::bail!(
                "tracker returned failure. Failure reason: {}",
                error.failure_reason
            )
        };
        let response = bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse>(&bytes)
            .map_err(|e| {
                tracing::trace!("error deserializing TrackerResponse: {e:#}");
                e.into_kind()
            })?
            .0;

        if let Some(tid) = response.tracker_id.as_ref() {
            *tracker.tracker_id.lock() = Some(tid.as_ref().to_vec());
        }
        tracker.announced.store(true, Ordering::Release);

        for peer in response.iter_peers() {
            tx.send(peer).await?;
        }
        Ok(Duration::from_secs(
            response.min_interval.unwrap_or(response.interval),
        ))
    }

    async fn task_single_tracker_monitor_udp(
        &self,
        tracker: &TrackedTracker,
        url: &Url,
        tx: Sender,
    ) -> anyhow::Result<()> {
        if url.scheme() != "udp" {
            bail!("expected UDP scheme in {}", url);
        }
        let (host, port) = (
            url.host().context("missing host")?,
            url.port().context("missing port")?,
        );

        let mut started_sent = false;
        let mut completed_sent = false;
        let mut last_interval: Option<Duration> = None;
        let mut prev_addrs: Option<UdpTrackerResolveResult> = None;

        loop {
            if self.stop_token.is_cancelled() {
                return Ok(());
            }

            let mut resolve_backoff = ExponentialBuilder::new()
                .without_max_times()
                .with_max_delay(Duration::from_secs(60))
                .with_jitter()
                .build();

            let addrs = loop {
                if self.stop_token.is_cancelled() {
                    return Ok(());
                }
                let res = tokio::select! {
                    _ = self.stop_token.cancelled() => return Ok(()),
                    r = udp_tracker_to_socket_addrs(host.clone(), port)
                        .instrument(trace_span!("resolve", ?host)) => {
                        r.or_else(|err| prev_addrs.ok_or(err))
                    }
                };
                match res {
                    Ok(addrs) => break addrs,
                    Err(err) => {
                        let retry_in = resolve_backoff.next().unwrap_or(Duration::from_secs(60));
                        debug!(retry_in = ?retry_in, "error resolving tracker: {err:#}");
                        let watch_completed = started_sent
                            && !completed_sent
                            && !self.completed_flag.load(Ordering::Acquire);
                        if matches!(
                            self.wait_or_event(retry_in, watch_completed).await,
                            WaitOutcome::Stopped
                        ) {
                            return Ok(());
                        }
                    }
                }
            };

            prev_addrs = Some(addrs);

            let event = if !started_sent {
                tracker_comms_udp::EVENT_STARTED
            } else if self.completed_flag.load(Ordering::Acquire) && !completed_sent {
                tracker_comms_udp::EVENT_COMPLETED
            } else {
                tracker_comms_udp::EVENT_NONE
            };

            let announce_res = match addrs {
                UdpTrackerResolveResult::One(addr) => {
                    tokio::select! {
                        _ = self.stop_token.cancelled() => return Ok(()),
                        r = self.tracker_one_request_udp(tracker, addr, event, &tx)
                            .instrument(trace_span!("udp request", ?addr)) => r,
                    }
                }
                UdpTrackerResolveResult::Two(v4, v6) => {
                    let (r4, r6) = tokio::select! {
                        _ = self.stop_token.cancelled() => return Ok(()),
                        r = async {
                            tokio::join!(
                                self.tracker_one_request_udp(tracker, v4.into(), event, &tx)
                                    .instrument(trace_span!("udp request", addr=?v4)),
                                self.tracker_one_request_udp(tracker, v6.into(), event, &tx)
                                    .instrument(trace_span!("udp request", addr=?v6))
                            )
                        } => r,
                    };
                    r4.or(r6)
                }
            };

            let sleep_interval = match announce_res {
                Ok(sleep) => {
                    match event {
                        tracker_comms_udp::EVENT_STARTED => {
                            started_sent = true;
                            tracker.announced.store(true, Ordering::Release);
                        }
                        tracker_comms_udp::EVENT_COMPLETED => {
                            completed_sent = true;
                        }
                        _ => {}
                    }
                    if !completed_sent && self.completed_flag.load(Ordering::Acquire) {
                        continue;
                    }
                    let interval = self.force_tracker_interval.unwrap_or(sleep);
                    last_interval = Some(interval);
                    interval
                }
                Err(_) => self
                    .force_tracker_interval
                    .unwrap_or_else(|| last_interval.unwrap_or(Duration::from_secs(60))),
            };

            let watch_completed = !completed_sent
                && (event == tracker_comms_udp::EVENT_NONE || (started_sent && announce_res.is_ok()));
            trace!(interval = ?sleep_interval, "sleeping");
            match self.wait_or_event(sleep_interval, watch_completed).await {
                WaitOutcome::Stopped => return Ok(()),
                WaitOutcome::Completed | WaitOutcome::Elapsed => {}
            }
        }
    }

    async fn tracker_one_request_udp(
        &self,
        tracker: &TrackedTracker,
        addr: SocketAddr,
        event: u32,
        tx: &Sender,
    ) -> anyhow::Result<Duration> {
        use tracker_comms_udp::*;

        let stats = self.stats.get();
        let request = AnnounceFields {
            info_hash: self.info_hash,
            peer_id: self.peer_id,
            downloaded: stats.downloaded_bytes,
            left: stats.get_left_to_download_bytes(),
            uploaded: stats.uploaded_bytes,
            event,
            key: self.key,
            num_want: -1,
            port: self.announce_port,
        };

        match self.udp_client.announce(addr, request).await {
            Ok(response) => {
                trace!(len = response.addrs.len(), "received announce response");
                record_announced_udp_addr(tracker, addr);
                tracker.announced.store(true, Ordering::Release);
                for addr in response.addrs {
                    tx.send(addr).await.context("rx closed")?;
                }
                let sleep = response.interval.max(5);
                let sleep = Duration::from_secs(sleep as u64);
                Ok(sleep)
            }
            Err(e) => {
                debug!(?addr, "error reading announce response: {e:#}");
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use futures::StreamExt;
    use librqbit_core::hash_id::Id20;
    use parking_lot::Mutex;
    use tokio::net::{TcpListener, TcpStream, UdpSocket};
    use tokio_util::sync::CancellationToken;
    use url::Url;

    use super::{
        TorrentStatsProvider, TrackerComms, TrackerCommsStats, TrackerCommsStatsState,
    };
    use crate::tracker_comms_udp::{
        EVENT_COMPLETED, EVENT_NONE, EVENT_STARTED, EVENT_STOPPED,
    };

    struct DynamicStats {
        uploaded: AtomicU64,
        downloaded: AtomicU64,
        total: AtomicU64,
    }

    impl DynamicStats {
        fn new(downloaded: u64, total: u64, uploaded: u64) -> Arc<Self> {
            Arc::new(Self {
                uploaded: AtomicU64::new(uploaded),
                downloaded: AtomicU64::new(downloaded),
                total: AtomicU64::new(total),
            })
        }

        fn set(&self, downloaded: u64, total: u64, uploaded: u64) {
            self.downloaded.store(downloaded, Ordering::Relaxed);
            self.total.store(total, Ordering::Relaxed);
            self.uploaded.store(uploaded, Ordering::Relaxed);
        }
    }

    impl TorrentStatsProvider for Arc<DynamicStats> {
        fn get(&self) -> TrackerCommsStats {
            TrackerCommsStats {
                uploaded_bytes: self.uploaded.load(Ordering::Relaxed),
                downloaded_bytes: self.downloaded.load(Ordering::Relaxed),
                total_bytes: self.total.load(Ordering::Relaxed),
                torrent_state: TrackerCommsStatsState::Live,
            }
        }
    }

    fn parse_query(target: &str) -> HashMap<String, String> {
        let qs = target.split_once('?').map(|(_, q)| q).unwrap_or("");
        qs.split('&')
            .filter(|kv| !kv.is_empty())
            .filter_map(|kv| {
                let (k, v) = kv.split_once('=')?;
                Some((k.to_owned(), v.to_owned()))
            })
            .collect()
    }

    async fn read_http_request(sock: &TcpStream) -> Option<String> {
        let mut buf = vec![0u8; 4096];
        loop {
            sock.readable().await.ok()?;
            match sock.try_read(&mut buf) {
                Ok(0) => return None,
                Ok(n) => return Some(String::from_utf8_lossy(&buf[..n]).into_owned()),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => return None,
            }
        }
    }

    async fn write_all_tcp(sock: &TcpStream, mut data: &[u8]) {
        while !data.is_empty() {
            if sock.writable().await.is_err() {
                return;
            }
            match sock.try_write(data) {
                Ok(0) => return,
                Ok(n) => data = &data[n..],
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => return,
            }
        }
    }

    async fn spawn_mock_http_tracker(
        tracker_id: Option<&'static [u8]>,
        empty_on_stopped: bool,
        hang_on_stopped: bool,
    ) -> (
        Url,
        Arc<Mutex<Vec<HashMap<String, String>>>>,
        CancellationToken,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = Url::parse(&format!("http://{addr}/announce")).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();

        let requests_task = requests.clone();
        let cancel_task = cancel.clone();
        tokio::spawn(async move {
            loop {
                let (sock, _) = tokio::select! {
                    _ = cancel_task.cancelled() => break,
                    res = listener.accept() => match res {
                        Ok(r) => r,
                        Err(_) => break,
                    }
                };
                let requests_conn = requests_task.clone();
                let cancel_conn = cancel_task.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_request(&sock).await else {
                        return;
                    };
                    let first_line = req.lines().next().unwrap_or("");
                    let target = first_line.split_whitespace().nth(1).unwrap_or("");
                    let params = parse_query(target);
                    let is_stopped = params.get("event").map(|s| s.as_str()) == Some("stopped");
                    requests_conn.lock().push(params);

                    if is_stopped && hang_on_stopped {
                        cancel_conn.cancelled().await;
                        return;
                    }

                    let body = if is_stopped && empty_on_stopped {
                        Vec::new()
                    } else if let Some(tid) = tracker_id {
                        let mut b = Vec::new();
                        b.extend_from_slice(b"d8:intervali60e10:tracker id");
                        b.extend_from_slice(format!("{}:", tid.len()).as_bytes());
                        b.extend_from_slice(tid);
                        b.extend_from_slice(b"5:peers0:e");
                        b
                    } else {
                        b"d8:intervali60e5:peers0:e".to_vec()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    write_all_tcp(&sock, resp.as_bytes()).await;
                    write_all_tcp(&sock, &body).await;
                });
            }
        });

        (url, requests, cancel)
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct UdpAnnounceRecord {
        downloaded: u64,
        left: u64,
        uploaded: u64,
        event: u32,
        key: u32,
        num_want: i32,
        port: u16,
    }

    async fn spawn_mock_udp_tracker(
        hang_on_stopped: bool,
    ) -> (
        Url,
        Arc<Mutex<Vec<UdpAnnounceRecord>>>,
        CancellationToken,
    ) {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        let url = Url::parse(&format!("udp://{addr}/announce")).unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();

        let records_task = records.clone();
        let cancel_task = cancel.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let conn_id: u64 = 0x0102_0304_0506_0708;
            loop {
                let (len, peer) = tokio::select! {
                    _ = cancel_task.cancelled() => break,
                    res = sock.recv_from(&mut buf) => match res {
                        Ok(r) => r,
                        Err(_) => break,
                    }
                };
                if len < 16 {
                    continue;
                }
                let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
                let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
                match action {
                    0 => {
                        let mut resp = [0u8; 16];
                        resp[0..4].copy_from_slice(&0u32.to_be_bytes());
                        resp[4..8].copy_from_slice(&tid.to_be_bytes());
                        resp[8..16].copy_from_slice(&conn_id.to_be_bytes());
                        let _ = sock.send_to(&resp, peer).await;
                    }
                    1 if len >= 98 => {
                        let rec = UdpAnnounceRecord {
                            downloaded: u64::from_be_bytes(buf[56..64].try_into().unwrap()),
                            left: u64::from_be_bytes(buf[64..72].try_into().unwrap()),
                            uploaded: u64::from_be_bytes(buf[72..80].try_into().unwrap()),
                            event: u32::from_be_bytes(buf[80..84].try_into().unwrap()),
                            key: u32::from_be_bytes(buf[88..92].try_into().unwrap()),
                            num_want: i32::from_be_bytes(buf[92..96].try_into().unwrap()),
                            port: u16::from_be_bytes(buf[96..98].try_into().unwrap()),
                        };
                        let is_stopped = rec.event == EVENT_STOPPED;
                        records_task.lock().push(rec);
                        if is_stopped && hang_on_stopped {
                            continue;
                        }
                        let mut resp = [0u8; 20];
                        resp[0..4].copy_from_slice(&1u32.to_be_bytes());
                        resp[4..8].copy_from_slice(&tid.to_be_bytes());
                        resp[8..12].copy_from_slice(&60u32.to_be_bytes());
                        resp[12..16].copy_from_slice(&1u32.to_be_bytes());
                        resp[16..20].copy_from_slice(&1u32.to_be_bytes());
                        let _ = sock.send_to(&resp, peer).await;
                    }
                    _ => {}
                }
            }
        });

        (url, records, cancel)
    }

    async fn wait_for(cond: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !cond() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for condition");
    }

    #[test]
    fn test_stats_is_completed_requires_nonzero_total() {
        assert!(!TrackerCommsStats::default().is_completed());
        assert!(
            !TrackerCommsStats {
                downloaded_bytes: 50,
                total_bytes: 100,
                ..Default::default()
            }
            .is_completed()
        );
        assert!(
            TrackerCommsStats {
                downloaded_bytes: 100,
                total_bytes: 100,
                ..Default::default()
            }
            .is_completed()
        );
    }

    #[tokio::test]
    async fn test_http_tracker_lifecycle_events_and_tracker_id() {
        let cancel = CancellationToken::new();
        let udp_client = super::UdpTrackerClient::new(cancel.clone(), None)
            .await
            .unwrap();
        let (url, requests, tracker_cancel) =
            spawn_mock_http_tracker(Some(b"tid &+=\xff"), true, false).await;

        let stats = DynamicStats::new(100, 1000, 10);
        let (mut stream, handle) = TrackerComms::start(
            Id20::new([1u8; 20]),
            Id20::new([2u8; 20]),
            HashSet::from([url]),
            Box::new(stats.clone()),
            Some(Duration::from_millis(150)),
            6881,
            reqwest::Client::new(),
            udp_client,
        )
        .unwrap();

        let key = handle.key().to_string();
        assert!(!handle.has_announced());

        let poller = tokio::spawn(async move { while stream.next().await.is_some() {} });

        // Wait for started + at least one periodic announce (no event).
        wait_for(|| requests.lock().len() >= 2).await;
        assert!(handle.has_announced());

        // Complete and verify immediate wake (< 150ms).
        stats.set(1000, 1000, 50);
        let count_before_completed = requests.lock().len();
        handle.notify_completed();
        let started_wait = Instant::now();
        wait_for(|| {
            requests.lock().len() > count_before_completed
                && requests
                    .lock()
                    .iter()
                    .any(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
        })
        .await;
        assert!(
            started_wait.elapsed() < Duration::from_secs(2),
            "completed did not wake promptly"
        );

        // Wait for at least one periodic announce after completed.
        let count_after_completed = requests.lock().len();
        wait_for(|| requests.lock().len() >= count_after_completed + 1).await;

        // Stop with explicit final stats (distinct from live stats).
        handle
            .stop(
                TrackerCommsStats {
                    downloaded_bytes: 1000,
                    total_bytes: 1000,
                    uploaded_bytes: 777,
                    torrent_state: TrackerCommsStatsState::Paused,
                },
                Duration::from_secs(2),
            )
            .await;

        // Idempotent second stop must not send a duplicate request.
        let count_after_stop = requests.lock().len();
        handle
            .stop(TrackerCommsStats::default(), Duration::from_secs(2))
            .await;
        assert_eq!(requests.lock().len(), count_after_stop);

        let reqs = requests.lock().clone();
        assert_eq!(reqs[0].get("event").map(|s| s.as_str()), Some("started"));
        assert_eq!(reqs[0].get("trackerid"), None);
        assert_eq!(reqs[0].get("key"), Some(&key));
        assert_eq!(reqs[1].get("event"), None);
        assert_eq!(
            reqs[1].get("trackerid").map(|s| s.as_str()),
            Some("tid%20%26%2B%3D%FF")
        );

        let completed: Vec<_> = reqs
            .iter()
            .filter(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
            .collect();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].get("key"), Some(&key));
        assert_eq!(completed[0].get("left").map(|s| s.as_str()), Some("0"));

        let stopped = reqs.last().unwrap();
        assert_eq!(stopped.get("event").map(|s| s.as_str()), Some("stopped"));
        assert_eq!(stopped.get("numwant").map(|s| s.as_str()), Some("0"));
        assert_eq!(stopped.get("key"), Some(&key));
        assert_eq!(
            stopped.get("trackerid").map(|s| s.as_str()),
            Some("tid%20%26%2B%3D%FF")
        );
        assert_eq!(stopped.get("uploaded").map(|s| s.as_str()), Some("777"));
        assert_eq!(stopped.get("downloaded").map(|s| s.as_str()), Some("1000"));
        assert_eq!(stopped.get("left").map(|s| s.as_str()), Some("0"));

        // Verify periodic after completed had no event.
        assert_eq!(reqs[reqs.len() - 2].get("event"), None);

        poller.await.unwrap();
        tracker_cancel.cancel();
        cancel.cancel();
    }

    #[tokio::test]
    async fn test_http_completed_during_started_sends_immediately() {
        let cancel = CancellationToken::new();
        let udp_client = super::UdpTrackerClient::new(cancel.clone(), None)
            .await
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = Url::parse(&format!("http://{addr}/announce")).unwrap();
        let requests = Arc::new(Mutex::new(Vec::<HashMap<String, String>>::new()));
        let started_gate = Arc::new(tokio::sync::Notify::new());
        let started_seen = Arc::new(AtomicBool::new(false));

        let reqs_task = requests.clone();
        let gate_task = started_gate.clone();
        let seen_task = started_seen.clone();
        let server_cancel = cancel.clone();
        tokio::spawn(async move {
            loop {
                let (sock, _) = tokio::select! {
                    _ = server_cancel.cancelled() => break,
                    res = listener.accept() => res.unwrap(),
                };
                let reqs_conn = reqs_task.clone();
                let gate_conn = gate_task.clone();
                let seen_conn = seen_task.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_request(&sock).await else {
                        return;
                    };
                    let target = req.lines().next().unwrap().split_whitespace().nth(1).unwrap();
                    let params = parse_query(target);
                    let is_started = params.get("event").map(|s| s.as_str()) == Some("started");
                    reqs_conn.lock().push(params);
                    if is_started {
                        seen_conn.store(true, Ordering::Release);
                        gate_conn.notified().await;
                    }
                    let body = b"d8:intervali3600e5:peers0:e";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    write_all_tcp(&sock, resp.as_bytes()).await;
                    write_all_tcp(&sock, body).await;
                });
            }
        });

        let stats = DynamicStats::new(0, 100, 0);
        let (mut stream, handle) = TrackerComms::start(
            Id20::new([3u8; 20]),
            Id20::new([4u8; 20]),
            HashSet::from([url]),
            Box::new(stats.clone()),
            Some(Duration::from_secs(3600)),
            6881,
            reqwest::Client::new(),
            udp_client,
        )
        .unwrap();

        let poller = tokio::spawn(async move { while stream.next().await.is_some() {} });
        wait_for(|| started_seen.load(Ordering::Acquire)).await;
        stats.set(100, 100, 0);
        handle.notify_completed();
        started_gate.notify_waiters();

        wait_for(|| {
            requests
                .lock()
                .iter()
                .any(|r| r.get("event").map(|s| s.as_str()) == Some("completed"))
        })
        .await;
        handle
            .stop(TrackerCommsStats::default(), Duration::from_secs(1))
            .await;
        poller.await.unwrap();
        cancel.cancel();
    }

    #[tokio::test]
    async fn test_udp_tracker_lifecycle_events() {
        let cancel = CancellationToken::new();
        let udp_client = super::UdpTrackerClient::new(cancel.clone(), None)
            .await
            .unwrap();
        let (url, records, tracker_cancel) = spawn_mock_udp_tracker(false).await;

        let stats = DynamicStats::new(100, 1000, 20);
        let (mut stream, handle) = TrackerComms::start(
            Id20::new([5u8; 20]),
            Id20::new([6u8; 20]),
            HashSet::from([url]),
            Box::new(stats.clone()),
            Some(Duration::from_millis(150)),
            6882,
            reqwest::Client::new(),
            udp_client,
        )
        .unwrap();

        let key = handle.key();
        let poller = tokio::spawn(async move { while stream.next().await.is_some() {} });

        // Wait for EVENT_STARTED + periodic EVENT_NONE (verifies force_tracker_interval works on UDP).
        wait_for(|| records.lock().len() >= 2).await;

        stats.set(1000, 1000, 80);
        handle.notify_completed();
        wait_for(|| records.lock().iter().any(|r| r.event == EVENT_COMPLETED)).await;

        let count_after_completed = records.lock().len();
        wait_for(|| records.lock().len() >= count_after_completed + 1).await;

        handle
            .stop(
                TrackerCommsStats {
                    downloaded_bytes: 1000,
                    total_bytes: 1000,
                    uploaded_bytes: 999,
                    torrent_state: TrackerCommsStatsState::Paused,
                },
                Duration::from_secs(2),
            )
            .await;

        let recs = records.lock().clone();
        assert_eq!(recs[0].event, EVENT_STARTED);
        assert_eq!(recs[0].num_want, -1);
        assert_eq!(recs[0].key, key);
        assert_eq!(recs[1].event, EVENT_NONE);
        assert_eq!(recs[1].num_want, -1);
        assert_eq!(recs[1].key, key);

        let completed: Vec<_> = recs.iter().filter(|r| r.event == EVENT_COMPLETED).collect();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].left, 0);
        assert_eq!(completed[0].key, key);

        assert_eq!(recs[recs.len() - 2].event, EVENT_NONE);
        let stopped = recs.last().unwrap();
        assert_eq!(stopped.event, EVENT_STOPPED);
        assert_eq!(stopped.num_want, 0);
        assert_eq!(stopped.key, key);
        assert_eq!(stopped.downloaded, 1000);
        assert_eq!(stopped.left, 0);
        assert_eq!(stopped.uploaded, 999);

        poller.await.unwrap();
        tracker_cancel.cancel();
        cancel.cancel();
    }

    #[tokio::test]
    async fn test_unannounced_and_hanging_stop_timeout() {
        let cancel = CancellationToken::new();
        let udp_client = super::UdpTrackerClient::new(cancel.clone(), None)
            .await
            .unwrap();

        // Unannounced stop returns immediately without polling stream.
        let unannounced_url = Url::parse("http://127.0.0.1:1/announce").unwrap();
        let (_stream, handle) = TrackerComms::start(
            Id20::new([7u8; 20]),
            Id20::new([8u8; 20]),
            HashSet::from([unannounced_url]),
            Box::new(()),
            None,
            6881,
            reqwest::Client::new(),
            udp_client.clone(),
        )
        .unwrap();
        let t0 = Instant::now();
        handle
            .stop(TrackerCommsStats::default(), Duration::from_secs(5))
            .await;
        assert!(t0.elapsed() < Duration::from_millis(200));

        // Hanging HTTP + UDP trackers respect stop timeout concurrently.
        let (http_url, http_reqs, http_cancel) = spawn_mock_http_tracker(None, false, true).await;
        let (udp_url, udp_recs, udp_cancel) = spawn_mock_udp_tracker(true).await;

        let (mut stream, handle) = TrackerComms::start(
            Id20::new([9u8; 20]),
            Id20::new([10u8; 20]),
            HashSet::from([http_url, udp_url]),
            Box::new(DynamicStats::new(0, 100, 0)),
            Some(Duration::from_secs(60)),
            6883,
            reqwest::Client::new(),
            udp_client,
        )
        .unwrap();
        let poller = tokio::spawn(async move { while stream.next().await.is_some() {} });
        wait_for(|| http_reqs.lock().len() >= 1 && udp_recs.lock().len() >= 1).await;

        let t1 = Instant::now();
        handle
            .stop(TrackerCommsStats::default(), Duration::from_millis(250))
            .await;
        let elapsed = t1.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "stop took too long: {elapsed:?}"
        );
        wait_for(|| {
            http_reqs
                .lock()
                .iter()
                .any(|r| r.get("event").map(|s| s.as_str()) == Some("stopped"))
                && udp_recs.lock().iter().any(|r| r.event == EVENT_STOPPED)
        })
        .await;

        poller.await.unwrap();
        http_cancel.cancel();
        udp_cancel.cancel();
        cancel.cancel();
    }
}
