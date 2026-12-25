use crate::client::{TuberClient, parse_yaml_list, parse_yaml_map};
use crate::server::{CMD_COUNTERS, Status};
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// Max bytes accepted for a single request line / header line. Prevents a
/// client that never sends a newline from growing the read buffer unbounded.
const MAX_HTTP_LINE: u64 = 8 * 1024;
/// Upper bound on request header lines read before the blank-line terminator.
const MAX_HTTP_HEADERS: usize = 100;
/// Wall-clock budget for reading the whole request head.
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long to wait after failing to accept a connection.
const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);

/// Bind the HTTP server's port. Apart from [`serve`], so that a start can open
/// it before reading the WAL.
pub async fn bind(listen_addr: &str, port: u16) -> io::Result<TcpListener> {
    let listener = TcpListener::bind((listen_addr, port)).await?;
    let addr = listener.local_addr()?;
    tracing::info!("metrics endpoint on {addr}/metrics, status on {addr}/status");
    Ok(listener)
}

/// Serve `/metrics`, for which it connects to the queue as a client,
/// `/status` and `/live`.
pub async fn serve(listener: TcpListener, status: Arc<Status>) {
    loop {
        let socket = match listener.accept().await {
            Ok((socket, _)) => socket,
            // Such as being out of file descriptors, which passes. Giving up
            // would make the server look dead from then on.
            Err(e) => {
                tracing::warn!("metrics server can't accept a connection: {e}");
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        let status = Arc::clone(&status);
        tokio::spawn(async move {
            if let Err(e) = handle_http(socket, &status).await {
                tracing::debug!("metrics request error: {e}");
            }
        });
    }
}

/// Serve the `/metrics` of the server at `beanstalk_addr`, for tests that run
/// one without an HTTP port. Not its `/status`: this can't see its engine.
pub async fn serve_with_listener(listener: TcpListener, beanstalk_addr: String) -> io::Result<()> {
    let status = Status::default();
    status.set_queue_addr(beanstalk_addr);
    serve(listener, Arc::new(status)).await;
    Ok(())
}

fn http_response(status: &str, content_type: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    )
}

async fn handle_http(socket: tokio::net::TcpStream, status: &Status) -> io::Result<()> {
    let (reader, mut writer) = socket.into_split();
    let mut buf_reader = BufReader::new(reader);

    // Bound both the time and the bytes spent reading the request head, so a
    // slow or oversized client can't tie up the task or exhaust memory.
    let read_head = async {
        let mut request_line = String::new();
        (&mut buf_reader)
            .take(MAX_HTTP_LINE)
            .read_line(&mut request_line)
            .await?;
        for _ in 0..MAX_HTTP_HEADERS {
            let mut header = String::new();
            let n = (&mut buf_reader)
                .take(MAX_HTTP_LINE)
                .read_line(&mut header)
                .await?;
            if n == 0 || header.trim().is_empty() {
                break;
            }
        }
        Ok::<String, io::Error>(request_line)
    };
    let request_line = match tokio::time::timeout(HTTP_READ_TIMEOUT, read_head).await {
        Ok(Ok(line)) => line,
        Ok(Err(e)) => return Err(e),
        Err(_) => {
            let _ = writer
                .write_all(
                    http_response("408 Request Timeout", "text/plain", "408 Request Timeout\n")
                        .as_bytes(),
                )
                .await;
            return Ok(());
        }
    };

    respond(&request_line, status, &mut writer).await
}

/// Answer a request for `/status`, `/live` or `/metrics`, and `404` for
/// anything else, on this port or on the HTTP front ([`crate::http`]).
pub async fn respond<W>(request_line: &str, status: &Status, writer: &mut W) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if let Some(Check { live, head_only }) = check(request_line) {
        let report = status.report().await;
        let code = match if live { report.live() } else { report.code } {
            200 => "200 OK",
            500 => "500 Internal Server Error",
            _ => "503 Service Unavailable",
        };
        let body = report.json + "\n";
        let mut reply = http_response(code, "application/json", &body);
        if head_only {
            reply.truncate(reply.len() - body.len());
        }
        writer.write_all(reply.as_bytes()).await?;
    } else if request_line.starts_with("GET /metrics") {
        let gathered = match status.queue_addr() {
            Some(addr) => gather_metrics(&addr)
                .await
                .map(|m| m + &status.mirror_metrics()),
            // It has no queue to ask, only its end of the link.
            None if status.is_not_serving() => Ok(status.mirror_metrics()),
            // Not just for a better message: until the queue's port is ours,
            // another server may have it, and these would be its metrics.
            None => Err(io::Error::other("the server is starting")),
        };
        let body = match gathered {
            Ok(b) => b,
            Err(e) => {
                let msg = format!("error gathering metrics: {e}");
                writer
                    .write_all(
                        http_response("503 Service Unavailable", "text/plain", &msg).as_bytes(),
                    )
                    .await?;
                return Ok(());
            }
        };
        writer
            .write_all(
                http_response("200 OK", "text/plain; version=0.0.4; charset=utf-8", &body)
                    .as_bytes(),
            )
            .await?;
    } else {
        writer
            .write_all(http_response("404 Not Found", "text/plain", "404 Not Found\n").as_bytes())
            .await?;
    }

    Ok(())
}

/// A request for `/status`, or for `/live`: the same answer, with
/// [`crate::server::Report::live`]'s code.
struct Check {
    live: bool,
    /// Whether for the head alone, as load balancers ask.
    head_only: bool,
}

/// The [`Check`] a request line asks for, if it is one.
fn check(request_line: &str) -> Option<Check> {
    let mut words = request_line.split_ascii_whitespace();
    let method = words.next()?;
    let path = words.next()?.split('?').next()?;
    let live = match path {
        "/status" => false,
        "/live" => true,
        _ => return None,
    };
    let head_only = match method {
        "GET" => false,
        "HEAD" => true,
        _ => return None,
    };
    Some(Check { live, head_only })
}

async fn gather_metrics(beanstalk_addr: &str) -> io::Result<String> {
    let mut client = TuberClient::connect(beanstalk_addr).await?;
    let mut out = String::new();

    // Global stats
    let stats_yaml = client.stats().await?;
    let stats = parse_yaml_map(&stats_yaml);

    // Info metric with instance name and version labels
    {
        let name = escape_label(stats.get("name").unwrap_or(&""));
        let version = escape_label(stats.get("version").unwrap_or(&""));
        let id = escape_label(stats.get("id").unwrap_or(&""));
        out.push_str("# HELP tuber_info Tuber instance information\n");
        out.push_str("# TYPE tuber_info gauge\n");
        out.push_str(&format!(
            "tuber_info{{name=\"{name}\",version=\"{version}\",id=\"{id}\"}} 1\n\n"
        ));
    }

    // Gauges
    prom_gauge(
        &mut out,
        "tuber_jobs_urgent",
        "Current urgent jobs",
        &stats,
        "current-jobs-urgent",
    );
    prom_gauge(
        &mut out,
        "tuber_schedules",
        "Recurring schedule entries held, across all owners",
        &stats,
        "current-schedules",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_ready",
        "Current ready jobs",
        &stats,
        "current-jobs-ready",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_reserved",
        "Current reserved jobs",
        &stats,
        "current-jobs-reserved",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_delayed",
        "Current delayed jobs",
        &stats,
        "current-jobs-delayed",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_held",
        "Current aft: jobs their group holds",
        &stats,
        "current-jobs-held",
    );
    prom_gauge(
        &mut out,
        "tuber_groups_stuck",
        "Groups with a buried job and aft: jobs waiting on them",
        &stats,
        "current-groups-stuck",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_buried",
        "Current buried jobs",
        &stats,
        "current-jobs-buried",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_detached",
        "Current reserved jobs held for a session with no connection",
        &stats,
        "current-jobs-detached",
    );
    prom_gauge(
        &mut out,
        "tuber_connections_current",
        "Current connections",
        &stats,
        "current-connections",
    );
    prom_gauge(
        &mut out,
        "tuber_sessions_current",
        "Current sessions, with a connection or without",
        &stats,
        "current-sessions",
    );
    // File-descriptor budget. The alertable signal is
    // tuber_fd_connections_used / tuber_fd_max_connections approaching 1, or any
    // rise in tuber_connections_refused_total. Because the ceiling is derived
    // from the soft limit minus what TOAST and the WAL hold, a growing body
    // store lowers tuber_fd_max_connections on its own — watch the ratio rather
    // than the raw connection count.
    prom_gauge(
        &mut out,
        "tuber_fd_soft_limit",
        "RLIMIT_NOFILE soft limit (0 if unknown)",
        &stats,
        "fd-soft-limit",
    );
    prom_gauge(
        &mut out,
        "tuber_fd_storage_used",
        "File descriptors held by TOAST segments and WAL files",
        &stats,
        "fd-storage-used",
    );
    prom_gauge(
        &mut out,
        "tuber_fd_connections_used",
        "File descriptors held by client connections",
        &stats,
        "fd-connections-used",
    );
    prom_gauge(
        &mut out,
        "tuber_fd_max_connections",
        "Current connection ceiling (0 if unlimited)",
        &stats,
        "max-connections",
    );
    prom_counter(
        &mut out,
        "tuber_connections_refused_total",
        "Connections refused because the ceiling was reached",
        &stats,
        "connections-refused",
    );
    prom_counter(
        &mut out,
        "tuber_connections_pruned_total",
        "Connections closed for being idle",
        &stats,
        "connections-pruned",
    );
    prom_gauge(
        &mut out,
        "tuber_conn_idle_timeout_seconds",
        "Idle-pruning period in seconds (0 if disabled)",
        &stats,
        "conn-idle-timeout",
    );
    prom_gauge(
        &mut out,
        "tuber_tcp_keepalive_seconds",
        "TCP keepalive idle time in seconds (0 if off)",
        &stats,
        "tcp-keepalive",
    );
    prom_gauge(
        &mut out,
        "tuber_producers_current",
        "Current producers",
        &stats,
        "current-producers",
    );
    prom_gauge(
        &mut out,
        "tuber_workers_current",
        "Current workers",
        &stats,
        "current-workers",
    );
    prom_gauge(
        &mut out,
        "tuber_waiting_current",
        "Current waiting connections",
        &stats,
        "current-waiting",
    );
    prom_gauge(
        &mut out,
        "tuber_tubes_current",
        "Current number of tubes",
        &stats,
        "current-tubes",
    );
    prom_gauge(
        &mut out,
        "tuber_uptime_seconds",
        "Server uptime in seconds",
        &stats,
        "uptime",
    );
    // Whether another thread would help: rate(threads busy) / threads near 1
    // says the threads are, and rate(engine busy) near 1 that one more won't.
    prom_gauge(
        &mut out,
        "tuber_threads",
        "Threads that serve connections and run the queue (--threads)",
        &stats,
        "threads",
    );
    prom_counter(
        &mut out,
        "tuber_threads_busy_seconds_total",
        "Time the threads spent running tasks, summed over them",
        &stats,
        "threads-busy-seconds",
    );
    prom_counter(
        &mut out,
        "tuber_engine_busy_seconds_total",
        "Time the queue's engine spent on commands and ticks; it runs on one thread at a time",
        &stats,
        "engine-busy-seconds",
    );
    prom_gauge(
        &mut out,
        "tuber_maxrss_bytes",
        "Peak resident set size in bytes",
        &stats,
        "rusage-maxrss",
    );
    prom_gauge(
        &mut out,
        "tuber_rss_bytes",
        "Live resident set size in bytes",
        &stats,
        "current-rss-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_mem_allocated_bytes",
        "jemalloc bytes allocated and in use (live)",
        &stats,
        "mem-allocated-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_mem_active_bytes",
        "jemalloc bytes in active pages",
        &stats,
        "mem-active-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_mem_resident_bytes",
        "jemalloc resident physical bytes",
        &stats,
        "mem-resident-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_mem_retained_bytes",
        "jemalloc bytes retained from the OS but unused (reclaimable slack)",
        &stats,
        "mem-retained-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_mem_limit_bytes",
        "The container's memory limit (0 if none); puts are refused once 85% of it is full",
        &stats,
        "mem-limit-bytes",
    );
    // `stats` reports this as true/false; Prometheus needs a number.
    prom_bool_gauge(
        &mut out,
        "tuber_binlog_enabled",
        "1 while the WAL is persisting jobs; 0 without -b",
        &stats,
        "binlog-enabled",
    );
    prom_gauge(
        &mut out,
        "tuber_binlog_file_count",
        "Number of WAL files on disk",
        &stats,
        "binlog-file-count",
    );
    prom_gauge(
        &mut out,
        "tuber_binlog_total_bytes",
        "Total bytes written across all WAL files",
        &stats,
        "binlog-total-bytes",
    );
    // A promotion bumps it, so two servers that both serve with different
    // ones are a split brain.
    prom_gauge(
        &mut out,
        "tuber_binlog_generation",
        "The WAL's generation, which a promotion bumps; 0 without -b",
        &stats,
        "binlog-generation",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_size_bytes",
        "Memory charged for jobs, their keys and groups, and idp: cooldowns",
        &stats,
        "current-jobs-size",
    );
    prom_gauge(
        &mut out,
        "tuber_jobs_size_limit_bytes",
        "Configured --max-jobs-size limit (0 if unlimited)",
        &stats,
        "max-jobs-size",
    );

    // TOAST (external body store) gauges. Zero when persistence is off.
    prom_gauge(
        &mut out,
        "tuber_toast_total_bytes",
        "Total bytes used across all TOAST segment files",
        &stats,
        "toast-total-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_toast_live_bytes",
        "Body bytes still referenced by live BodyIds (drives compaction)",
        &stats,
        "toast-live-bytes",
    );
    prom_gauge(
        &mut out,
        "tuber_toast_segments",
        "Number of TOAST segment files on disk",
        &stats,
        "toast-segments",
    );
    prom_gauge(
        &mut out,
        "tuber_max_storage_bytes",
        "Configured --max-storage-bytes limit (0 when persistence is disabled)",
        &stats,
        "max-storage-bytes",
    );

    // Counters
    prom_counter(
        &mut out,
        "tuber_jobs_total",
        "Jobs put since the server started, and those it replayed",
        &stats,
        "total-jobs",
    );
    prom_counter(
        &mut out,
        "tuber_jobs_created_total",
        "Jobs ever created; with -b a restart keeps the count",
        &stats,
        "total-jobs-created",
    );
    prom_counter(
        &mut out,
        "tuber_job_timeouts_total",
        "Total job timeouts",
        &stats,
        "job-timeouts",
    );
    prom_counter(
        &mut out,
        "tuber_job_disconnects_total",
        "Total jobs put back because the connection holding them closed",
        &stats,
        "job-disconnects",
    );
    prom_counter(
        &mut out,
        "tuber_job_loss_buries_total",
        "Total jobs buried for being lost --max-losses times in a row",
        &stats,
        "job-loss-buries",
    );
    out.push_str("# HELP tuber_puts_refused_total Jobs refused for being out of memory (--max-jobs-size, or the container's) or storage (--max-storage-bytes)\n");
    out.push_str("# TYPE tuber_puts_refused_total counter\n");
    for limit in ["memory", "storage"] {
        if let Some(val) = stats.get(format!("puts-refused-{limit}").as_str()) {
            out.push_str(&format!(
                "tuber_puts_refused_total{{limit=\"{limit}\"}} {val}\n"
            ));
        }
    }
    out.push('\n');
    prom_counter(
        &mut out,
        "tuber_connections_total",
        "Total connections",
        &stats,
        "total-connections",
    );
    prom_counter(
        &mut out,
        "tuber_accounting_drift_events_total",
        "Total times the tick-time drift detector saw a non-zero \
         current-jobs-size with an empty live set (every increment is a bug)",
        &stats,
        "accounting-drift-events",
    );
    prom_counter(
        &mut out,
        "tuber_toast_compactions_total",
        "TOAST segment compactions completed since startup",
        &stats,
        "toast-compactions-total",
    );
    prom_counter(
        &mut out,
        "tuber_toast_bodies_migrated_total",
        "Bodies physically rewritten by TOAST compaction since startup",
        &stats,
        "toast-bodies-migrated-total",
    );
    prom_counter(
        &mut out,
        "tuber_toast_bodies_dropped_corrupted_total",
        "Bodies skipped (treated as deleted) during compaction because their \
         CRC check failed. Alert on rate>0 — every increment is bit-rot.",
        &stats,
        "toast-bodies-dropped-corrupted",
    );
    prom_counter(
        &mut out,
        "tuber_recovered_missing_bodies_total",
        "Jobs reaped at startup because their WAL FullJob referenced a \
         BodyId that wasn't in the TOAST index. Alert on rate>0 — every \
         increment is a TOAST integrity event.",
        &stats,
        "recovered-missing-bodies",
    );
    prom_counter(
        &mut out,
        "tuber_reclaimed_orphan_bodies_total",
        "TOAST bodies dropped at startup because the WAL replay saw their \
         owning job deleted. Routine: runtime deletes are index-only, so \
         the startup segment scan re-indexes every deleted body that \
         compaction hasn't yet rewritten away. Scales with delete volume \
         since the last compaction, not with crashes — not worth alerting \
         on by itself.",
        &stats,
        "reclaimed-orphan-bodies",
    );
    prom_counter(
        &mut out,
        "tuber_reclaimed_stranded_bodies_total",
        "TOAST bodies reclaimed at startup that no live job referenced. \
         Usually routine — bodies of jobs deleted before their segment was \
         compacted, whose WAL records have already been reclaimed — and \
         large values are normal when a long-lived segment never rotated. \
         Also covers the real leak (write_body succeeded, WAL write \
         failed), which is indistinguishable on disk — alert on the WAL \
         write error that leak always logs, not on rate>0 here. A count \
         that repeats across restarts is expected when the garbage sits \
         in a segment still above the compaction threshold.",
        &stats,
        "reclaimed-stranded-bodies",
    );

    // Command counters (labeled)
    out.push_str("# HELP tuber_cmd_total Total commands by type\n");
    out.push_str("# TYPE tuber_cmd_total counter\n");
    for (key, _) in CMD_COUNTERS {
        if let Some(val) = stats.get(key) {
            let label = &key[4..]; // strip "cmd-" prefix
            out.push_str(&format!("tuber_cmd_total{{cmd=\"{label}\"}} {val}\n"));
        }
    }
    out.push('\n');

    // Per-tube stats
    let tubes_yaml = client.list_tubes().await?;
    let tube_names = parse_yaml_list(&tubes_yaml);

    if !tube_names.is_empty() {
        out.push_str("# HELP tuber_tube_ready_jobs Ready jobs per tube\n");
        out.push_str("# TYPE tuber_tube_ready_jobs gauge\n");
        out.push_str("# HELP tuber_tube_delayed_jobs Delayed jobs per tube\n");
        out.push_str("# TYPE tuber_tube_delayed_jobs gauge\n");
        out.push_str("# HELP tuber_tube_held_jobs aft: jobs their group holds, per tube\n");
        out.push_str("# TYPE tuber_tube_held_jobs gauge\n");
        out.push_str("# HELP tuber_tube_buried_jobs Buried jobs per tube\n");
        out.push_str("# TYPE tuber_tube_buried_jobs gauge\n");
        out.push_str("# HELP tuber_tube_reserved_jobs Reserved jobs per tube\n");
        out.push_str("# TYPE tuber_tube_reserved_jobs gauge\n");
        out.push_str("# HELP tuber_tube_waiting Waiting connections per tube\n");
        out.push_str("# TYPE tuber_tube_waiting gauge\n");
        out.push_str("# HELP tuber_tube_jobs_total Total jobs per tube\n");
        out.push_str("# TYPE tuber_tube_jobs_total counter\n");
        out.push_str("# HELP tuber_tube_deletes_total Total deletes per tube\n");
        out.push_str("# TYPE tuber_tube_deletes_total counter\n");
        out.push_str("# HELP tuber_tube_timeouts_total TTR timeouts per tube\n");
        out.push_str("# TYPE tuber_tube_timeouts_total counter\n");
        out.push_str("# HELP tuber_tube_disconnects_total Jobs put back because the connection holding them closed, per tube\n");
        out.push_str("# TYPE tuber_tube_disconnects_total counter\n");
        out.push_str("# HELP tuber_tube_loss_buries_total Jobs buried for being lost --max-losses times in a row, per tube\n");
        out.push_str("# TYPE tuber_tube_loss_buries_total counter\n");
        out.push_str("# HELP tuber_tube_bury_rate Bury rate per tube\n");
        out.push_str("# TYPE tuber_tube_bury_rate gauge\n");
        out.push_str("# HELP tuber_tube_processing_time_ewma Processing time EWMA per tube\n");
        out.push_str("# TYPE tuber_tube_processing_time_ewma gauge\n");
        out.push_str("# HELP tuber_tube_processing_time_ewma_fast Processing time EWMA for fast jobs per tube\n");
        out.push_str("# TYPE tuber_tube_processing_time_ewma_fast gauge\n");
        out.push_str("# HELP tuber_tube_processing_time_ewma_slow Processing time EWMA for slow jobs per tube\n");
        out.push_str("# TYPE tuber_tube_processing_time_ewma_slow gauge\n");
        out.push_str("# HELP tuber_tube_processing_time_p50 Processing time p50 per tube\n");
        out.push_str("# TYPE tuber_tube_processing_time_p50 gauge\n");
        out.push_str("# HELP tuber_tube_processing_time_p95 Processing time p95 per tube\n");
        out.push_str("# TYPE tuber_tube_processing_time_p95 gauge\n");
        out.push_str("# HELP tuber_tube_processing_time_p99 Processing time p99 per tube\n");
        out.push_str("# TYPE tuber_tube_processing_time_p99 gauge\n");
        out.push_str("# HELP tuber_tube_longest_time_ready_seconds How long the tube's longest-ready job has been ready\n");
        out.push_str("# TYPE tuber_tube_longest_time_ready_seconds gauge\n");
        out.push_str("# HELP tuber_tube_longest_time_reserved_seconds How long the tube's longest-reserved job has been reserved\n");
        out.push_str("# TYPE tuber_tube_longest_time_reserved_seconds gauge\n");
        out.push_str("# HELP tuber_tube_short_of_workers_seconds_total How long the tube has had a job that could start and no worker free to take it\n");
        out.push_str("# TYPE tuber_tube_short_of_workers_seconds_total counter\n");
        for (name, what) in TUBE_TIMES {
            let metric = histogram_name(name);
            out.push_str(&format!("# HELP {metric} {what}\n# TYPE {metric} histogram\n"));
        }
        out.push_str("# HELP tuber_tube_queue_time_ewma Queue time EWMA per tube\n");
        out.push_str("# TYPE tuber_tube_queue_time_ewma gauge\n");
        out.push_str("# HELP tuber_tube_deduped_total idp: dedups per tube, by the state of the job matched. state=\"buried\": the job had failed, and the put kicked it\n");
        out.push_str("# TYPE tuber_tube_deduped_total counter\n");

        for name in &tube_names {
            if let Ok(tube_yaml) = client.stats_tube(name).await {
                let ts = parse_yaml_map(&tube_yaml);
                tube_metric(
                    &mut out,
                    "tuber_tube_ready_jobs",
                    name,
                    &ts,
                    "current-jobs-ready",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_delayed_jobs",
                    name,
                    &ts,
                    "current-jobs-delayed",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_held_jobs",
                    name,
                    &ts,
                    "current-jobs-held",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_buried_jobs",
                    name,
                    &ts,
                    "current-jobs-buried",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_reserved_jobs",
                    name,
                    &ts,
                    "current-jobs-reserved",
                );
                tube_metric(&mut out, "tuber_tube_waiting", name, &ts, "current-waiting");
                tube_metric(&mut out, "tuber_tube_jobs_total", name, &ts, "total-jobs");
                tube_metric(
                    &mut out,
                    "tuber_tube_deletes_total",
                    name,
                    &ts,
                    "cmd-delete",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_timeouts_total",
                    name,
                    &ts,
                    "total-timeouts",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_disconnects_total",
                    name,
                    &ts,
                    "total-disconnects",
                );
                tube_metric(
                    &mut out,
                    "tuber_tube_loss_buries_total",
                    name,
                    &ts,
                    "total-loss-buries",
                );
                tube_metric(&mut out, "tuber_tube_bury_rate", name, &ts, "bury-rate");
                tube_metric(&mut out, "tuber_tube_processing_time_ewma", name, &ts, "processing-time-ewma");
                tube_metric(&mut out, "tuber_tube_processing_time_ewma_fast", name, &ts, "processing-time-ewma-fast");
                tube_metric(&mut out, "tuber_tube_processing_time_ewma_slow", name, &ts, "processing-time-ewma-slow");
                tube_metric(&mut out, "tuber_tube_processing_time_p50", name, &ts, "processing-time-p50");
                tube_metric(&mut out, "tuber_tube_processing_time_p95", name, &ts, "processing-time-p95");
                tube_metric(&mut out, "tuber_tube_processing_time_p99", name, &ts, "processing-time-p99");
                tube_metric(&mut out, "tuber_tube_longest_time_ready_seconds", name, &ts, "longest-time-ready");
                tube_metric(&mut out, "tuber_tube_longest_time_reserved_seconds", name, &ts, "longest-time-reserved");
                tube_metric(&mut out, "tuber_tube_short_of_workers_seconds_total", name, &ts, "time-short-of-workers");
                for (times, _) in TUBE_TIMES {
                    tube_histogram(&mut out, name, &ts, times);
                }
                tube_metric(&mut out, "tuber_tube_queue_time_ewma", name, &ts, "queue-time-ewma");
                for state in ["ready", "reserved", "delayed", "buried", "deleted"] {
                    let key = format!("total-deduped-{state}");
                    if let Some(val) = ts.get(key.as_str()) {
                        let tube = escape_label(name);
                        out.push_str(&format!(
                            "tuber_tube_deduped_total{{tube=\"{tube}\",state=\"{state}\"}} {val}\n"
                        ));
                    }
                }
            }
        }
        out.push('\n');
    }

    schedule_metrics(&mut client, &mut out).await?;
    con_metrics(&mut client, &mut out).await?;
    rate_metrics(&mut client, &mut out).await?;

    Ok(out)
}

/// Per-key metrics for the `con:` keys with settings, from `list-cons` and
/// `stats-con`. Only those: a key named by jobs alone may be one of many
/// (`con:user-<id>`), and a series each would swamp the scrape.
async fn con_metrics(client: &mut TuberClient, out: &mut String) -> io::Result<()> {
    let mut stats = Vec::new();
    for key in client.list_cons().await? {
        // Gone since list-cons: skip it.
        if let Ok(yaml) = client.stats_con(&key).await {
            stats.push((key, yaml));
        }
    }
    let families = [
        ("tuber_con_limit", "limit", "The con: key's limit in force"),
        (
            "tuber_con_interval_seconds",
            "interval",
            "The con: key's interval between starts, 0 for none",
        ),
        ("tuber_con_reserved_jobs", "reserved", "The con: key's reserved jobs"),
        ("tuber_con_ready_jobs", "ready", "The con: key's ready jobs"),
    ];
    key_metrics(&families, &stats, out);
    Ok(())
}

/// And for the `rate:` keys with an interval.
async fn rate_metrics(client: &mut TuberClient, out: &mut String) -> io::Result<()> {
    let mut stats = Vec::new();
    for key in client.list_rates().await? {
        if let Ok(yaml) = client.stats_rate(&key).await {
            stats.push((key, yaml));
        }
    }
    let families = [
        (
            "tuber_rate_interval_seconds",
            "interval",
            "The rate: key's interval between starts",
        ),
        (
            "tuber_rate_ready_jobs",
            "ready",
            "The rate: key's ready jobs",
        ),
    ];
    key_metrics(&families, &stats, out);
    Ok(())
}

/// Each of `families`, as (metric, stats field, help), for each key and its
/// stats reply: none if there are no keys.
fn key_metrics(families: &[(&str, &str, &str)], stats: &[(String, String)], out: &mut String) {
    if stats.is_empty() {
        return;
    }
    let stats: Vec<_> = stats
        .iter()
        .map(|(key, yaml)| (escape_label(key), parse_yaml_map(yaml)))
        .collect();
    for (metric, field, help) in families {
        out.push_str(&format!("# HELP {metric} {help}\n# TYPE {metric} gauge\n"));
        for (key, stats) in &stats {
            let Some(val) = stats.get(field) else {
                continue;
            };
            if *field == "interval" {
                let ms: u64 = val.parse().unwrap_or(0);
                let secs = ms as f64 / 1000.0;
                out.push_str(&format!("{metric}{{key=\"{key}\"}} {secs}\n"));
            } else {
                out.push_str(&format!("{metric}{{key=\"{key}\"}} {val}\n"));
            }
        }
        out.push('\n');
    }
}

/// Per-entry schedule metrics, from `list-schedules` and `stats-schedule`.
/// Each family's samples are kept together, as the exposition format asks.
async fn schedule_metrics(client: &mut TuberClient, out: &mut String) -> io::Result<()> {
    let entries = client.list_schedules(None).await?;
    if entries.is_empty() {
        return Ok(());
    }

    const RESULTS: [(&str, &str); 7] = [
        ("inserted", "total-inserted"),
        ("deduped_ready", "total-deduped-ready"),
        ("deduped_reserved", "total-deduped-reserved"),
        ("deduped_delayed", "total-deduped-delayed"),
        ("deduped_buried", "total-deduped-buried"),
        ("deduped_deleted", "total-deduped-deleted"),
        ("rejected", "total-rejected"),
    ];
    let mut fires = String::new();
    let mut last = String::new();
    let mut next = String::new();
    for (owner, name) in &entries {
        let Ok(yaml) = client.stats_schedule(owner, name).await else {
            continue;
        };
        let ss = parse_yaml_map(&yaml);
        let labels = format!("owner=\"{}\",name=\"{}\"", escape_label(owner), escape_label(name));
        for (result, key) in RESULTS {
            if let Some(val) = ss.get(key) {
                fires.push_str(&format!(
                    "tuber_schedule_fires_total{{{labels},result=\"{result}\"}} {val}\n"
                ));
            }
        }
        for (buf, metric, key) in [
            (&mut last, "tuber_schedule_last_fire_timestamp_seconds", "last-fire"),
            (&mut next, "tuber_schedule_next_fire_timestamp_seconds", "next-fire"),
        ] {
            if let Some(t) = ss.get(key).and_then(|v| v.parse::<jiff::Timestamp>().ok()) {
                buf.push_str(&format!("{metric}{{{labels}}} {}\n", t.as_second()));
            }
        }
    }
    out.push_str(
        "# HELP tuber_schedule_fires_total Schedule fires by result. result=\"deduped_buried\": \
         the job its idp: key names had failed, and the fire kicked it\n\
         # TYPE tuber_schedule_fires_total counter\n",
    );
    out.push_str(&fires);
    out.push_str(
        "\n# HELP tuber_schedule_last_fire_timestamp_seconds When the entry last fired\n\
         # TYPE tuber_schedule_last_fire_timestamp_seconds gauge\n",
    );
    out.push_str(&last);
    out.push_str(
        "\n# HELP tuber_schedule_next_fire_timestamp_seconds When the entry fires next\n\
         # TYPE tuber_schedule_next_fire_timestamp_seconds gauge\n",
    );
    out.push_str(&next);
    out.push('\n');
    Ok(())
}

fn prom_gauge(out: &mut String, name: &str, help: &str, stats: &HashMap<&str, &str>, key: &str) {
    if let Some(val) = stats.get(key) {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {val}\n\n"
        ));
    }
}

/// A `true`/`false` stat as a 1/0 gauge.
fn prom_bool_gauge(out: &mut String, name: &str, help: &str, stats: &HashMap<&str, &str>, key: &str) {
    if let Some(val) = stats.get(key) {
        let val = u8::from(*val == "true");
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {val}\n\n"
        ));
    }
}

fn prom_counter(out: &mut String, name: &str, help: &str, stats: &HashMap<&str, &str>, key: &str) {
    if let Some(val) = stats.get(key) {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} counter\n{name} {val}\n\n"
        ));
    }
}

/// The histograms `/metrics` takes from `stats-tube`, and what each is of. Not
/// `time-total`: each is 19 series for every tube.
const TUBE_TIMES: [(&str, &str); 2] = [
    ("time-ready", "How long jobs were ready before a worker reserved them"),
    ("time-reserved", "How long workers held jobs, whether they deleted, released, buried or lost them"),
];

fn histogram_name(times: &str) -> String {
    format!("tuber_tube_{}_seconds", times.replace('-', "_"))
}

/// One of a tube's `TUBE_TIMES`, whose counts up to each bound `stats-tube`
/// gives as `{0.001: 0, 0.005: 2, ...}`.
fn tube_histogram(out: &mut String, tube: &str, stats: &HashMap<&str, &str>, times: &str) {
    let stat = |field: &str| stats.get(format!("{times}-{field}").as_str()).copied();
    let (Some(within), Some(sum), Some(samples)) = (stat("within"), stat("sum"), stat("samples"))
    else {
        return;
    };
    let (metric, tube) = (histogram_name(times), escape_label(tube));
    let bounds = within.trim_matches(['{', '}']).split(", ");
    let bounds = bounds.filter_map(|b| b.split_once(": "));
    for (bound, count) in bounds.chain([("+Inf", samples)]) {
        out.push_str(&format!("{metric}_bucket{{tube=\"{tube}\",le=\"{bound}\"}} {count}\n"));
    }
    out.push_str(&format!("{metric}_sum{{tube=\"{tube}\"}} {sum}\n"));
    out.push_str(&format!("{metric}_count{{tube=\"{tube}\"}} {samples}\n"));
}

fn tube_metric(out: &mut String, name: &str, tube: &str, stats: &HashMap<&str, &str>, key: &str) {
    if let Some(val) = stats.get(key) {
        let tube = escape_label(tube);
        out.push_str(&format!("{name}{{tube=\"{tube}\"}} {val}\n"));
    }
}

/// Escape a value for use inside a Prometheus label: backslash, double
/// quote, and newline per the text exposition format. An unescaped (or
/// unquoted) label value makes Prometheus reject the entire scrape.
fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_escape_label() {
        assert_eq!(escape_label("plain"), "plain");
        assert_eq!(escape_label("tuber 0.7.1"), "tuber 0.7.1");
        assert_eq!(escape_label(r#"has "quotes""#), r#"has \"quotes\""#);
        assert_eq!(escape_label(r"back\slash"), r"back\\slash");
        assert_eq!(escape_label("new\nline"), r"new\nline");
    }

    #[test]
    fn test_parse_yaml_map_strips_quotes() {
        let yaml = "---\nname: \"\"\nversion: \"tuber 0.7.1\"\nuptime: 5\n";
        let map = parse_yaml_map(yaml);
        assert_eq!(map.get("version"), Some(&"tuber 0.7.1"));
        assert_eq!(map.get("name"), Some(&""));
        assert_eq!(map.get("uptime"), Some(&"5"));
    }
}
