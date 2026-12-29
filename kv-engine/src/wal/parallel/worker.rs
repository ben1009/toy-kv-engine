//! Shared dedicated io_uring writer for the V4/V7/V8 parallel WAL pipelines.
//!
//! Groups retain their buffers through terminal I/O completion. The caller's
//! format-specific coordinator publishes the contiguous durable prefix.

#[cfg(feature = "bench")]
use crate::wal::worker_cpu as cpu;
use std::{
    collections::VecDeque,
    fs::File,
    io,
    marker::PhantomData,
    ops::Range,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
};

#[cfg(feature = "bench")]
use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use ahash::AHashMap;
use anyhow::{Context, Result, anyhow, bail, ensure};
use crossbeam_channel::{Receiver, Sender, bounded, unbounded};
use crossbeam_queue::ArrayQueue;
use parking_lot::{Condvar, Mutex};

use super::{BUFFER_POOL_BUF_SIZE, DirectBuf, MAX_WAL_FILE_SIZE, RING_SIZE, WAL_FD_INDEX};
use crate::wal::v8::parallel::WalV8WorkerCompletionHandle;

/// Benchmark-only observations shared by the WAL worker and sync coordinator.
/// Production builds keep this as a zero-sized no-op.
#[derive(Default)]
pub(crate) struct WalSyncProgress {
    #[cfg(feature = "bench")]
    state: Mutex<WalSyncProgressState>,
    #[cfg(feature = "bench")]
    profile: arc_swap::ArcSwapOption<crate::mem_table::WriteProfile>,
    #[cfg(feature = "bench")]
    suppress_commit_group_metrics: AtomicBool,
    #[cfg(feature = "bench")]
    sync_active: AtomicBool,
    #[cfg(feature = "bench")]
    io_event_gate: Mutex<()>,
}

/// Pins a diagnostic-window tag across one io_uring operation and its accounting.
pub(crate) struct WalIoEvent<'a> {
    progress: &'a WalSyncProgress,
    #[cfg(feature = "bench")]
    _gate: Option<parking_lot::MutexGuard<'a, ()>>,
    #[cfg(feature = "bench")]
    during_sync: bool,
    #[cfg(feature = "bench")]
    diagnostics_enabled: bool,
    #[cfg(feature = "bench")]
    event_at: Option<Instant>,
    #[cfg(not(feature = "bench"))]
    _progress: PhantomData<&'a WalSyncProgress>,
}

impl WalIoEvent<'_> {
    fn during_sync(&self) -> bool {
        #[cfg(feature = "bench")]
        {
            self.during_sync
        }

        #[cfg(not(feature = "bench"))]
        {
            false
        }
    }

    fn set_event_at(&mut self, event_at: Option<std::time::Instant>) {
        #[cfg(feature = "bench")]
        {
            self.event_at = event_at;
        }
        #[cfg(not(feature = "bench"))]
        let _ = event_at;
    }

    fn event_timestamp(&self) -> Option<std::time::Instant> {
        #[cfg(feature = "bench")]
        {
            self.diagnostics_enabled.then(Instant::now)
        }

        #[cfg(not(feature = "bench"))]
        {
            None
        }
    }

    fn event_at(&self) -> Option<std::time::Instant> {
        #[cfg(feature = "bench")]
        {
            self.event_at
        }

        #[cfg(not(feature = "bench"))]
        {
            None
        }
    }

    fn record_write_submission(
        &self,
        count: u64,
        inflight_groups: u64,
        outstanding_write_sqes: u64,
    ) {
        self.progress.record_write_submission(
            count,
            inflight_groups,
            outstanding_write_sqes,
            self.during_sync(),
            self.event_at(),
        );
    }

    fn record_write_completions(&self, count: u64) {
        self.progress
            .record_write_completions(count, self.during_sync(), self.event_at());
    }

    fn record_group_completion(&self, result: &GroupWriteResult) {
        self.progress
            .record_group_completion(result, self.during_sync(), self.event_at());
    }

    #[cfg(feature = "bench")]
    fn record_completion_timeline(&self, timeline: WalWorkerGroupCompletionTimeline) {
        self.progress.record_completion_timeline(timeline);
    }

    #[cfg(feature = "bench")]
    fn mark_completion_timeline_send_started(&self, group_id: u64) {
        self.progress
            .mark_completion_timeline_send_started(group_id);
    }
}

#[cfg(feature = "bench")]
#[derive(Default)]
struct WalSyncProgressState {
    sync_window_open: bool,
    sync_write_sqes_submitted: u64,
    sync_write_cqes_completed: u64,
    sync_groups_completed: u64,
    sync_written_frontier_start: u64,
    sync_written_frontier_end: u64,
    sync_groups_covered: u64,
    sync_io_events: Vec<WalSyncIoEvent>,
    written_frontier: u64,
    durable_frontier: u64,
    completed_groups: BTreeMap<u64, (u64, u64, u64, Instant)>,
    completion_timelines: HashMap<u64, WalWorkerGroupCompletionTimeline>,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug)]
pub(crate) struct WalCompletionPublicationDetails {
    pub(crate) published_at: Instant,
    pub(crate) published_monotonic_ns: Option<u64>,
    pub(crate) prefix_end_before: u64,
    pub(crate) prefix_end_after: u64,
    pub(crate) hol_blocker_ticket: Option<u64>,
    pub(crate) phases: crate::mem_table::WalCompletionPublicationPhases,
}

#[cfg(feature = "bench")]
#[derive(Clone, Debug)]
pub(crate) struct WalWorkerGroupCompletionTimeline {
    pub(crate) group_id: u64,
    pub(crate) ticket_start: u64,
    pub(crate) ticket_end: u64,
    pub(crate) worker_tid: Option<u64>,
    pub(crate) request_start: u64,
    pub(crate) request_end: u64,
    pub(crate) request_id: u64,
    pub(crate) sampled_ticket: Option<u64>,
    pub(crate) frame_ready_at: Option<Instant>,
    pub(crate) frame_ready_monotonic_ns: Option<u64>,
    pub(crate) submit_requested_at: Option<Instant>,
    pub(crate) worker_queue_enqueued_at: Option<Instant>,
    pub(crate) worker_accepted_at: Option<Instant>,
    pub(crate) sqe_submitted_at: Option<Instant>,
    pub(crate) sqe_submitted_monotonic_ns: Option<u64>,
    pub(crate) cqe_observed_at: Option<Instant>,
    pub(crate) cqe_observed_monotonic_ns: Option<u64>,
    pub(crate) group_finished_at: Option<Instant>,
    pub(crate) group_finished_monotonic_ns: Option<u64>,
    pub(crate) result_send_started_at: Option<Instant>,
    pub(crate) reaper_recv_at: Option<Instant>,
    pub(crate) data_complete_published_at: Option<Instant>,
    pub(crate) data_complete_published_monotonic_ns: Option<u64>,
    pub(crate) data_complete_prefix_end_before: Option<u64>,
    pub(crate) data_complete_prefix_end_after: Option<u64>,
    pub(crate) hol_blocker_ticket: Option<u64>,
    pub(crate) publication_phases: Option<crate::mem_table::WalCompletionPublicationPhases>,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy)]
struct WalSyncIoEvent {
    at: Instant,
    kind: WalSyncIoEventKind,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy)]
enum WalSyncIoEventKind {
    WriteSubmission(u64),
    WriteCompletion(u64),
    GroupCompletion,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SyncProgressSnapshot {
    pub(crate) written_frontier_start: u64,
    pub(crate) written_frontier_end: u64,
    pub(crate) write_sqes_submitted: u64,
    pub(crate) write_cqes_completed: u64,
    pub(crate) groups_completed: u64,
    pub(crate) groups_covered: u64,
}

impl WalSyncProgress {
    /// Seed diagnostic ticket coordinates after recovery and before any group
    /// can be submitted to the worker.
    pub(crate) fn initialize_frontiers(&self, ticket: u64) {
        #[cfg(feature = "bench")]
        {
            let mut state = self.state.lock();
            debug_assert!(state.completed_groups.is_empty());
            debug_assert_eq!(state.written_frontier, 0);
            debug_assert_eq!(state.durable_frontier, 0);
            state.written_frontier = ticket;
            state.durable_frontier = ticket;
            state.sync_written_frontier_start = ticket;
            state.sync_written_frontier_end = ticket;
        }
        #[cfg(not(feature = "bench"))]
        let _ = ticket;
    }

    /// Realign diagnostic ticket coordinates before activating a lazily spawned
    /// worker after SoloDirect execution has advanced the segment ticket cursor.
    pub(crate) fn realign_frontiers(&self, ticket: u64) {
        #[cfg(feature = "bench")]
        {
            let mut state = self.state.lock();
            debug_assert!(state.completed_groups.is_empty());
            state.written_frontier = ticket;
            state.durable_frontier = ticket;
            state.sync_written_frontier_start = ticket;
            state.sync_written_frontier_end = ticket;
        }
        #[cfg(not(feature = "bench"))]
        let _ = ticket;
    }

    /// Validate that diagnostic sync/completion state is quiescent and monotonic,
    /// then realign the diagnostic frontiers atomically.
    pub(crate) fn try_realign_frontiers(&self, ticket: u64) -> std::result::Result<(), String> {
        #[cfg(feature = "bench")]
        {
            let _gate = self.io_event_gate.lock();
            if self.sync_active.load(Ordering::Acquire) {
                return Err("WAL sync is active during rebase".to_owned());
            }
            let mut state = self.state.lock();
            if state.sync_window_open {
                return Err("WAL sync window is still finishing during rebase".to_owned());
            }
            if !state.completed_groups.is_empty() {
                return Err("WAL diagnostic completed_groups is not empty during rebase".to_owned());
            }
            if ticket < state.written_frontier || ticket < state.durable_frontier {
                return Err(format!(
                    "WAL diagnostic frontier regression: target={ticket}, written={}, durable={}",
                    state.written_frontier, state.durable_frontier
                ));
            }
            state.written_frontier = ticket;
            state.durable_frontier = ticket;
            state.sync_written_frontier_start = ticket;
            state.sync_written_frontier_end = ticket;
        }
        #[cfg(not(feature = "bench"))]
        let _ = ticket;
        Ok(())
    }

    #[cfg(feature = "bench")]
    pub(crate) fn set_profile(&self, profile: std::sync::Arc<crate::mem_table::WriteProfile>) {
        self.profile.store(Some(profile));
    }

    #[cfg(feature = "bench")]
    pub(crate) fn completion_timeline_sample_every(&self) -> u64 {
        self.profile().map_or(0, |profile| {
            profile.wal_v8_completion_timeline_sample_every()
        })
    }

    #[cfg(feature = "bench")]
    fn record_completion_timeline(&self, timeline: WalWorkerGroupCompletionTimeline) {
        let mut state = self.state.lock();
        state
            .completion_timelines
            .insert(timeline.group_id, timeline);
    }

    #[cfg(feature = "bench")]
    fn mark_completion_timeline_send_started(&self, group_id: u64) {
        if let Some(timeline) = self.state.lock().completion_timelines.get_mut(&group_id) {
            timeline.result_send_started_at = Some(Instant::now());
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn take_completion_timeline(
        &self,
        group_id: u64,
        reaper_recv_at: Instant,
    ) -> Option<WalWorkerGroupCompletionTimeline> {
        let mut timeline = self.state.lock().completion_timelines.remove(&group_id)?;
        timeline.reaper_recv_at = Some(reaper_recv_at);
        Some(timeline)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn mark_completion_timeline_received(&self, group_id: u64, reaper_recv_at: Instant) {
        if let Some(timeline) = self.state.lock().completion_timelines.get_mut(&group_id) {
            timeline.reaper_recv_at = Some(reaper_recv_at);
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn has_completion_timeline(&self, group_id: u64) -> bool {
        self.state
            .lock()
            .completion_timelines
            .contains_key(&group_id)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn finish_completion_timeline(
        &self,
        group_id: u64,
        publication: WalCompletionPublicationDetails,
    ) -> Option<WalWorkerGroupCompletionTimeline> {
        let mut timeline = self.state.lock().completion_timelines.remove(&group_id)?;
        timeline.data_complete_published_at = Some(publication.published_at);
        timeline.data_complete_published_monotonic_ns = publication.published_monotonic_ns;
        timeline.data_complete_prefix_end_before = Some(publication.prefix_end_before);
        timeline.data_complete_prefix_end_after = Some(publication.prefix_end_after);
        timeline.hol_blocker_ticket = publication.hol_blocker_ticket;
        timeline.publication_phases = Some(publication.phases);
        Some(timeline)
    }

    #[cfg(feature = "bench")]
    pub(crate) fn discard_completion_timeline(&self, group_id: u64) {
        self.state.lock().completion_timelines.remove(&group_id);
    }

    #[cfg(feature = "bench")]
    pub(crate) fn record_completion_handoff_timeline(
        &self,
        timeline: &WalWorkerGroupCompletionTimeline,
    ) {
        let Some(profile) = self.profile() else {
            return;
        };
        if let Some(observation) = Self::handoff_observation(timeline) {
            profile.record_wal_completion_handoff_timeline(observation);
        }
    }

    /// Build the shared V7/V8 per-ticket observation once DATA completion has
    /// been published by the format-specific coordinator.
    #[cfg(feature = "bench")]
    pub(crate) fn handoff_observation(
        timeline: &WalWorkerGroupCompletionTimeline,
    ) -> Option<crate::mem_table::WalCompletionHandoffObservation> {
        let duration_ns = |start: Option<Instant>, end: Option<Instant>| {
            let elapsed = end?.saturating_duration_since(start?).as_nanos();
            Some(elapsed.min(u64::MAX as u128) as u64)
        };
        let submit_to_cqe_observed_ns =
            duration_ns(timeline.sqe_submitted_at, timeline.cqe_observed_at)?;
        let cqe_observed_to_group_finished_ns =
            duration_ns(timeline.cqe_observed_at, timeline.group_finished_at)?;
        let group_finished_to_result_send_start_ns =
            duration_ns(timeline.group_finished_at, timeline.result_send_started_at)?;
        let result_send_start_to_receiver_ns =
            duration_ns(timeline.result_send_started_at, timeline.reaper_recv_at)?;
        let frame_ready_to_submit_request_ns =
            duration_ns(timeline.frame_ready_at, timeline.submit_requested_at);
        let submit_request_to_worker_queue_ns = duration_ns(
            timeline.submit_requested_at,
            timeline.worker_queue_enqueued_at,
        );
        let worker_queue_to_worker_accept_ns = duration_ns(
            timeline.worker_queue_enqueued_at,
            timeline.worker_accepted_at,
        );
        let worker_accept_to_sqe_submit_ns =
            duration_ns(timeline.worker_accepted_at, timeline.sqe_submitted_at);
        let receiver_to_data_complete_publish_ns =
            duration_ns(timeline.reaper_recv_at, timeline.data_complete_published_at);
        Some(crate::mem_table::WalCompletionHandoffObservation {
            group_id: timeline.group_id,
            ticket_start: timeline.ticket_start,
            ticket_end: timeline.ticket_end,
            worker_tid: timeline.worker_tid,
            request_id: timeline.request_id,
            request_start: timeline.request_start,
            request_end: timeline.request_end,
            sampled_ticket: timeline.sampled_ticket,
            frame_ready_monotonic_ns: timeline.frame_ready_monotonic_ns,
            sqe_submitted_monotonic_ns: timeline.sqe_submitted_monotonic_ns,
            cqe_observed_monotonic_ns: timeline.cqe_observed_monotonic_ns,
            data_complete_published_monotonic_ns: timeline.data_complete_published_monotonic_ns,
            frame_ready_to_submit_request_ns,
            submit_request_to_worker_queue_ns,
            worker_queue_to_worker_accept_ns,
            worker_accept_to_sqe_submit_ns,
            submit_to_cqe_observed_ns,
            cqe_observed_to_group_finished_ns,
            group_finished_to_result_send_start_ns,
            result_send_start_to_receiver_ns,
            receiver_to_data_complete_publish_ns,
            data_complete_prefix_end_before: timeline.data_complete_prefix_end_before,
            data_complete_prefix_end_after: timeline.data_complete_prefix_end_after,
            hol_blocker_ticket: timeline.hol_blocker_ticket,
            publication_phases: Some(timeline.publication_phases?),
        })
    }

    /// Let a format with its own logical durability groups report those groups
    /// while still using this worker for physical write and completion metrics.
    #[cfg(feature = "bench")]
    pub(crate) fn suppress_commit_group_metrics(&self) {
        self.suppress_commit_group_metrics
            .store(true, Ordering::Relaxed);
    }

    #[cfg(not(feature = "bench"))]
    pub(crate) fn set_profile(&self, _profile: std::sync::Arc<crate::mem_table::WriteProfile>) {}

    #[cfg(not(feature = "bench"))]
    pub(crate) fn suppress_commit_group_metrics(&self) {}

    #[cfg(feature = "bench")]
    pub(crate) fn profile(&self) -> Option<std::sync::Arc<crate::mem_table::WriteProfile>> {
        self.profile.load_full()
    }

    pub(crate) fn record_worker_eventfd_notification(&self) {
        #[cfg(feature = "bench")]
        if let Some(profile) = self.profile() {
            profile.record_wal_worker_eventfd_notification();
        }
    }

    pub(crate) fn record_worker_eventfd_write(&self) {
        #[cfg(feature = "bench")]
        if let Some(profile) = self.profile() {
            profile.record_wal_worker_eventfd_write();
        }
    }

    /// Capture the active-window tag before an I/O operation.
    ///
    /// The caller must timestamp the operation itself and pass that timestamp
    /// when recording metrics. The tag alone is insufficient because the
    /// worker may be descheduled between this call and the operation.
    pub(crate) fn begin_io_event(&self) -> WalIoEvent<'_> {
        #[cfg(feature = "bench")]
        {
            let diagnostics_enabled = self
                .profile()
                .is_some_and(|profile| profile.wal_sync_diagnostics_enabled());
            if !diagnostics_enabled {
                return WalIoEvent {
                    progress: self,
                    _gate: None,
                    during_sync: false,
                    diagnostics_enabled: false,
                    event_at: None,
                };
            }
            let gate = self.io_event_gate.lock();
            let during_sync = self.sync_active.load(Ordering::Acquire);
            WalIoEvent {
                progress: self,
                _gate: Some(gate),
                during_sync,
                diagnostics_enabled: true,
                event_at: None,
            }
        }

        #[cfg(not(feature = "bench"))]
        {
            WalIoEvent {
                progress: self,
                _progress: PhantomData,
            }
        }
    }

    pub(crate) fn record_write_submission(
        &self,
        count: u64,
        inflight_groups: u64,
        outstanding_write_sqes: u64,
        during_sync: bool,
        event_at: Option<std::time::Instant>,
    ) {
        #[cfg(feature = "bench")]
        {
            let profile = self.profile();
            if let Some(profile) = &profile {
                profile.record_wal_inflight_groups(inflight_groups);
                profile.record_wal_outstanding_write_sqes(outstanding_write_sqes);
            }
            if profile.is_some_and(|profile| profile.wal_sync_diagnostics_enabled()) {
                let mut state = self.state.lock();
                if during_sync && let Some(at) = event_at {
                    state.sync_io_events.push(WalSyncIoEvent {
                        at,
                        kind: WalSyncIoEventKind::WriteSubmission(count),
                    });
                }
            }
        }
        #[cfg(not(feature = "bench"))]
        let _ = (
            count,
            inflight_groups,
            outstanding_write_sqes,
            during_sync,
            event_at,
        );
    }

    pub(crate) fn record_write_completions(
        &self,
        count: u64,
        during_sync: bool,
        event_at: Option<std::time::Instant>,
    ) {
        #[cfg(feature = "bench")]
        {
            if let Some(profile) = self.profile() {
                profile.record_wal_cqe_count(count);
                if profile.wal_sync_diagnostics_enabled() {
                    let mut state = self.state.lock();
                    if during_sync && let Some(at) = event_at {
                        state.sync_io_events.push(WalSyncIoEvent {
                            at,
                            kind: WalSyncIoEventKind::WriteCompletion(count),
                        });
                    }
                }
            }
        }
        #[cfg(not(feature = "bench"))]
        let _ = (count, during_sync, event_at);
    }

    pub(crate) fn record_group_completion(
        &self,
        result: &GroupWriteResult,
        during_sync: bool,
        event_at: Option<std::time::Instant>,
    ) {
        #[cfg(feature = "bench")]
        if result.error.is_none()
            && let Some(profile) = self.profile()
        {
            if profile.wal_worker_group_size_histogram_enabled() {
                profile.record_wal_worker_group(
                    result.tickets.end.saturating_sub(result.tickets.start),
                );
            }
            if !self.suppress_commit_group_metrics.load(Ordering::Relaxed) {
                profile.record_wal_commit_group(result.write_count, result.write_bytes);
            }
            if profile.wal_sync_diagnostics_enabled() {
                let mut state = self.state.lock();
                let previous = state.completed_groups.insert(
                    result.tickets.start,
                    (
                        result.tickets.end,
                        result.write_count,
                        result.write_bytes,
                        event_at.unwrap_or_else(Instant::now),
                    ),
                );
                debug_assert!(previous.is_none(), "WAL group completion is unique");
                while let Some((end, _, _, _)) = state.completed_groups.get(&state.written_frontier)
                {
                    state.written_frontier = *end;
                }
                if during_sync && let Some(at) = event_at {
                    state.sync_io_events.push(WalSyncIoEvent {
                        at,
                        kind: WalSyncIoEventKind::GroupCompletion,
                    });
                }
            }
        }
        #[cfg(not(feature = "bench"))]
        let _ = (result, during_sync, event_at);
    }

    pub(crate) fn record_preallocation_ns(&self, nanos: u64) {
        #[cfg(feature = "bench")]
        if let Some(profile) = self.profile() {
            profile.record_wal_preallocation_ns(nanos);
        }
        #[cfg(not(feature = "bench"))]
        let _ = nanos;
    }

    pub(crate) fn begin_sync(&self, target: u64, durable_frontier: u64) -> SyncProgressSnapshot {
        #[cfg(feature = "bench")]
        {
            let Some(profile) = self.profile().filter(|p| p.wal_sync_diagnostics_enabled()) else {
                let _ = (target, durable_frontier);
                return SyncProgressSnapshot::default();
            };
            drop(profile);
            let mut state = self.state.lock();
            debug_assert!(
                !self.sync_active.load(Ordering::Acquire),
                "only one WAL sync may be active"
            );
            debug_assert_eq!(state.durable_frontier, durable_frontier);
            state.sync_write_sqes_submitted = 0;
            state.sync_write_cqes_completed = 0;
            state.sync_groups_completed = 0;
            let groups_covered = state
                .completed_groups
                .range(durable_frontier..target)
                .count() as u64;
            state.sync_written_frontier_start = state.written_frontier;
            state.sync_written_frontier_end = state.written_frontier;
            state.sync_groups_covered = groups_covered;
            SyncProgressSnapshot {
                written_frontier_start: state.written_frontier,
                written_frontier_end: state.written_frontier,
                groups_covered,
                ..SyncProgressSnapshot::default()
            }
        }

        #[cfg(not(feature = "bench"))]
        {
            let _ = (target, durable_frontier);
            SyncProgressSnapshot::default()
        }
    }

    /// Mark the start of the `fdatasync` observation window after its snapshot
    /// has been prepared. The event gate ensures earlier worker bookkeeping is
    /// assigned to the preceding window before this one starts.
    #[cfg(feature = "bench")]
    pub(crate) fn start_sync_activity(&self) {
        let diagnostics_enabled = self
            .profile()
            .is_some_and(|profile| profile.wal_sync_diagnostics_enabled());

        if diagnostics_enabled {
            let _event_gate = self.io_event_gate.lock();
            let mut state = self.state.lock();
            state.sync_window_open = true;
            state.sync_written_frontier_start = state.written_frontier;
            state.sync_written_frontier_end = state.written_frontier;
            state.sync_io_events.clear();
            let was_active = self.sync_active.swap(true, Ordering::AcqRel);
            debug_assert!(!was_active, "only one WAL sync may be active");
        }
    }

    #[cfg(not(feature = "bench"))]
    pub(crate) fn start_sync_activity(&self) {}

    pub(crate) fn finish_sync(
        &self,
        started_at: Option<std::time::Instant>,
        finished_at: Option<std::time::Instant>,
    ) -> (SyncProgressSnapshot, Option<std::time::Instant>) {
        #[cfg(feature = "bench")]
        {
            // The caller samples both timestamps around the fdatasync call.
            // Event timestamps exclude work in the setup/teardown gaps even if
            // an event retained a stale active-window tag.
            let was_active = self.sync_active.swap(false, Ordering::AcqRel);
            let finished_at = finished_at.unwrap_or_else(Instant::now);
            if !was_active {
                return (SyncProgressSnapshot::default(), Some(finished_at));
            }
            let _event_gate = self.io_event_gate.lock();
            let mut state = self.state.lock();
            let started_at =
                started_at.expect("active benchmark WAL sync records its start timestamp");
            let mut written_frontier_start = state.sync_written_frontier_start;
            loop {
                let next_group = state
                    .completed_groups
                    .get(&written_frontier_start)
                    .map(|(end, _, _, completed_at)| (*end, *completed_at));
                let Some((end, completed_at)) = next_group else {
                    break;
                };
                if completed_at >= started_at {
                    break;
                }
                written_frontier_start = end;
            }
            state.sync_written_frontier_start = written_frontier_start;
            let mut write_sqes_submitted = 0_u64;
            let mut write_cqes_completed = 0_u64;
            let mut groups_completed = 0_u64;
            for event in &state.sync_io_events {
                if event.at < started_at || event.at >= finished_at {
                    continue;
                }
                match event.kind {
                    WalSyncIoEventKind::WriteSubmission(count) => {
                        write_sqes_submitted = write_sqes_submitted.saturating_add(count);
                    }
                    WalSyncIoEventKind::WriteCompletion(count) => {
                        write_cqes_completed = write_cqes_completed.saturating_add(count);
                    }
                    WalSyncIoEventKind::GroupCompletion => {
                        groups_completed = groups_completed.saturating_add(1);
                    }
                }
            }
            state.sync_write_sqes_submitted = write_sqes_submitted;
            state.sync_write_cqes_completed = write_cqes_completed;
            state.sync_groups_completed = groups_completed;
            state.sync_io_events.clear();
            state.sync_written_frontier_end = written_frontier_start;
            loop {
                let next_group = state
                    .completed_groups
                    .get(&state.sync_written_frontier_end)
                    .map(|(end, _, _, completed_at)| (*end, *completed_at));
                let Some((end, completed_at)) = next_group else {
                    break;
                };
                if completed_at >= finished_at {
                    break;
                }
                state.sync_written_frontier_end = end;
            }
            state.sync_window_open = false;
            (
                SyncProgressSnapshot {
                    written_frontier_start,
                    written_frontier_end: state.sync_written_frontier_end,
                    write_sqes_submitted: state.sync_write_sqes_submitted,
                    write_cqes_completed: state.sync_write_cqes_completed,
                    groups_completed: state.sync_groups_completed,
                    groups_covered: state.sync_groups_covered,
                },
                Some(finished_at),
            )
        }

        #[cfg(not(feature = "bench"))]
        {
            let _ = (started_at, finished_at);
            (SyncProgressSnapshot::default(), None)
        }
    }

    pub(crate) fn mark_durable(&self, target: u64) {
        #[cfg(feature = "bench")]
        {
            let Some(profile) = self.profile().filter(|p| p.wal_sync_diagnostics_enabled()) else {
                let _ = target;
                return;
            };
            drop(profile);
            let mut state = self.state.lock();
            debug_assert!(!self.sync_active.load(Ordering::Acquire));
            state.durable_frontier = state.durable_frontier.max(target);
            state.completed_groups = state.completed_groups.split_off(&target);
        }
        #[cfg(not(feature = "bench"))]
        let _ = target;
    }
}

const DEFAULT_INFLIGHT_GROUPS: usize = 32;
const MAX_INFLIGHT_GROUPS: usize = 1024;
const MAX_OUTSTANDING_SQES: usize = RING_SIZE;
const DIRECT_IO_ALIGNMENT: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct GroupId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct RequestId(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct BufferId(u64);

const SQE_KIND_SHIFT: u32 = 62;
pub(crate) const SQE_TOKEN_MASK: u64 = (1_u64 << SQE_KIND_SHIFT) - 1;
const SHARED_SQE_SLOT_SHIFT: u32 = 56;
const SHARED_SQE_SLOT_BITS: u32 = SQE_KIND_SHIFT - SHARED_SQE_SLOT_SHIFT;
const MAX_SHARED_WORKER_LANES: usize = 1_usize << SHARED_SQE_SLOT_BITS;
const SHARED_SQE_SLOT_MASK: u64 = (MAX_SHARED_WORKER_LANES as u64) - 1;
const SHARED_SQE_TOKEN_MASK: u64 = (1_u64 << SHARED_SQE_SLOT_SHIFT) - 1;

fn encode_shared_sqe_user_data(slot_idx: u8, tag: WorkerSqeTag) -> Result<u64, WorkerError> {
    if usize::from(slot_idx) >= MAX_SHARED_WORKER_LANES || tag.token > SHARED_SQE_TOKEN_MASK {
        return Err(WorkerError::InvalidSqeTag);
    }
    Ok(((tag.kind as u64) << SQE_KIND_SHIFT)
        | (u64::from(slot_idx) << SHARED_SQE_SLOT_SHIFT)
        | tag.token)
}

fn decode_shared_sqe_user_data(raw: u64) -> Result<(u8, WorkerSqeTag), WorkerError> {
    let kind = match raw >> SQE_KIND_SHIFT {
        0 => WorkerSqeKind::Data,
        1 => WorkerSqeKind::FrontierWrite,
        2 => WorkerSqeKind::Fsync,
        _ => return Err(WorkerError::InvalidSqeTag),
    };
    let slot_idx = ((raw >> SHARED_SQE_SLOT_SHIFT) & SHARED_SQE_SLOT_MASK) as u8;
    let token = raw & SHARED_SQE_TOKEN_MASK;
    Ok((slot_idx, WorkerSqeTag { kind, token }))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum WorkerSqeKind {
    Data = 0,
    FrontierWrite = 1,
    Fsync = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DurabilitySqeKind {
    FrontierWrite,
    Fsync,
}

impl From<DurabilitySqeKind> for WorkerSqeKind {
    fn from(kind: DurabilitySqeKind) -> Self {
        match kind {
            DurabilitySqeKind::FrontierWrite => Self::FrontierWrite,
            DurabilitySqeKind::Fsync => Self::Fsync,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkerSqeTag {
    pub(crate) kind: WorkerSqeKind,
    pub(crate) token: u64,
}

impl WorkerSqeTag {
    fn data(request_id: RequestId) -> Self {
        Self {
            kind: WorkerSqeKind::Data,
            token: request_id.0,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn frontier_write(token: u64) -> Self {
        Self {
            kind: WorkerSqeKind::FrontierWrite,
            token,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn fsync(token: u64) -> Self {
        Self {
            kind: WorkerSqeKind::Fsync,
            token,
        }
    }

    pub(crate) fn encode(self) -> Result<u64, WorkerError> {
        if self.token > SQE_TOKEN_MASK {
            return Err(WorkerError::InvalidSqeTag);
        }
        Ok(((self.kind as u64) << SQE_KIND_SHIFT) | self.token)
    }

    fn decode(raw: u64) -> Result<Self, WorkerError> {
        let kind = match raw >> SQE_KIND_SHIFT {
            0 => WorkerSqeKind::Data,
            1 => WorkerSqeKind::FrontierWrite,
            2 => WorkerSqeKind::Fsync,
            _ => return Err(WorkerError::InvalidSqeTag),
        };
        Ok(Self {
            kind,
            token: raw & SQE_TOKEN_MASK,
        })
    }
}

/// An owned buffer and its already-reserved location in the WAL file.
pub(crate) struct WriteBuffer<B = DirectBuf> {
    buffer: B,
    file_offset: u64,
    write_len: usize,
    #[cfg(feature = "bench")]
    ticket_timeline: Option<WalWorkerTicketTimelineSeed>,
}

impl<B> WriteBuffer<B> {
    pub(crate) fn new(buffer: B, file_offset: u64, write_len: usize) -> Self {
        Self {
            buffer,
            file_offset,
            write_len,
            #[cfg(feature = "bench")]
            ticket_timeline: None,
        }
    }

    #[cfg(feature = "bench")]
    pub(crate) fn with_ticket_timeline(mut self, ticket: u64, frame_ready_at: Instant) -> Self {
        let frame_ready_monotonic_ns = monotonic_now_ns().map(|now| {
            let elapsed = Instant::now()
                .saturating_duration_since(frame_ready_at)
                .as_nanos()
                .min(u64::MAX as u128) as u64;
            now.saturating_sub(elapsed)
        });
        self.ticket_timeline = Some(WalWorkerTicketTimelineSeed {
            ticket,
            frame_ready_at,
            frame_ready_monotonic_ns,
        });
        self
    }
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy)]
struct WalWorkerTicketTimelineSeed {
    ticket: u64,
    frame_ready_at: Instant,
    frame_ready_monotonic_ns: Option<u64>,
}

/// Avoid a heap allocation for the common one-write group while retaining a
/// spill vector for groups that contain multiple writes.
pub(crate) struct WriteGroupBuffers<B> {
    first: Option<WriteBuffer<B>>,
    rest: Vec<WriteBuffer<B>>,
}

impl<B> WriteGroupBuffers<B> {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            first: None,
            rest: Vec::with_capacity(capacity.saturating_sub(1)),
        }
    }

    pub(crate) fn push(&mut self, write: WriteBuffer<B>) {
        if self.first.is_none() {
            self.first = Some(write);
        } else {
            self.rest.push(write);
        }
    }

    pub(crate) fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.rest.len()
    }

    fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    fn first(&self) -> Option<&WriteBuffer<B>> {
        self.first.as_ref()
    }

    fn last(&self) -> Option<&WriteBuffer<B>> {
        self.rest.last().or(self.first.as_ref())
    }

    fn iter(&self) -> impl Iterator<Item = &WriteBuffer<B>> {
        self.first.iter().chain(self.rest.iter())
    }

    fn into_iter(self) -> impl Iterator<Item = WriteBuffer<B>> {
        self.first.into_iter().chain(self.rest)
    }
}

impl<B> From<Vec<WriteBuffer<B>>> for WriteGroupBuffers<B> {
    fn from(writes: Vec<WriteBuffer<B>>) -> Self {
        let mut writes = writes.into_iter();

        Self {
            first: writes.next(),
            rest: writes.collect(),
        }
    }
}

/// A ticket-ordered group whose physical allocation span is accounted for by
/// DATA writes and any explicitly reserved FRONTIER frames.
pub(crate) struct WriteGroup<B = DirectBuf> {
    tickets: Range<u64>,
    writes: WriteGroupBuffers<B>,
    allocation_range: Range<u64>,
    write_bytes: u64,
    #[cfg(feature = "bench")]
    submit_requested_at: Option<Instant>,
    #[cfg(feature = "bench")]
    worker_queue_enqueued_at: Option<Instant>,
    #[cfg(feature = "bench")]
    worker_accepted_at: Option<Instant>,
}

impl<B> WriteGroup<B> {
    pub(crate) fn new(
        tickets: Range<u64>,
        writes: impl Into<WriteGroupBuffers<B>>,
    ) -> Result<Self, WorkerError> {
        let writes = writes.into();
        if tickets.start >= tickets.end {
            return Err(WorkerError::InvalidTicketRange);
        }
        if writes.is_empty() {
            return Err(WorkerError::EmptyGroup);
        }

        let first_offset = writes
            .first()
            .expect("nonempty group has first write")
            .file_offset;
        let last_write = writes.last().expect("nonempty group has last write");
        let allocation_end = last_write
            .file_offset
            .checked_add(last_write.write_len as u64)
            .ok_or(WorkerError::InvalidWriteRange)?;

        Self::new_with_frontiers(tickets, writes, first_offset..allocation_end, &[])
    }

    #[cfg(feature = "bench")]
    fn first_data_offset(&self) -> u64 {
        // A reserved FRONTIER may precede the first DATA write.
        self.writes
            .first()
            .expect("validated group has DATA writes")
            .file_offset
    }

    /// Build a group whose reserved physical span is tiled by DATA writes and
    /// the listed FRONTIER frames. The offsets must be the complete reserved
    /// marker list for this span. Marker writes are completed separately by the
    /// durability coordinator; they are included here to validate physical
    /// ordering and advance the worker's allocation cursor across the gap.
    pub(crate) fn new_with_frontiers(
        tickets: Range<u64>,
        writes: impl Into<WriteGroupBuffers<B>>,
        allocation_range: Range<u64>,
        frontier_offsets: &[u64],
    ) -> Result<Self, WorkerError> {
        let writes = writes.into();
        if tickets.start >= tickets.end {
            return Err(WorkerError::InvalidTicketRange);
        }
        if writes.is_empty() {
            return Err(WorkerError::EmptyGroup);
        }
        if allocation_range.start >= allocation_range.end
            || !allocation_range
                .start
                .is_multiple_of(DIRECT_IO_ALIGNMENT as u64)
            || !allocation_range
                .end
                .is_multiple_of(DIRECT_IO_ALIGNMENT as u64)
            || allocation_range.end > MAX_WAL_FILE_SIZE
        {
            return Err(WorkerError::InvalidWriteRange);
        }

        let mut expected_offset = allocation_range.start;
        let mut frontier_index = 0;
        let mut write_bytes = 0_u64;
        for write in writes.iter() {
            if write.write_len == 0
                || write.write_len > i32::MAX as usize
                || !write.write_len.is_multiple_of(DIRECT_IO_ALIGNMENT)
                || !write.file_offset.is_multiple_of(DIRECT_IO_ALIGNMENT as u64)
            {
                return Err(WorkerError::InvalidWriteRange);
            }
            while frontier_index < frontier_offsets.len()
                && frontier_offsets[frontier_index] < write.file_offset
            {
                if frontier_offsets[frontier_index] != expected_offset {
                    return Err(WorkerError::InvalidWriteRange);
                }
                expected_offset = expected_offset
                    .checked_add(DIRECT_IO_ALIGNMENT as u64)
                    .ok_or(WorkerError::InvalidWriteRange)?;
                frontier_index += 1;
            }
            if write.file_offset != expected_offset {
                return Err(WorkerError::InvalidWriteRange);
            }
            expected_offset = write
                .file_offset
                .checked_add(write.write_len as u64)
                .ok_or(WorkerError::InvalidWriteRange)?;
            if expected_offset > allocation_range.end || expected_offset > MAX_WAL_FILE_SIZE {
                return Err(WorkerError::InvalidWriteRange);
            }
            write_bytes = write_bytes
                .checked_add(write.write_len as u64)
                .ok_or(WorkerError::InvalidWriteRange)?;
        }
        while frontier_index < frontier_offsets.len() {
            if frontier_offsets[frontier_index] != expected_offset {
                return Err(WorkerError::InvalidWriteRange);
            }
            expected_offset = expected_offset
                .checked_add(DIRECT_IO_ALIGNMENT as u64)
                .ok_or(WorkerError::InvalidWriteRange)?;
            frontier_index += 1;
        }
        if expected_offset != allocation_range.end {
            return Err(WorkerError::InvalidWriteRange);
        }

        Ok(Self {
            tickets,
            writes,
            allocation_range,
            write_bytes,
            #[cfg(feature = "bench")]
            submit_requested_at: None,
            #[cfg(feature = "bench")]
            worker_queue_enqueued_at: None,
            #[cfg(feature = "bench")]
            worker_accepted_at: None,
        })
    }
}

pub(crate) trait WorkerBuffer: Send + 'static + Sized {
    fn as_ptr(&self) -> *const u8;
    fn len(&self) -> usize;
    fn cap(&self) -> usize;
    fn retire(self, pool: &ArrayQueue<Self>);
}

impl WorkerBuffer for DirectBuf {
    fn as_ptr(&self) -> *const u8 {
        DirectBuf::as_ptr(self)
    }

    fn len(&self) -> usize {
        DirectBuf::len(self)
    }

    fn cap(&self) -> usize {
        DirectBuf::cap(self)
    }

    fn retire(self, pool: &ArrayQueue<Self>) {
        if self.cap() == BUFFER_POOL_BUF_SIZE {
            let _ = pool.push(self);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteState {
    Ready,
    Staged,
    Submitted,
    Ambiguous,
    Completed,
    Failed,
    Cancelled,
}

impl WriteState {
    fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    fn may_be_kernel_owned(self) -> bool {
        matches!(self, Self::Staged | Self::Submitted | Self::Ambiguous)
    }
}

struct OwnedWrite<B> {
    group_id: GroupId,
    buffer_id: BufferId,
    buffer: Option<B>,
    file_offset: u64,
    write_len: usize,
    state: WriteState,
    #[cfg(feature = "bench")]
    ticket_timeline: Option<WalWorkerTicketTimelineSeed>,
}

// The transport uses the FRONTIER token for both physical tags (distinct kinds).
// Only the coordinator may allocate a logical Fsync token, after a full FRONTIER CQE.
struct LinkedPair<B> {
    token: u64,
    first: Option<CompletedDurabilityOp<B>>,
}

impl<B> LinkedPair<B> {
    fn collect(
        &mut self,
        op: CompletedDurabilityOp<B>,
    ) -> Result<Option<(CompletedDurabilityOp<B>, CompletedDurabilityOp<B>)>> {
        ensure!(op.token == self.token, "stale linked durability CQE");
        let Some(first) = self.first.take() else {
            self.first = Some(op);
            return Ok(None);
        };
        ensure!(first.kind != op.kind, "duplicate linked durability CQE");
        Ok(Some(if first.kind == DurabilitySqeKind::FrontierWrite {
            (first, op)
        } else {
            (op, first)
        }))
    }
}

fn finish_linked_sync<B: WorkerBuffer>(
    handler: &mut dyn DurabilityCqeHandler<B>,
    next: DurabilityNextOp<B>,
    mut sync: CompletedDurabilityOp<B>,
) -> Result<DurabilityNextOp<B>> {
    // EINTR on FRONTIER retries the head with a fresh token. Its cancelled tail cannot publish.
    let DurabilityNextOp::EnqueueFsync { token } = next else {
        return Ok(next);
    };
    sync.token = token;
    handler.on_durability_terminal(DurabilityTerminal::Completed(sync))
}

struct OwnedDurabilityOp<B> {
    kind: WorkerSqeKind,
    token: u64,
    buffer: Option<B>,
    file_offset: u64,
    write_len: usize,
    state: WriteState,
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DurabilitySqeSubmission {
    pub(crate) kind: WorkerSqeKind,
    pub(crate) token: u64,
    buffer_ptr: *const u8,
    file_offset: u64,
    write_len: usize,
}

pub(crate) enum StagedSqe {
    Data(WriteSubmission),
    Durability(DurabilitySqeSubmission),
}

#[allow(dead_code)]
#[derive(Debug)]
pub(crate) struct CompletedDurabilityOp<B> {
    pub(crate) kind: DurabilitySqeKind,
    pub(crate) token: u64,
    pub(crate) result: i32,
    pub(crate) write_len: usize,
    pub(crate) buffer: Option<B>,
}

#[allow(dead_code)]
#[derive(Debug)]
pub(crate) enum DurabilityTerminal<B> {
    Completed(CompletedDurabilityOp<B>),
    Cancelled { kind: DurabilitySqeKind, token: u64 },
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum WalSqeDurabilityMode {
    #[default]
    BufferedFsync,
    DirectDsync,
}

#[allow(dead_code)]
#[derive(Debug)]
pub(crate) enum DurabilityNextOp<B> {
    None,
    EnqueueFrontierWrite {
        token: u64,
        file_offset: u64,
        buffer: B,
    },
    EnqueueFsync {
        token: u64,
    },
}

impl<B> DurabilityNextOp<B> {
    pub(crate) fn identity(&self) -> Option<(DurabilitySqeKind, u64)> {
        match self {
            Self::None => None,
            Self::EnqueueFrontierWrite { token, .. } => {
                Some((DurabilitySqeKind::FrontierWrite, *token))
            }
            Self::EnqueueFsync { token } => Some((DurabilitySqeKind::Fsync, *token)),
        }
    }
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WorkerWaitWakeReason {
    RingCqe,
    Command,
    Both,
    Timeout,
    ImmediateCommand,
    ImmediateDeadline,
}

#[allow(dead_code)]
pub(crate) trait DurabilityCqeHandler<B: WorkerBuffer> {
    fn on_durability_terminal(
        &mut self,
        terminal: DurabilityTerminal<B>,
    ) -> Result<DurabilityNextOp<B>>;

    fn on_durability_enqueue_failed(&mut self, kind: DurabilitySqeKind, token: u64);

    fn on_data_group_finished(&mut self, result: &GroupWriteResult) -> Result<()> {
        let _ = result;
        Ok(())
    }

    fn poll_durability(&mut self, now: Instant) -> Result<DurabilityNextOp<B>> {
        let _ = now;
        Ok(DurabilityNextOp::None)
    }

    fn poll_deferred_data_groups(
        &mut self,
        max_groups: usize,
        now: Instant,
    ) -> Result<(Vec<WriteGroup<B>>, bool)> {
        let _ = (max_groups, now);
        Ok((Vec::new(), false))
    }

    fn has_pending_deferred_data(&self) -> bool {
        false
    }

    fn has_active_durability_work(&self) -> bool {
        !self.durability_is_idle()
    }

    fn on_shutdown_abandon_unrunnable_deferred(&mut self) {}

    #[cfg(feature = "bench")]
    fn on_linked_fsync_submitted(&mut self) {}

    fn link_frontier_sync(&self) -> bool {
        false
    }

    fn max_active_durability_ops(&self) -> usize {
        1
    }

    #[cfg(feature = "bench")]
    fn poll_prepare_next_cycle(&mut self) -> Result<bool> {
        Ok(false)
    }

    #[cfg(feature = "bench")]
    fn on_post_cqe_batch_after_fsync(&mut self, inflight_data_sqes: usize) {
        let _ = inflight_data_sqes;
    }

    #[cfg(feature = "bench")]
    fn set_inflight_data_sqes(&mut self, inflight_data_sqes: usize) {
        let _ = inflight_data_sqes;
    }

    fn next_durability_deadline(&self) -> Option<Instant> {
        None
    }

    fn durability_is_idle(&self) -> bool {
        true
    }

    fn is_durability_poisoned(&self) -> bool {
        false
    }

    fn sqe_durability_mode(&self) -> WalSqeDurabilityMode {
        WalSqeDurabilityMode::BufferedFsync
    }

    fn data_writev_max_iovecs(&self) -> usize {
        1
    }

    fn data_writev_coalesce_policy(&self) -> DataWritevCoalescePolicy {
        DataWritevCoalescePolicy::default()
    }

    fn has_admitted_not_ready_tickets(&self) -> bool {
        false
    }

    #[cfg(feature = "bench")]
    fn on_data_writev_coalesce_event(&mut self, event: DataWritevCoalesceEvent) {
        let _ = event;
    }

    fn durability_ready_data_drain_cap(&self) -> Option<usize> {
        None
    }

    /// Called after each receive iteration that began with a `Ready` durability operation.
    /// `deferred_commands` is the `commands.len()` queue-depth snapshot observed on a cap hit
    /// (may include control commands and recount entries across repeated cap hits).
    #[cfg(feature = "bench")]
    fn on_durability_ready_data_drain(
        &mut self,
        drained_groups: usize,
        cap_hit: bool,
        deferred_commands: usize,
    ) {
        let _ = (drained_groups, cap_hit, deferred_commands);
    }

    #[cfg(test)]
    fn on_test_sqes_staged(&mut self, _staged: &[StagedSqe]) {}

    #[cfg(feature = "bench")]
    fn on_data_sqe_submitted(&mut self, buffers: usize) {
        let _ = buffers;
    }

    #[cfg(feature = "bench")]
    fn on_deferred_enqueue(&mut self, _offset: u64) {}

    #[cfg(feature = "bench")]
    fn on_arrival_stage(
        &mut self,
        _state: crate::wal::v8::arrival::Durability,
        _end: u64,
        _write_len: usize,
        _diag: DataSqeStageDiagnostics,
    ) {
    }

    #[cfg(feature = "bench")]
    fn on_data_sqe_staged(&mut self, diag: DataSqeStageDiagnostics) {
        let _ = diag;
    }

    #[cfg(test)]
    fn record_test_data_writev_sqe(&mut self, _buffers: usize) {}

    #[cfg(feature = "bench")]
    fn on_data_cqe_completed(&mut self, succeeded: bool) {
        let _ = succeeded;
    }

    #[cfg(feature = "bench")]
    fn worker_critical_path_enabled(&self) -> bool {
        false
    }

    #[cfg(feature = "bench")]
    fn on_durability_sqe_submitted_count(&mut self, kind: DurabilitySqeKind) {
        let _ = kind;
    }

    #[cfg(feature = "bench")]
    fn on_durability_sqe_submitted(
        &mut self,
        kind: DurabilitySqeKind,
        token: u64,
        submit_started_at: Instant,
        submit_done_at: Instant,
    ) {
        let _ = (kind, token, submit_started_at, submit_done_at);
    }

    #[cfg(feature = "bench")]
    fn on_durability_terminal_with_cq_len(
        &mut self,
        terminal: DurabilityTerminal<B>,
        cq_ring_len: Option<&dyn Fn() -> usize>,
    ) -> Result<DurabilityNextOp<B>> {
        let _ = cq_ring_len;
        self.on_durability_terminal(terminal)
    }

    #[cfg(feature = "bench")]
    fn on_durability_cqe_reaped(&mut self, kind: DurabilitySqeKind, token: u64, at: Instant) {
        let _ = (kind, token, at);
    }

    #[cfg(feature = "bench")]
    fn on_worker_sqe_submit(&mut self, duration: std::time::Duration, sqe_count: usize) {
        let _ = (duration, sqe_count);
    }

    #[cfg(feature = "bench")]
    fn on_worker_wait_finished(
        &mut self,
        duration: std::time::Duration,
        reason: WorkerWaitWakeReason,
    ) {
        let _ = (duration, reason);
    }

    #[cfg(feature = "bench")]
    fn cpu_sink(&self) -> Option<cpu::Sink> {
        None
    }
    #[cfg(feature = "bench")]
    fn on_worker_idle_flush_diagnostics(&mut self) {}
}

struct GroupState {
    tickets: Range<u64>,
    file_range: Range<u64>,
    write_bytes: u64,
    request_ids: Range<u64>,
    next_ready_index: usize,
    remaining_writes: usize,
    error: Option<String>,
    #[cfg(feature = "bench")]
    completion_timeline: Option<GroupCompletionTimeline>,
    #[cfg(feature = "bench")]
    submit_requested_at: Option<Instant>,
    #[cfg(feature = "bench")]
    worker_queue_enqueued_at: Option<Instant>,
    #[cfg(feature = "bench")]
    worker_accepted_at: Option<Instant>,
}

#[cfg(feature = "bench")]
struct GroupCompletionTimeline {
    request_id: u64,
    sampled_ticket: Option<u64>,
    frame_ready_at: Option<Instant>,
    frame_ready_monotonic_ns: Option<u64>,
    submit_requested_at: Option<Instant>,
    worker_queue_enqueued_at: Option<Instant>,
    worker_accepted_at: Option<Instant>,
    sqe_submitted_at: Option<Instant>,
    sqe_submitted_monotonic_ns: Option<u64>,
    cqe_observed_at: Option<Instant>,
    cqe_observed_monotonic_ns: Option<u64>,
}

#[cfg(feature = "bench")]
fn monotonic_now_ns() -> Option<u64> {
    let mut timestamp = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: `clock_gettime` initializes the timespec on success.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, timestamp.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: the successful call above initialized the timespec.
    let timestamp = unsafe { timestamp.assume_init() };
    u64::try_from(timestamp.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(timestamp.tv_nsec).ok()?)
}

#[cfg(all(feature = "bench", target_os = "linux"))]
fn current_kernel_tid() -> Option<u64> {
    // SAFETY: `gettid` takes no arguments and has no memory-safety requirements.
    let tid = unsafe { libc::syscall(libc::SYS_gettid) };
    u64::try_from(tid).ok()
}

#[cfg(all(feature = "bench", not(target_os = "linux")))]
fn current_kernel_tid() -> Option<u64> {
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkerError {
    InvalidTicketRange,
    EmptyGroup,
    InvalidWriteRange,
    TicketHole,
    DuplicateGroup,
    TooManyGroups,
    Poisoned,
    CounterOverflow,
    UnknownRequest,
    RequestNotStaged,
    RequestNotOutstanding,
    TooManySqes,
    NotQuiescent,
    InvalidRebaseCursor,
    StaleRebaseGeneration,
    InvalidSqeTag,
    DurabilityOpAlreadyActive,
    UnknownDurabilityOp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkerRebaseCursor {
    pub(crate) next_ticket: u64,
    pub(crate) next_file_offset: Option<u64>,
    pub(crate) generation: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DataWritevCoalescePolicy {
    pub(crate) target_frames: usize,
    pub(crate) max_wait: std::time::Duration,
}

impl DataWritevCoalescePolicy {
    pub(crate) const fn is_enabled(self) -> bool {
        self.target_frames >= 2 && !self.max_wait.is_zero()
    }
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DataWritevCoalesceReleaseReason {
    TargetMet,
    DeadlineExpired,
    InflightZero,
    NoAdmittedPending,
    FlushOrStop,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DataWritevCoalesceEvent {
    DecisionEligible,
    DeferredStart,
    Released {
        reason: DataWritevCoalesceReleaseReason,
        wait_ns: u64,
    },
}

fn clear_writev_coalesce_state_as_flush_or_stop(
    state: &mut WritevCoalesceState,
    now_override: Option<Instant>,
    #[cfg(feature = "bench")] on_coalesce_event: &mut dyn FnMut(DataWritevCoalesceEvent),
) {
    if state.deadline.is_some() {
        #[cfg(feature = "bench")]
        if let Some(started_at) = state.started_at.take() {
            let now = now_override.unwrap_or_else(Instant::now);
            let wait_ns = now.saturating_duration_since(started_at).as_nanos() as u64;
            on_coalesce_event(DataWritevCoalesceEvent::Released {
                reason: DataWritevCoalesceReleaseReason::FlushOrStop,
                wait_ns,
            });
        }
        #[cfg(not(feature = "bench"))]
        let _ = now_override;
        state.clear();
    }
}

fn merge_writev_coalesce_wake_deadline(
    durability_deadline: Option<Instant>,
    coalesce_deadline: Option<Instant>,
    outstanding_sqes: usize,
) -> Option<Instant> {
    if outstanding_sqes >= MAX_OUTSTANDING_SQES {
        return durability_deadline;
    }
    match (durability_deadline, coalesce_deadline) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct WritevCoalesceState {
    deadline: Option<Instant>,
    #[cfg(feature = "bench")]
    started_at: Option<Instant>,
}

impl WritevCoalesceState {
    fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn clear(&mut self) {
        self.deadline = None;
        #[cfg(feature = "bench")]
        {
            self.started_at = None;
        }
    }
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DataSqeStopReason {
    MaxIovecs,
    QueueEmpty,
    OffsetGap,
    MaxBytes,
    Poisoned,
    WritevDisabled,
}

#[cfg(feature = "bench")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DataSqeStageDiagnostics {
    pub(crate) frames_in_sqe: usize,
    pub(crate) ready_frames_before: usize,
    pub(crate) contiguous_ready_frames: usize,
    pub(crate) stop_reason: DataSqeStopReason,
    pub(crate) data_sqe_inflight: usize,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct WriteSubmission {
    request_id: RequestId,
    group_id: GroupId,
    buffer_id: BufferId,
    buffer_ptr: *const u8,
    file_offset: u64,
    write_len: usize,
    iovecs_ptr: Option<*const libc::iovec>,
    iovecs_len: u32,
    #[cfg(feature = "bench")]
    writev_diag: DataSqeStageDiagnostics,
}

struct CoalescedDataSqe {
    members: Vec<RequestId>,
    iovecs: Vec<libc::iovec>,
    total_write_len: usize,
}

// SAFETY: `CoalescedDataSqe` is owned exclusively by `WorkerCore` and its
// `iovec` pointers reference `WorkerCore`-owned `DirectBuf`s (which are `Send`)
// that remain alive until the SQE completes or is leaked on drop.
unsafe impl Send for CoalescedDataSqe {}

pub(crate) enum WorkerEvent<B> {
    BufferRetired(B),
    DurabilityCancelled {
        kind: DurabilitySqeKind,
        token: u64,
    },
    #[cfg(feature = "bench")]
    CompletionTimeline(Box<WalWorkerGroupCompletionTimeline>),
    GroupFinished(GroupWriteResult),
}

/// Completion of all writes in one group. A successful result means every
/// write CQE was full length; it does not imply WAL durability.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GroupWriteResult {
    pub(crate) group_id: u64,
    pub(crate) tickets: Range<u64>,
    pub(crate) write_count: u64,
    pub(crate) write_bytes: u64,
    pub(crate) error: Option<String>,
}

/// Completion envelope used only by the Cursor direct-delivery experiment.
/// The I/O worker publishes it to a bounded queue without waiting for the
/// durability driver; the driver remains responsible for validating and
/// applying the result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DirectGroupWriteCompletion {
    pub(crate) result: GroupWriteResult,
    #[cfg(feature = "bench")]
    pub(crate) completion_observed_at: Option<Instant>,
}

#[derive(Clone)]
pub(crate) enum WorkerCompletionSender {
    Relay(Sender<GroupWriteResult>),
    CursorDirect {
        sender: Sender<DirectGroupWriteCompletion>,
        handle: WalV8WorkerCompletionHandle,
    },
    EmbeddedDurability {
        handle: WalV8WorkerCompletionHandle,
    },
}

struct WorkerCompletionConfig<B: WorkerBuffer> {
    sender: WorkerCompletionSender,
    receiver: Option<Receiver<GroupWriteResult>>,
    failure_events: Option<Sender<GroupWriteResult>>,
    durability_handler: Option<Box<dyn DurabilityCqeHandler<B> + Send>>,
    group_limit: Option<usize>,
}

impl WorkerCompletionSender {
    fn is_embedded_durability(&self) -> bool {
        matches!(self, Self::EmbeddedDurability { .. })
    }

    fn supports_completion_timeline(&self) -> bool {
        matches!(self, Self::Relay(_))
    }

    fn fail_stop_after_delivery_error(&self) -> bool {
        !matches!(self, Self::Relay(_))
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Relay(sender) => sender.is_empty(),
            Self::CursorDirect { sender, .. } => sender.is_empty(),
            Self::EmbeddedDurability { .. } => true,
        }
    }

    fn send(&self, result: GroupWriteResult) -> Result<()> {
        if self.enqueue(result)? {
            self.notify_completion_queued()?;
        }
        Ok(())
    }

    fn notify_completion_queued(&self) -> Result<()> {
        match self {
            Self::Relay(_) | Self::EmbeddedDurability { .. } => Ok(()),
            Self::CursorDirect { handle, .. } => handle.notify_completion_queued(),
        }
    }

    /// Enqueue a completion and return whether the direct queue needs a progress notification.
    fn enqueue(&self, result: GroupWriteResult) -> Result<bool> {
        match self {
            Self::Relay(sender) => sender
                .send(result)
                .map(|()| false)
                .map_err(|error| anyhow!("WAL worker completion receiver stopped: {error}")),
            Self::CursorDirect {
                sender,
                handle: _handle,
            } => {
                if let Some(error) = &result.error {
                    bail!("WAL DATA worker reported terminal failure: {error}");
                }
                #[cfg(feature = "chaos-testing")]
                crate::chaos::failpoint::wal_crash_point("wal_v8.parallel.after_data_write");

                let event = DirectGroupWriteCompletion {
                    result,
                    #[cfg(feature = "bench")]
                    completion_observed_at: _handle.capture_data_completion_time(),
                };
                sender.try_send(event).map_err(|error| {
                    anyhow!("Cursor direct completion queue overflow or disconnect: {error}")
                })?;
                Ok(true)
            }
            Self::EmbeddedDurability { .. } => {
                if let Some(error) = &result.error {
                    bail!("WAL DATA worker reported terminal failure: {error}");
                }
                #[cfg(feature = "chaos-testing")]
                crate::chaos::failpoint::wal_crash_point("wal_v8.parallel.after_data_write");
                Ok(false)
            }
        }
    }

    /// Terminal cleanup runs after a failure has already stopped normal
    /// delivery. Relay users retain the historical error events; Cursor direct
    /// and embedded-durability delivery rely on the worker exit guard to poison
    /// after cleanup.
    fn send_terminal(&self, result: GroupWriteResult) {
        match self {
            Self::Relay(sender) => {
                let _ = sender.send(result);
            }
            Self::CursorDirect { .. } | Self::EmbeddedDurability { .. } => {}
        }
    }

    fn failure_handle(&self) -> Option<WalV8WorkerCompletionHandle> {
        match self {
            Self::Relay(_) => None,
            Self::CursorDirect { handle, .. } | Self::EmbeddedDurability { handle } => {
                Some(handle.clone())
            }
        }
    }
}

struct WorkerCompletionExitGuard {
    slots: Arc<GroupSlots>,
    failure_handle: Option<WalV8WorkerCompletionHandle>,
    // Keep the direct completion channel connected until failure cleanup and
    // terminal poison publication have completed.
    _completion_sender_keepalive: Option<WorkerCompletionSender>,
    completed: bool,
    failure_reported: bool,
}

impl WorkerCompletionExitGuard {
    fn new(
        slots: Arc<GroupSlots>,
        failure_handle: Option<WalV8WorkerCompletionHandle>,
        completion_sender_keepalive: Option<WorkerCompletionSender>,
    ) -> Self {
        Self {
            slots,
            failure_handle,
            _completion_sender_keepalive: completion_sender_keepalive,
            completed: false,
            failure_reported: false,
        }
    }

    fn complete(&mut self) {
        self.completed = true;
    }

    fn failure_reported(&mut self) {
        self.failure_reported = true;
    }
}

impl Drop for WorkerCompletionExitGuard {
    fn drop(&mut self) {
        if self.completed || self.failure_handle.is_none() {
            return;
        }

        close_group_admission(&self.slots);
        if !self.failure_reported
            && let Some(handle) = &self.failure_handle
        {
            if self
                ._completion_sender_keepalive
                .as_ref()
                .is_some_and(WorkerCompletionSender::is_embedded_durability)
            {
                handle.embedded_worker_failed_after_cleanup();
            } else {
                handle.worker_failed_after_cleanup();
            }
        }
    }
}

const MAX_INFLIGHT_DURABILITY_OPS: usize = 2;

/// Single-owner submission and completion state used by the dedicated writer.
///
/// The ring thread is the only code that mutates this state. Each request maps
/// one SQE identity to one owned buffer, so a buffer cannot leave the worker
/// before its terminal CQE.
pub(crate) struct WorkerCore<B: WorkerBuffer> {
    groups: AHashMap<GroupId, GroupState>,
    group_order: VecDeque<GroupId>,
    completed_groups_scratch: Vec<GroupId>,
    writes: AHashMap<RequestId, OwnedWrite<B>>,
    ready_by_offset: AHashMap<u64, GroupId>,
    coalesced_sqes: AHashMap<RequestId, CoalescedDataSqe>,
    coalesced_sqe_pool: Vec<CoalescedDataSqe>,
    data_writev_max_iovecs: usize,
    durability_ops: [Option<OwnedDurabilityOp<B>>; MAX_INFLIGHT_DURABILITY_OPS],
    max_active_durability_ops: usize,
    link_frontier_sync: bool,
    linked_pair: Option<LinkedPair<B>>,
    max_inflight_groups: usize,
    allow_out_of_order_groups: bool,
    next_ticket: Option<u64>,
    next_file_offset: Option<u64>,
    next_group_id: u64,
    next_request_id: u64,
    next_buffer_id: u64,
    stage_cursor: usize,
    staged_sqes: usize,
    outstanding_sqes: usize,
    poison_ticket: Option<u64>,
    last_rebase_generation: Option<u64>,
    ready_write_count: usize,
}

impl<B: WorkerBuffer> WorkerCore<B> {
    pub(crate) fn new() -> Self {
        Self::with_ordering(false)
    }

    fn with_ordering(allow_out_of_order_groups: bool) -> Self {
        Self::with_limits(allow_out_of_order_groups, DEFAULT_INFLIGHT_GROUPS)
    }

    fn with_limits(allow_out_of_order_groups: bool, max_inflight_groups: usize) -> Self {
        assert!(
            (1..=MAX_INFLIGHT_GROUPS).contains(&max_inflight_groups),
            "WAL worker max_inflight_groups must be within 1..={MAX_INFLIGHT_GROUPS}"
        );
        Self {
            groups: AHashMap::new(),
            group_order: VecDeque::new(),
            completed_groups_scratch: Vec::new(),
            writes: AHashMap::new(),
            ready_by_offset: AHashMap::new(),
            coalesced_sqes: AHashMap::new(),
            coalesced_sqe_pool: Vec::new(),
            data_writev_max_iovecs: 1,
            durability_ops: std::array::from_fn(|_| None),
            max_active_durability_ops: 1,
            link_frontier_sync: false,
            linked_pair: None,
            max_inflight_groups,
            allow_out_of_order_groups,
            next_ticket: None,
            next_file_offset: None,
            next_group_id: 0,
            next_request_id: 0,
            next_buffer_id: 0,
            stage_cursor: 0,
            staged_sqes: 0,
            outstanding_sqes: 0,
            poison_ticket: None,
            last_rebase_generation: None,
            ready_write_count: 0,
        }
    }

    pub(crate) fn set_data_writev_max_iovecs(&mut self, max_iovecs: usize) {
        let next = max_iovecs.max(1);
        let prev = self.data_writev_max_iovecs;
        self.data_writev_max_iovecs = next;
        if next <= 1 {
            self.ready_by_offset.clear();
        } else if prev <= 1 && !self.groups.is_empty() {
            let group_ids: Vec<GroupId> = self.group_order.iter().copied().collect();
            for group_id in group_ids {
                self.index_group_next_ready(group_id);
            }
        }
    }

    fn index_group_next_ready(&mut self, group_id: GroupId) {
        if self.data_writev_max_iovecs <= 1 {
            return;
        }
        let Some(group) = self.groups.get(&group_id) else {
            return;
        };
        if self
            .poison_ticket
            .is_some_and(|poison| group.tickets.start >= poison)
        {
            return;
        }
        let group_len = (group.request_ids.end - group.request_ids.start) as usize;
        if group.next_ready_index >= group_len {
            return;
        }
        let rid = RequestId(group.request_ids.start + group.next_ready_index as u64);
        if let Some(write) = self.writes.get(&rid)
            && write.state == WriteState::Ready
        {
            self.ready_by_offset.insert(write.file_offset, group_id);
        }
    }

    fn advance_group_next_ready(
        &mut self,
        group_id: GroupId,
        old_offset: u64,
        new_next_ready_index: usize,
    ) {
        if self.data_writev_max_iovecs > 1 {
            self.ready_by_offset.remove(&old_offset);
        }
        self.groups
            .get_mut(&group_id)
            .expect("selected group exists")
            .next_ready_index = new_next_ready_index;
        if self.data_writev_max_iovecs > 1 {
            self.index_group_next_ready(group_id);
        }
    }

    fn take_coalesced_sqe(&mut self) -> CoalescedDataSqe {
        if let Some(mut coalesced) = self.coalesced_sqe_pool.pop() {
            coalesced.members.clear();
            coalesced.iovecs.clear();
            coalesced.total_write_len = 0;
            if coalesced.members.capacity() < self.data_writev_max_iovecs {
                coalesced
                    .members
                    .reserve(self.data_writev_max_iovecs - coalesced.members.len());
            }
            if coalesced.iovecs.capacity() < self.data_writev_max_iovecs {
                coalesced
                    .iovecs
                    .reserve(self.data_writev_max_iovecs - coalesced.iovecs.len());
            }
            coalesced
        } else {
            CoalescedDataSqe {
                members: Vec::with_capacity(self.data_writev_max_iovecs),
                iovecs: Vec::with_capacity(self.data_writev_max_iovecs),
                total_write_len: 0,
            }
        }
    }

    fn recycle_coalesced_sqe(&mut self, mut coalesced: CoalescedDataSqe) {
        coalesced.members.clear();
        coalesced.iovecs.clear();
        coalesced.total_write_len = 0;
        if self.coalesced_sqe_pool.len() < MAX_OUTSTANDING_SQES {
            self.coalesced_sqe_pool.push(coalesced);
        }
    }

    #[cfg(feature = "bench")]
    fn data_sqe_buffer_count(&self, request_id: RequestId) -> usize {
        self.coalesced_sqes
            .get(&request_id)
            .map_or(1, |coalesced| coalesced.members.len())
    }

    #[cfg(feature = "bench")]
    fn data_sqe_expected_write_len(&self, request_id: RequestId) -> Option<usize> {
        if !self.coalesced_sqes.is_empty()
            && let Some(coalesced) = self.coalesced_sqes.get(&request_id)
        {
            Some(coalesced.total_write_len)
        } else {
            self.writes.get(&request_id).map(|write| write.write_len)
        }
    }

    fn enqueue(&mut self, group: WriteGroup<B>) -> Result<GroupId, WorkerError> {
        if self
            .poison_ticket
            .is_some_and(|poison| group.tickets.start >= poison)
        {
            return Err(WorkerError::Poisoned);
        }
        if self.groups.len() >= self.max_inflight_groups {
            return Err(WorkerError::TooManyGroups);
        }

        let file_start = group.allocation_range.start;
        if self.allow_out_of_order_groups {
            // V8's benchmark-only mode submits uniquely admitted ticket ranges
            // at their preassigned offsets. Gaps are allowed, but live groups
            // must never overlap in either logical or physical space.
            if self.groups.values().any(|existing| {
                group.tickets.start < existing.tickets.end
                    && existing.tickets.start < group.tickets.end
            }) {
                return Err(WorkerError::DuplicateGroup);
            }
            if self.groups.values().any(|existing| {
                file_start < existing.file_range.end
                    && existing.file_range.start < group.allocation_range.end
            }) {
                return Err(WorkerError::InvalidWriteRange);
            }
        } else {
            if let Some(next_ticket) = self.next_ticket
                && group.tickets.start != next_ticket
            {
                return Err(WorkerError::TicketHole);
            }
            if self
                .next_file_offset
                .is_some_and(|next_file_offset| file_start != next_file_offset)
            {
                return Err(WorkerError::InvalidWriteRange);
            }
        }
        let file_end = group.allocation_range.end;

        let group_id = GroupId(self.next_group_id);
        let next_group_id = self
            .next_group_id
            .checked_add(1)
            .ok_or(WorkerError::CounterOverflow)?;

        let request_count =
            u64::try_from(group.writes.len()).map_err(|_| WorkerError::CounterOverflow)?;
        let next_request_id = self
            .next_request_id
            .checked_add(request_count)
            .ok_or(WorkerError::CounterOverflow)?;
        let next_buffer_id = self
            .next_buffer_id
            .checked_add(request_count)
            .ok_or(WorkerError::CounterOverflow)?;
        let request_ids_start = self.next_request_id;
        #[cfg(feature = "bench")]
        let submit_requested_at = group.submit_requested_at;
        #[cfg(feature = "bench")]
        let worker_queue_enqueued_at = group.worker_queue_enqueued_at;
        #[cfg(feature = "bench")]
        let worker_accepted_at = group.worker_accepted_at;
        for write in group.writes.into_iter() {
            let request_id = RequestId(self.next_request_id);
            self.next_request_id += 1;
            let buffer_id = BufferId(self.next_buffer_id);
            self.next_buffer_id += 1;
            self.writes.insert(
                request_id,
                OwnedWrite {
                    group_id,
                    buffer_id,
                    buffer: Some(write.buffer),
                    file_offset: write.file_offset,
                    write_len: write.write_len,
                    state: WriteState::Ready,
                    #[cfg(feature = "bench")]
                    ticket_timeline: write.ticket_timeline,
                },
            );
            self.ready_write_count += 1;
        }

        self.next_group_id = next_group_id;
        self.next_request_id = next_request_id;
        self.next_buffer_id = next_buffer_id;
        self.next_ticket = Some(self.next_ticket.map_or(group.tickets.end, |next_ticket| {
            if self.allow_out_of_order_groups {
                next_ticket.max(group.tickets.end)
            } else {
                group.tickets.end
            }
        }));
        self.next_file_offset = Some(self.next_file_offset.map_or(file_end, |next_file_offset| {
            if self.allow_out_of_order_groups {
                next_file_offset.max(file_end)
            } else {
                file_end
            }
        }));
        self.group_order.push_back(group_id);
        let request_ids = request_ids_start..next_request_id;
        self.groups.insert(
            group_id,
            GroupState {
                tickets: group.tickets,
                file_range: group.allocation_range,
                write_bytes: group.write_bytes,
                remaining_writes: usize::try_from(request_count)
                    .expect("request count came from a usize"),
                request_ids,
                next_ready_index: 0,
                error: None,
                #[cfg(feature = "bench")]
                completion_timeline: None,
                #[cfg(feature = "bench")]
                submit_requested_at,
                #[cfg(feature = "bench")]
                worker_queue_enqueued_at,
                #[cfg(feature = "bench")]
                worker_accepted_at,
            },
        );
        self.index_group_next_ready(group_id);
        self.assert_invariants();

        #[cfg(feature = "bench")]
        cpu::count(|w| w.groups_enqueued += 1);
        Ok(group_id)
    }

    #[cfg(feature = "bench")]
    fn sample_completion_timeline(&mut self, group_id: GroupId, sample_every: u64) {
        if sample_every == 0 {
            return;
        }

        let (request_ids, submit_requested_at, worker_queue_enqueued_at, worker_accepted_at) = {
            let group = self.groups.get(&group_id).expect("assigned group exists");
            (
                group.request_ids.clone(),
                group.submit_requested_at,
                group.worker_queue_enqueued_at,
                group.worker_accepted_at,
            )
        };
        let ticket_sample = request_ids.clone().find_map(|request_id| {
            self.writes
                .get(&RequestId(request_id))
                .and_then(|write| write.ticket_timeline.map(|seed| (request_id, seed)))
        });
        let Some((request_id, ticket_seed)) = ticket_sample else {
            // This trace is sampled by WAL ticket, not worker request ID. A
            // request-ID fallback could emit a group with no sampled ticket
            // or frame-ready timestamp and would make the V7/V8 timelines
            // incomparable.
            return;
        };
        let group = self
            .groups
            .get_mut(&group_id)
            .expect("assigned group exists");
        group.completion_timeline = Some(GroupCompletionTimeline {
            request_id,
            sampled_ticket: Some(ticket_seed.ticket),
            frame_ready_at: Some(ticket_seed.frame_ready_at),
            frame_ready_monotonic_ns: ticket_seed.frame_ready_monotonic_ns,
            submit_requested_at,
            worker_queue_enqueued_at,
            worker_accepted_at,
            sqe_submitted_at: None,
            sqe_submitted_monotonic_ns: None,
            cqe_observed_at: None,
            cqe_observed_monotonic_ns: None,
        });
    }

    /// Stage SQEs across groups in round-robin order without waiting for any
    /// group's completions, appending directly into `staged`.
    fn stage_data_writes_into(
        &mut self,
        available: usize,
        staged: &mut Vec<StagedSqe>,
    ) -> Result<(), WorkerError> {
        let mut coalesce_state = WritevCoalesceState::default();
        self.stage_data_writes_into_with_coalescing(
            available,
            staged,
            DataWritevCoalescePolicy::default(),
            &mut coalesce_state,
            false,
            false,
            None,
            #[cfg(feature = "bench")]
            &mut |_| {},
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_data_writes_into_with_coalescing(
        &mut self,
        available: usize,
        staged: &mut Vec<StagedSqe>,
        coalesce_policy: DataWritevCoalescePolicy,
        coalesce_state: &mut WritevCoalesceState,
        has_admitted_not_ready: bool,
        stopping: bool,
        now_override: Option<Instant>,
        #[cfg(feature = "bench")] on_coalesce_event: &mut dyn FnMut(DataWritevCoalesceEvent),
    ) -> Result<(), WorkerError> {
        let free_slots = MAX_OUTSTANDING_SQES
            .checked_sub(self.staged_sqes + self.outstanding_sqes)
            .ok_or(WorkerError::TooManySqes)?;
        let limit = available.min(free_slots);
        let mut count = 0;
        let coalesce_active = coalesce_policy.is_enabled() && self.data_writev_max_iovecs > 1;
        if !coalesce_active || self.ready_write_count == 0 {
            clear_writev_coalesce_state_as_flush_or_stop(
                coalesce_state,
                now_override,
                #[cfg(feature = "bench")]
                on_coalesce_event,
            );
        }

        while count < limit && !self.group_order.is_empty() {
            if coalesce_active {
                let ready = self.ready_write_count;
                if ready == 0 {
                    clear_writev_coalesce_state_as_flush_or_stop(
                        coalesce_state,
                        now_override,
                        #[cfg(feature = "bench")]
                        on_coalesce_event,
                    );
                    break;
                }
                let effective_inflight = self.inflight_data_sqe_count() + count;
                #[cfg(feature = "bench")]
                let emit_release =
                    |state: &mut WritevCoalesceState,
                     reason: DataWritevCoalesceReleaseReason,
                     now_opt: Option<Instant>,
                     cb: &mut dyn FnMut(DataWritevCoalesceEvent)| {
                        if let Some(started_at) = state.started_at.take() {
                            let now = now_opt.unwrap_or_else(Instant::now);
                            let wait_ns =
                                now.saturating_duration_since(started_at).as_nanos() as u64;
                            cb(DataWritevCoalesceEvent::Released { reason, wait_ns });
                        }
                        state.deadline = None;
                    };
                if stopping || self.poison_ticket.is_some() {
                    if coalesce_state.deadline.is_some() {
                        #[cfg(feature = "bench")]
                        emit_release(
                            coalesce_state,
                            DataWritevCoalesceReleaseReason::FlushOrStop,
                            now_override,
                            on_coalesce_event,
                        );
                        #[cfg(not(feature = "bench"))]
                        coalesce_state.clear();
                    }
                } else if effective_inflight == 0 {
                    if coalesce_state.deadline.is_some() {
                        #[cfg(feature = "bench")]
                        emit_release(
                            coalesce_state,
                            DataWritevCoalesceReleaseReason::InflightZero,
                            now_override,
                            on_coalesce_event,
                        );
                        #[cfg(not(feature = "bench"))]
                        coalesce_state.clear();
                    }
                } else if ready >= coalesce_policy.target_frames {
                    if coalesce_state.deadline.is_some() {
                        #[cfg(feature = "bench")]
                        emit_release(
                            coalesce_state,
                            DataWritevCoalesceReleaseReason::TargetMet,
                            now_override,
                            on_coalesce_event,
                        );
                        #[cfg(not(feature = "bench"))]
                        coalesce_state.clear();
                    }
                } else if !has_admitted_not_ready {
                    if coalesce_state.deadline.is_some() {
                        #[cfg(feature = "bench")]
                        emit_release(
                            coalesce_state,
                            DataWritevCoalesceReleaseReason::NoAdmittedPending,
                            now_override,
                            on_coalesce_event,
                        );
                        #[cfg(not(feature = "bench"))]
                        coalesce_state.clear();
                    }
                } else {
                    #[cfg(feature = "bench")]
                    on_coalesce_event(DataWritevCoalesceEvent::DecisionEligible);
                    let now = now_override.unwrap_or_else(Instant::now);
                    if let Some(deadline) = coalesce_state.deadline {
                        if now >= deadline {
                            #[cfg(feature = "bench")]
                            emit_release(
                                coalesce_state,
                                DataWritevCoalesceReleaseReason::DeadlineExpired,
                                Some(now),
                                on_coalesce_event,
                            );
                            #[cfg(not(feature = "bench"))]
                            coalesce_state.clear();
                        } else {
                            // Keep existing deadline (never reset on new arrivals).
                            break;
                        }
                    } else {
                        coalesce_state.deadline = Some(now + coalesce_policy.max_wait);
                        #[cfg(feature = "bench")]
                        {
                            coalesce_state.started_at = Some(now);
                            on_coalesce_event(DataWritevCoalesceEvent::DeferredStart);
                        }
                        break;
                    }
                }
            }

            let group_count = self.group_order.len();
            let start = self.stage_cursor % group_count;
            let mut selected = None;

            for step in 0..group_count {
                let index = (start + step) % group_count;
                let group_id = self.group_order[index];
                let group = self.groups.get(&group_id).expect("ordered group exists");
                if self
                    .poison_ticket
                    .is_some_and(|poison| group.tickets.start >= poison)
                {
                    continue;
                }
                if let Some((request_offset, request_id)) = group
                    .request_ids
                    .clone()
                    .enumerate()
                    .skip(group.next_ready_index)
                    .map(|(request_offset, request_id)| (request_offset, RequestId(request_id)))
                    .find(|(_, request_id)| {
                        self.writes
                            .get(request_id)
                            .is_some_and(|write| write.state == WriteState::Ready)
                    })
                {
                    selected = Some((index, group_id, request_id, request_offset + 1));
                    break;
                }
            }

            let Some((index, group_id, request_id, next_ready_index)) = selected else {
                break;
            };
            #[cfg(feature = "bench")]
            let ready_frames_before = self.ready_write_count;
            #[cfg(feature = "bench")]
            let data_sqe_inflight = self.inflight_data_sqe_count();
            let (lead_buffer_id, lead_buffer_ptr, lead_file_offset, lead_write_len) = {
                let write = self
                    .writes
                    .get_mut(&request_id)
                    .expect("selected write exists");
                let buffer = write.buffer.as_ref().expect("ready write owns buffer");
                write.state = WriteState::Staged;
                self.ready_write_count -= 1;
                (
                    write.buffer_id,
                    buffer.as_ptr(),
                    write.file_offset,
                    write.write_len,
                )
            };
            self.advance_group_next_ready(group_id, lead_file_offset, next_ready_index);

            let mut total_write_len = lead_write_len;
            let mut last_group_id = group_id;
            #[cfg(feature = "bench")]
            let writev_diag_stop_info: (usize, usize, DataSqeStopReason);
            let (iovecs_ptr, iovecs_len) = if self.data_writev_max_iovecs > 1 {
                let mut coalesced: Option<CoalescedDataSqe> = None;
                let mut cur_end = lead_file_offset.saturating_add(lead_write_len as u64);

                #[allow(clippy::too_many_arguments)]
                fn take_contiguous_from_group<B: WorkerBuffer>(
                    core: &mut WorkerCore<B>,
                    gid: GroupId,
                    lead_request_id: RequestId,
                    lead_buffer_ptr: *const u8,
                    lead_write_len: usize,
                    coalesced: &mut Option<CoalescedDataSqe>,
                    total_write_len: &mut usize,
                    cur_end: &mut u64,
                ) {
                    while coalesced.as_ref().map_or(1, |c| c.members.len())
                        < core.data_writev_max_iovecs
                    {
                        let candidate = {
                            let group = core.groups.get(&gid).expect("group exists");
                            let group_len =
                                (group.request_ids.end - group.request_ids.start) as usize;
                            if group.next_ready_index >= group_len {
                                None
                            } else {
                                let rid = RequestId(
                                    group.request_ids.start + group.next_ready_index as u64,
                                );
                                core.writes.get(&rid).and_then(|w| {
                                    (w.state == WriteState::Ready
                                        && w.file_offset == *cur_end
                                        && (*total_write_len)
                                            .checked_add(w.write_len)
                                            .is_some_and(|n| n <= i32::MAX as usize))
                                    .then_some((rid, w.write_len, group.next_ready_index + 1))
                                })
                            }
                        };
                        let Some((rid, wlen, next_idx)) = candidate else {
                            break;
                        };
                        let buf_ptr = {
                            let write = core.writes.get_mut(&rid).expect("candidate write exists");
                            let buf_ptr = write
                                .buffer
                                .as_ref()
                                .expect("ready write owns buffer")
                                .as_ptr();
                            write.state = WriteState::Staged;
                            core.ready_write_count -= 1;
                            buf_ptr
                        };
                        core.advance_group_next_ready(gid, *cur_end, next_idx);
                        let sqe = coalesced.get_or_insert_with(|| {
                            let mut sqe = core.take_coalesced_sqe();
                            sqe.members.push(lead_request_id);
                            sqe.iovecs.push(libc::iovec {
                                iov_base: lead_buffer_ptr.cast::<libc::c_void>().cast_mut(),
                                iov_len: lead_write_len,
                            });
                            sqe
                        });
                        sqe.members.push(rid);
                        sqe.iovecs.push(libc::iovec {
                            iov_base: buf_ptr.cast::<libc::c_void>().cast_mut(),
                            iov_len: wlen,
                        });
                        *total_write_len += wlen;
                        *cur_end = cur_end.saturating_add(wlen as u64);
                    }
                }

                take_contiguous_from_group(
                    self,
                    group_id,
                    request_id,
                    lead_buffer_ptr,
                    lead_write_len,
                    &mut coalesced,
                    &mut total_write_len,
                    &mut cur_end,
                );
                while coalesced.as_ref().map_or(1, |c| c.members.len())
                    < self.data_writev_max_iovecs
                {
                    let Some(gid) = self.ready_by_offset.get(&cur_end).copied() else {
                        break;
                    };
                    let group = self.groups.get(&gid).expect("indexed group exists");
                    let group_len = (group.request_ids.end - group.request_ids.start) as usize;
                    if self
                        .poison_ticket
                        .is_some_and(|poison| group.tickets.start >= poison)
                        || group.next_ready_index >= group_len
                    {
                        break;
                    }
                    let rid = RequestId(group.request_ids.start + group.next_ready_index as u64);
                    let matches = self.writes.get(&rid).is_some_and(|w| {
                        w.state == WriteState::Ready
                            && w.file_offset == cur_end
                            && total_write_len
                                .checked_add(w.write_len)
                                .is_some_and(|n| n <= i32::MAX as usize)
                    });
                    if !matches {
                        break;
                    }
                    last_group_id = gid;
                    take_contiguous_from_group(
                        self,
                        gid,
                        request_id,
                        lead_buffer_ptr,
                        lead_write_len,
                        &mut coalesced,
                        &mut total_write_len,
                        &mut cur_end,
                    );
                }

                #[cfg(feature = "bench")]
                {
                    let frames_in_sqe = coalesced.as_ref().map_or(1, |c| c.members.len());
                    let (contiguous_ready_frames, stop_reason) = if frames_in_sqe
                        >= self.data_writev_max_iovecs
                    {
                        const MAX_EXTRA_SCAN: usize = 256;
                        let mut extra = 0usize;
                        let mut scan_end = cur_end;
                        let mut scan_gid = last_group_id;
                        let mut scan_idx =
                            self.groups.get(&scan_gid).map_or(0, |g| g.next_ready_index);
                        while extra < MAX_EXTRA_SCAN {
                            let next_in_group = self.groups.get(&scan_gid).and_then(|g| {
                                if self.poison_ticket.is_some_and(|p| g.tickets.start >= p) {
                                    return None;
                                }
                                let glen = (g.request_ids.end - g.request_ids.start) as usize;
                                if scan_idx >= glen {
                                    return None;
                                }
                                let rid = RequestId(g.request_ids.start + scan_idx as u64);
                                self.writes.get(&rid).and_then(|w| {
                                    (w.state == WriteState::Ready && w.file_offset == scan_end)
                                        .then_some(w.write_len)
                                })
                            });
                            if let Some(wlen) = next_in_group {
                                scan_end = scan_end.saturating_add(wlen as u64);
                                scan_idx += 1;
                                extra += 1;
                                continue;
                            }
                            let Some(next_gid) = self.ready_by_offset.get(&scan_end).copied()
                            else {
                                break;
                            };
                            if next_gid == scan_gid {
                                break;
                            }
                            let next_group =
                                self.groups.get(&next_gid).expect("indexed group exists");
                            if self
                                .poison_ticket
                                .is_some_and(|p| next_group.tickets.start >= p)
                            {
                                break;
                            }
                            scan_gid = next_gid;
                            scan_idx = next_group.next_ready_index;
                            let glen = (next_group.request_ids.end - next_group.request_ids.start)
                                as usize;
                            if scan_idx >= glen {
                                break;
                            }
                            let rid = RequestId(next_group.request_ids.start + scan_idx as u64);
                            let Some(wlen) = self.writes.get(&rid).and_then(|w| {
                                (w.state == WriteState::Ready && w.file_offset == scan_end)
                                    .then_some(w.write_len)
                            }) else {
                                break;
                            };
                            scan_end = scan_end.saturating_add(wlen as u64);
                            scan_idx += 1;
                            extra += 1;
                        }
                        (frames_in_sqe + extra, DataSqeStopReason::MaxIovecs)
                    } else if self.ready_write_count == 0 {
                        (frames_in_sqe, DataSqeStopReason::QueueEmpty)
                    } else {
                        let group_reason = self.groups.get(&last_group_id).and_then(|g| {
                            let glen = (g.request_ids.end - g.request_ids.start) as usize;
                            if g.next_ready_index >= glen {
                                return None;
                            }
                            if self.poison_ticket.is_some_and(|p| g.tickets.start >= p) {
                                return Some(DataSqeStopReason::Poisoned);
                            }
                            let rid = RequestId(g.request_ids.start + g.next_ready_index as u64);
                            self.writes.get(&rid).and_then(|w| {
                                if w.state != WriteState::Ready {
                                    return None;
                                }
                                if w.file_offset != cur_end {
                                    Some(DataSqeStopReason::OffsetGap)
                                } else if total_write_len
                                    .checked_add(w.write_len)
                                    .is_none_or(|n| n > i32::MAX as usize)
                                {
                                    Some(DataSqeStopReason::MaxBytes)
                                } else {
                                    Some(DataSqeStopReason::OffsetGap)
                                }
                            })
                        });
                        let reason = if let Some(r) = group_reason {
                            r
                        } else if let Some(&next_gid) = self.ready_by_offset.get(&cur_end) {
                            let g = self.groups.get(&next_gid).expect("indexed group exists");
                            if self.poison_ticket.is_some_and(|p| g.tickets.start >= p) {
                                DataSqeStopReason::Poisoned
                            } else {
                                let rid =
                                    RequestId(g.request_ids.start + g.next_ready_index as u64);
                                if self.writes.get(&rid).is_some_and(|w| {
                                    w.state == WriteState::Ready
                                        && w.file_offset == cur_end
                                        && total_write_len
                                            .checked_add(w.write_len)
                                            .is_none_or(|n| n > i32::MAX as usize)
                                }) {
                                    DataSqeStopReason::MaxBytes
                                } else {
                                    DataSqeStopReason::OffsetGap
                                }
                            }
                        } else if let Some(poison) = self.poison_ticket
                            && self.group_order.iter().any(|gid| {
                                self.groups.get(gid).is_some_and(|g| {
                                    g.tickets.start >= poison && g.file_range.start == cur_end
                                })
                            })
                        {
                            DataSqeStopReason::Poisoned
                        } else {
                            DataSqeStopReason::OffsetGap
                        };
                        (frames_in_sqe, reason)
                    };
                    writev_diag_stop_info = (frames_in_sqe, contiguous_ready_frames, stop_reason);
                }

                if let Some(mut coalesced) = coalesced {
                    coalesced.total_write_len = total_write_len;
                    let ptr = coalesced.iovecs.as_ptr();
                    let len = coalesced.iovecs.len() as u32;
                    self.coalesced_sqes.insert(request_id, coalesced);
                    (Some(ptr), len)
                } else {
                    (None, 0)
                }
            } else {
                #[cfg(feature = "bench")]
                {
                    writev_diag_stop_info = (1, 1, DataSqeStopReason::WritevDisabled);
                }
                (None, 0)
            };

            #[cfg(feature = "bench")]
            let writev_diag = {
                let (frames_in_sqe, contiguous_ready_frames, stop_reason) = writev_diag_stop_info;
                DataSqeStageDiagnostics {
                    frames_in_sqe,
                    ready_frames_before,
                    contiguous_ready_frames,
                    stop_reason,
                    data_sqe_inflight,
                }
            };
            let submission = WriteSubmission {
                request_id,
                group_id,
                buffer_id: lead_buffer_id,
                buffer_ptr: lead_buffer_ptr,
                file_offset: lead_file_offset,
                write_len: total_write_len,
                iovecs_ptr,
                iovecs_len,
                #[cfg(feature = "bench")]
                writev_diag,
            };
            self.staged_sqes += 1;
            let last_group_index = if last_group_id == group_id {
                index
            } else if self.group_order[(index + 1) % group_count] == last_group_id {
                (index + 1) % group_count
            } else {
                self.group_order
                    .iter()
                    .position(|&id| id == last_group_id)
                    .unwrap_or(index)
            };
            self.stage_cursor = (last_group_index + 1) % group_count;
            staged.push(StagedSqe::Data(submission));
            count += 1;
        }

        Ok(())
    }

    #[cfg(test)]
    fn stage_writes(&mut self, available: usize) -> Result<Vec<WriteSubmission>, WorkerError> {
        let mut staged = Vec::new();
        self.stage_data_writes_into(available, &mut staged)?;
        self.assert_invariants();
        Ok(staged
            .into_iter()
            .map(|item| match item {
                StagedSqe::Data(submission) => submission,
                StagedSqe::Durability(_) => {
                    unreachable!("stage_data_writes_into only produces Data submissions")
                }
            })
            .collect())
    }

    fn enable_linked_frontier(&mut self) {
        // Two physical slots still represent a single logical cycle.
        self.link_frontier_sync = true;
        self.set_max_active_durability_ops(2);
    }

    fn check_linked_prefix(&self, staged: &VecDeque<WorkerSqeTag>, submitted: usize) -> Result<()> {
        if let Some(pair) = &self.linked_pair
            && submitted > 0
        {
            // A later submit would lose the kernel ordering dependency. Leave both tags
            // untouched for the worker's ambiguous-submit shutdown path.
            ensure!(
                staged[submitted - 1] != WorkerSqeTag::frontier_write(pair.token),
                "partial WAL submission split a linked durability pair"
            );
        }
        Ok(())
    }

    fn active_durability_op_count(&self) -> usize {
        self.durability_ops.iter().filter(|op| op.is_some()).count()
    }

    pub(crate) fn set_max_active_durability_ops(&mut self, max: usize) {
        self.max_active_durability_ops = max.clamp(1, MAX_INFLIGHT_DURABILITY_OPS);
    }

    fn can_accept_durability_op(&self) -> bool {
        if self.link_frontier_sync {
            return !self.has_active_durability_op();
        }
        self.active_durability_op_count() < self.max_active_durability_ops
    }

    fn insert_durability_op(&mut self, op: OwnedDurabilityOp<B>) -> Result<(), WorkerError> {
        if self.active_durability_op_count() >= self.max_active_durability_ops {
            return Err(WorkerError::DurabilityOpAlreadyActive);
        }
        if self
            .durability_ops
            .iter()
            .flatten()
            .any(|existing| existing.kind == op.kind && existing.token == op.token)
        {
            return Err(WorkerError::InvalidSqeTag);
        }
        let slot = self
            .durability_ops
            .iter_mut()
            .find(|slot| slot.is_none())
            .ok_or(WorkerError::DurabilityOpAlreadyActive)?;
        *slot = Some(op);
        Ok(())
    }

    fn find_durability_op_mut(
        &mut self,
        kind: WorkerSqeKind,
        token: u64,
    ) -> Option<&mut OwnedDurabilityOp<B>> {
        self.durability_ops
            .iter_mut()
            .flatten()
            .find(|op| op.kind == kind && op.token == token)
    }

    fn take_durability_op(
        &mut self,
        kind: WorkerSqeKind,
        token: u64,
    ) -> Option<OwnedDurabilityOp<B>> {
        for slot in &mut self.durability_ops {
            if slot
                .as_ref()
                .is_some_and(|op| op.kind == kind && op.token == token)
            {
                return slot.take();
            }
        }
        None
    }

    /// Enqueue a FRONTIER write for the current durability cycle.
    ///
    /// Precondition: the caller must only enqueue a `FrontierWrite` after all
    /// DATA writes covered by this frontier have already completed (their CQEs
    /// have been observed). Under this RFC 033 invariant, prioritizing the
    /// `Ready` durability SQE ahead of newer DATA writes prevents starvation
    /// without ever advancing durability before its covered DATA.
    #[allow(dead_code)]
    fn enqueue_durability_frontier_write(
        &mut self,
        token: u64,
        file_offset: u64,
        buffer: B,
    ) -> Result<(), WorkerError> {
        if token > SQE_TOKEN_MASK {
            return Err(WorkerError::InvalidSqeTag);
        }
        let write_len = buffer.len();
        if write_len != DIRECT_IO_ALIGNMENT
            || write_len > buffer.cap()
            || !file_offset.is_multiple_of(DIRECT_IO_ALIGNMENT as u64)
        {
            return Err(WorkerError::InvalidWriteRange);
        }
        self.insert_durability_op(OwnedDurabilityOp {
            kind: WorkerSqeKind::FrontierWrite,
            token,
            buffer: Some(buffer),
            file_offset,
            write_len,
            state: WriteState::Ready,
        })?;
        self.assert_invariants();
        Ok(())
    }

    /// Enqueue a `DATASYNC` fsync for the current durability cycle.
    ///
    /// Except for the adjacent physical tail of an IO_LINK pair, only enqueue `Fsync` after the
    /// corresponding `FrontierWrite` CQE has already completed. Under this
    /// RFC 033 invariant, prioritizing the `Ready` `Fsync` SQE ahead of newer
    /// DATA writes prevents starvation without ever syncing ahead of covered
    /// DATA or FRONTIER writes.
    #[allow(dead_code)]
    pub(crate) fn enqueue_durability_fsync(&mut self, token: u64) -> Result<(), WorkerError> {
        if token > SQE_TOKEN_MASK {
            return Err(WorkerError::InvalidSqeTag);
        }
        self.insert_durability_op(OwnedDurabilityOp {
            kind: WorkerSqeKind::Fsync,
            token,
            buffer: None,
            file_offset: 0,
            write_len: 0,
            state: WriteState::Ready,
        })?;
        self.assert_invariants();
        Ok(())
    }

    pub(crate) fn apply_durability_next_op(
        &mut self,
        next: DurabilityNextOp<B>,
    ) -> Result<(), WorkerError> {
        match next {
            DurabilityNextOp::None => Ok(()),
            DurabilityNextOp::EnqueueFrontierWrite {
                token,
                file_offset,
                buffer,
            } => self.enqueue_durability_frontier_write(token, file_offset, buffer),
            DurabilityNextOp::EnqueueFsync { token } => self.enqueue_durability_fsync(token),
        }
    }

    /// Stage up to `available` SQEs into `staged`, prioritizing any `Ready`
    /// durability operation ahead of DATA writes so heavy DATA traffic cannot
    /// starve FRONTIER or Fsync progress.
    ///
    /// Safety/ordering relies on the caller precondition that `FrontierWrite`
    /// is only enqueued after its covered DATA CQEs have completed, and `Fsync`
    /// is only enqueued after its `FrontierWrite` CQE has completed.
    pub(crate) fn stage_sqes_into(
        &mut self,
        available: usize,
        staged: &mut Vec<StagedSqe>,
    ) -> Result<(), WorkerError> {
        let mut coalesce_state = WritevCoalesceState::default();
        self.stage_sqes_into_with_coalescing(
            available,
            staged,
            DataWritevCoalescePolicy::default(),
            &mut coalesce_state,
            false,
            false,
            None,
            #[cfg(feature = "bench")]
            &mut |_| {},
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_sqes_into_with_coalescing(
        &mut self,
        available: usize,
        staged: &mut Vec<StagedSqe>,
        coalesce_policy: DataWritevCoalescePolicy,
        coalesce_state: &mut WritevCoalesceState,
        has_admitted_not_ready: bool,
        stopping: bool,
        now_override: Option<Instant>,
        #[cfg(feature = "bench")] on_coalesce_event: &mut dyn FnMut(DataWritevCoalesceEvent),
    ) -> Result<(), WorkerError> {
        staged.clear();
        if !coalesce_policy.is_enabled()
            || self.data_writev_max_iovecs <= 1
            || self.ready_write_count == 0
        {
            clear_writev_coalesce_state_as_flush_or_stop(
                coalesce_state,
                now_override,
                #[cfg(feature = "bench")]
                on_coalesce_event,
            );
        }
        let free_slots = MAX_OUTSTANDING_SQES
            .checked_sub(self.staged_sqes + self.outstanding_sqes)
            .ok_or(WorkerError::TooManySqes)?;
        let limit = available.min(free_slots);
        if limit == 0 {
            return Ok(());
        }
        // Link only a whole pair. A single remaining SQ slot uses the original two-step protocol.
        if self.link_frontier_sync
            && limit >= 2
            && let [Some(head), None] = &self.durability_ops
            && head.kind == WorkerSqeKind::FrontierWrite
            && head.state == WriteState::Ready
        {
            let token = head.token;
            self.enqueue_durability_fsync(token)?;
            self.linked_pair = Some(LinkedPair { token, first: None });
        }
        for op in self.durability_ops.iter_mut().flatten() {
            if staged.len() >= limit {
                break;
            }
            if op.state == WriteState::Ready {
                let buffer_ptr = op
                    .buffer
                    .as_ref()
                    .map_or(std::ptr::null(), |buffer| buffer.as_ptr());
                op.state = WriteState::Staged;
                self.staged_sqes += 1;
                staged.push(StagedSqe::Durability(DurabilitySqeSubmission {
                    kind: op.kind,
                    token: op.token,
                    buffer_ptr,
                    file_offset: op.file_offset,
                    write_len: op.write_len,
                }));
            }
        }
        let remaining = limit.saturating_sub(staged.len());
        if remaining > 0 {
            self.stage_data_writes_into_with_coalescing(
                remaining,
                staged,
                coalesce_policy,
                coalesce_state,
                has_admitted_not_ready,
                stopping,
                now_override,
                #[cfg(feature = "bench")]
                on_coalesce_event,
            )?;
        }
        self.assert_invariants();
        Ok(())
    }

    #[cfg(test)]
    fn stage_sqes(&mut self, available: usize) -> Result<Vec<StagedSqe>, WorkerError> {
        let mut staged = Vec::new();
        self.stage_sqes_into(available, &mut staged)?;
        Ok(staged)
    }

    pub(crate) fn mark_tag_submitted(&mut self, tag: WorkerSqeTag) -> Result<(), WorkerError> {
        match tag.kind {
            WorkerSqeKind::Data => self.mark_submitted(RequestId(tag.token)),
            WorkerSqeKind::FrontierWrite | WorkerSqeKind::Fsync => {
                let op = self
                    .find_durability_op_mut(tag.kind, tag.token)
                    .ok_or(WorkerError::UnknownDurabilityOp)?;
                if op.state != WriteState::Staged {
                    return Err(WorkerError::RequestNotStaged);
                }
                op.state = WriteState::Submitted;
                self.staged_sqes -= 1;
                self.outstanding_sqes += 1;
                self.assert_invariants();
                Ok(())
            }
        }
    }

    fn complete_durability_op(
        &mut self,
        tag: WorkerSqeTag,
        result: i32,
    ) -> Result<CompletedDurabilityOp<B>, WorkerError> {
        {
            let Some(op) = self
                .durability_ops
                .iter()
                .flatten()
                .find(|op| op.kind == tag.kind && op.token == tag.token)
            else {
                return Err(WorkerError::UnknownDurabilityOp);
            };
            if !matches!(op.state, WriteState::Submitted | WriteState::Ambiguous) {
                return Err(WorkerError::RequestNotOutstanding);
            }
        }
        let mut op = self
            .take_durability_op(tag.kind, tag.token)
            .expect("validated durability op exists");
        self.outstanding_sqes -= 1;
        op.state = WriteState::Completed;
        self.assert_invariants();
        let durability_kind = match op.kind {
            WorkerSqeKind::FrontierWrite => DurabilitySqeKind::FrontierWrite,
            WorkerSqeKind::Fsync => DurabilitySqeKind::Fsync,
            WorkerSqeKind::Data => unreachable!("durability_op cannot hold Data kind"),
        };
        #[cfg(feature = "chaos-testing")]
        let result = if durability_kind == DurabilitySqeKind::Fsync {
            (|| {
                crate::chaos::failpoint::fail_point!("wal.v8.worker.fsync_cqe_eio", |_| {
                    -libc::EIO
                });
                result
            })()
        } else {
            result
        };
        Ok(CompletedDurabilityOp {
            kind: durability_kind,
            token: op.token,
            result,
            write_len: op.write_len,
            buffer: op.buffer.take(),
        })
    }

    fn mark_submitted(&mut self, request_id: RequestId) -> Result<(), WorkerError> {
        if !self.coalesced_sqes.is_empty()
            && let Some(coalesced) = self.coalesced_sqes.get(&request_id)
        {
            for &member_id in &coalesced.members {
                let write = self
                    .writes
                    .get(&member_id)
                    .ok_or(WorkerError::UnknownRequest)?;
                if write.state != WriteState::Staged {
                    return Err(WorkerError::RequestNotStaged);
                }
            }
            for &member_id in &coalesced.members {
                let write = self
                    .writes
                    .get_mut(&member_id)
                    .expect("validated member write exists");
                #[cfg(feature = "bench")]
                let group_id = write.group_id;
                write.state = WriteState::Submitted;
                #[cfg(feature = "bench")]
                if let Some(timeline) = self
                    .groups
                    .get_mut(&group_id)
                    .and_then(|group| group.completion_timeline.as_mut())
                    && timeline.request_id == member_id.0
                {
                    timeline.sqe_submitted_at = Some(Instant::now());
                    timeline.sqe_submitted_monotonic_ns = monotonic_now_ns();
                }
            }
            self.staged_sqes -= 1;
            self.outstanding_sqes += 1;
            self.assert_invariants();
            return Ok(());
        }

        let write = self
            .writes
            .get_mut(&request_id)
            .ok_or(WorkerError::UnknownRequest)?;
        if write.state != WriteState::Staged {
            return Err(WorkerError::RequestNotStaged);
        }

        #[cfg(feature = "bench")]
        let group_id = write.group_id;
        write.state = WriteState::Submitted;
        self.staged_sqes -= 1;
        self.outstanding_sqes += 1;
        #[cfg(feature = "bench")]
        if let Some(timeline) = self
            .groups
            .get_mut(&group_id)
            .and_then(|group| group.completion_timeline.as_mut())
            && timeline.request_id == request_id.0
        {
            timeline.sqe_submitted_at = Some(Instant::now());
            timeline.sqe_submitted_monotonic_ns = monotonic_now_ns();
        }
        self.assert_invariants();

        Ok(())
    }

    pub(crate) fn mark_staged_tags_ambiguous(
        &mut self,
        tags: &[WorkerSqeTag],
    ) -> Result<Vec<WorkerEvent<B>>, WorkerError> {
        let mut data_requests = Vec::with_capacity(tags.len());
        for &tag in tags {
            match tag.kind {
                WorkerSqeKind::Data => data_requests.push(RequestId(tag.token)),
                WorkerSqeKind::FrontierWrite | WorkerSqeKind::Fsync => {
                    let op = self
                        .find_durability_op_mut(tag.kind, tag.token)
                        .ok_or(WorkerError::UnknownDurabilityOp)?;
                    if op.state != WriteState::Staged {
                        return Err(WorkerError::RequestNotStaged);
                    }
                    op.state = WriteState::Ambiguous;
                    self.staged_sqes -= 1;
                    self.outstanding_sqes += 1;
                }
            }
        }
        let events = self.mark_ambiguous(&data_requests)?;
        self.assert_invariants();
        Ok(events)
    }

    /// Conservatively mark SQEs as potentially kernel-owned after an
    /// ambiguous submit result. Their buffers stay owned until CQEs arrive or
    /// the worker's unresolved state is intentionally leaked on drop.
    fn mark_ambiguous(
        &mut self,
        request_ids: &[RequestId],
    ) -> Result<Vec<WorkerEvent<B>>, WorkerError> {
        let mut failed_starts = Vec::with_capacity(request_ids.len());
        for request_id in request_ids {
            if !self.coalesced_sqes.is_empty()
                && let Some(coalesced) = self.coalesced_sqes.get(request_id)
            {
                for &member_id in &coalesced.members {
                    let write = self
                        .writes
                        .get(&member_id)
                        .ok_or(WorkerError::UnknownRequest)?;
                    if write.state != WriteState::Staged {
                        return Err(WorkerError::RequestNotStaged);
                    }
                }
                for &member_id in &coalesced.members {
                    let write = self
                        .writes
                        .get_mut(&member_id)
                        .expect("validated member write exists");
                    write.state = WriteState::Ambiguous;
                    let group = self
                        .groups
                        .get(&write.group_id)
                        .expect("write's group exists");
                    failed_starts.push(group.tickets.start);
                }
                self.staged_sqes -= 1;
                self.outstanding_sqes += 1;
                continue;
            }
            let write = self
                .writes
                .get_mut(request_id)
                .ok_or(WorkerError::UnknownRequest)?;
            if write.state != WriteState::Staged {
                return Err(WorkerError::RequestNotStaged);
            }
            write.state = WriteState::Ambiguous;
            self.staged_sqes -= 1;
            self.outstanding_sqes += 1;
            let group = self
                .groups
                .get(&write.group_id)
                .expect("write's group exists");
            failed_starts.push(group.tickets.start);
        }
        if let Some(first_ambiguous_ticket) = failed_starts.into_iter().min() {
            self.poison_at(first_ambiguous_ticket);
        }
        let mut events = self.cancel_poisoned_ready_writes();
        events.extend(self.finish_completed_groups());
        self.assert_invariants();

        Ok(events)
    }

    #[cfg(test)]
    fn complete_write(
        &mut self,
        request_id: RequestId,
        cqe_result: i32,
    ) -> Result<Vec<WorkerEvent<B>>, WorkerError> {
        let mut events = Vec::new();
        self.complete_write_into(request_id, cqe_result, &mut events)?;
        Ok(events)
    }

    fn complete_write_into(
        &mut self,
        request_id: RequestId,
        cqe_result: i32,
        events: &mut Vec<WorkerEvent<B>>,
    ) -> Result<(), WorkerError> {
        events.clear();
        if !self.coalesced_sqes.is_empty()
            && let Some(coalesced) = self.coalesced_sqes.remove(&request_id)
        {
            for &member_id in &coalesced.members {
                let state = self
                    .writes
                    .get(&member_id)
                    .map(|write| write.state)
                    .ok_or(WorkerError::UnknownRequest)?;
                if !matches!(state, WriteState::Submitted | WriteState::Ambiguous) {
                    self.coalesced_sqes.insert(request_id, coalesced);
                    return Err(WorkerError::RequestNotOutstanding);
                }
            }
            self.outstanding_sqes -= 1;
            let is_full_write = cqe_result >= 0 && cqe_result as usize == coalesced.total_write_len;
            let reason = if is_full_write {
                None
            } else if cqe_result < 0 {
                Some(format!("io_uring writev failed with result {cqe_result}"))
            } else {
                Some(format!(
                    "short io_uring writev: expected {}, got {cqe_result}",
                    coalesced.total_write_len
                ))
            };
            events.reserve(coalesced.members.len());
            let mut min_failed_ticket: Option<u64> = None;
            for &member_id in &coalesced.members {
                let (group_id, retired_buffer) = {
                    let write = self
                        .writes
                        .get_mut(&member_id)
                        .expect("validated member write exists");
                    #[cfg(feature = "bench")]
                    let group_id = write.group_id;
                    #[cfg(feature = "bench")]
                    if let Some(timeline) = self
                        .groups
                        .get_mut(&group_id)
                        .and_then(|group| group.completion_timeline.as_mut())
                        && timeline.request_id == member_id.0
                    {
                        timeline.cqe_observed_at = Some(Instant::now());
                        timeline.cqe_observed_monotonic_ns = monotonic_now_ns();
                    }
                    write.state = if is_full_write {
                        WriteState::Completed
                    } else {
                        WriteState::Failed
                    };
                    (
                        write.group_id,
                        write.buffer.take().expect("outstanding write owns buffer"),
                    )
                };
                events.push(WorkerEvent::BufferRetired(retired_buffer));
                let group = self
                    .groups
                    .get_mut(&group_id)
                    .expect("write's group exists");
                if let Some(reason) = reason.as_ref() {
                    if group.error.is_none() {
                        group.error = Some(reason.clone());
                    }
                    min_failed_ticket = Some(
                        min_failed_ticket
                            .map_or(group.tickets.start, |t| t.min(group.tickets.start)),
                    );
                }
                group.remaining_writes = group
                    .remaining_writes
                    .checked_sub(1)
                    .expect("outstanding write contributes to group count");
            }
            if let Some(failed_ticket) = min_failed_ticket {
                self.poison_at(failed_ticket);
            }
            self.recycle_coalesced_sqe(coalesced);
            self.cancel_poisoned_ready_writes_into(events);
            self.finish_completed_groups_into(events);
            self.assert_invariants();
            return Ok(());
        }

        let (group_id, write_len, state) = self
            .writes
            .get(&request_id)
            .map(|write| (write.group_id, write.write_len, write.state))
            .ok_or(WorkerError::UnknownRequest)?;
        if !matches!(state, WriteState::Submitted | WriteState::Ambiguous) {
            return Err(WorkerError::RequestNotOutstanding);
        }

        #[cfg(feature = "bench")]
        if let Some(timeline) = self
            .groups
            .get_mut(&group_id)
            .and_then(|group| group.completion_timeline.as_mut())
            && timeline.request_id == request_id.0
        {
            timeline.cqe_observed_at = Some(Instant::now());
            timeline.cqe_observed_monotonic_ns = monotonic_now_ns();
        }

        self.outstanding_sqes -= 1;
        let is_full_write = cqe_result >= 0 && cqe_result as usize == write_len;
        let retired_buffer = {
            let write = self
                .writes
                .get_mut(&request_id)
                .expect("validated write exists");
            write.state = if is_full_write {
                WriteState::Completed
            } else {
                WriteState::Failed
            };
            write.buffer.take().expect("outstanding write owns buffer")
        };

        if !is_full_write {
            let reason = if cqe_result < 0 {
                format!("io_uring write failed with result {cqe_result}")
            } else {
                format!("short io_uring write: expected {write_len}, got {cqe_result}")
            };
            self.groups
                .get_mut(&group_id)
                .expect("write's group exists")
                .error = Some(reason);
            let failed_ticket = self
                .groups
                .get(&group_id)
                .expect("write's group exists")
                .tickets
                .start;
            self.poison_at(failed_ticket);
        }

        events.push(WorkerEvent::BufferRetired(retired_buffer));
        let group = self
            .groups
            .get_mut(&group_id)
            .expect("write's group exists");
        group.remaining_writes = group
            .remaining_writes
            .checked_sub(1)
            .expect("outstanding write contributes to group count");
        self.cancel_poisoned_ready_writes_into(events);
        self.finish_completed_groups_into(events);
        self.assert_invariants();

        Ok(())
    }

    fn cancel_poisoned_ready_writes(&mut self) -> Vec<WorkerEvent<B>> {
        let mut events = Vec::new();
        self.cancel_poisoned_ready_writes_into(&mut events);
        events
    }

    fn cancel_poisoned_ready_writes_into(&mut self, events: &mut Vec<WorkerEvent<B>>) {
        let Some(poison_ticket) = self.poison_ticket else {
            return;
        };

        let poisoned_groups = self
            .group_order
            .iter()
            .copied()
            .filter(|group_id| {
                self.groups
                    .get(group_id)
                    .is_some_and(|group| group.tickets.start >= poison_ticket)
            })
            .collect::<Vec<_>>();

        for group_id in poisoned_groups {
            let request_ids = self
                .groups
                .get(&group_id)
                .expect("ordered group exists")
                .request_ids
                .clone();
            self.groups
                .get_mut(&group_id)
                .expect("ordered group exists")
                .error
                .get_or_insert_with(|| format!("WAL poisoned at ticket {poison_ticket}"));
            let mut cancelled_writes = 0;

            for request_id in request_ids.map(RequestId) {
                let write = self
                    .writes
                    .get_mut(&request_id)
                    .expect("group write exists");
                if write.state == WriteState::Ready {
                    write.state = WriteState::Cancelled;
                    self.ready_write_count -= 1;
                    if self.data_writev_max_iovecs > 1 {
                        self.ready_by_offset.remove(&write.file_offset);
                    }
                    events.push(WorkerEvent::BufferRetired(
                        write.buffer.take().expect("ready write owns buffer"),
                    ));
                    cancelled_writes += 1;
                }
            }
            let group = self
                .groups
                .get_mut(&group_id)
                .expect("ordered group exists");
            group.remaining_writes = group
                .remaining_writes
                .checked_sub(cancelled_writes)
                .expect("cancelled writes contribute to group count");
        }
    }

    fn finish_completed_groups(&mut self) -> Vec<WorkerEvent<B>> {
        let mut events = Vec::new();
        self.finish_completed_groups_into(&mut events);
        events
    }

    fn finish_completed_groups_into(&mut self, events: &mut Vec<WorkerEvent<B>>) {
        let mut completed = std::mem::take(&mut self.completed_groups_scratch);
        completed.clear();
        let groups = &self.groups;
        self.group_order.retain(|group_id| {
            if groups
                .get(group_id)
                .is_some_and(|group| group.remaining_writes == 0)
            {
                completed.push(*group_id);
                false
            } else {
                true
            }
        });
        events.reserve(completed.len());

        for group_id in completed.drain(..) {
            let group = self
                .groups
                .remove(&group_id)
                .expect("completed group exists");
            debug_assert!(!self.ready_by_offset.values().any(|&gid| gid == group_id));
            let write_count = group.request_ids.end - group.request_ids.start;
            let write_bytes = group.write_bytes;
            for request_id in group.request_ids.clone().map(RequestId) {
                let write = self.writes.remove(&request_id);
                debug_assert!(write.is_some_and(|write| write.state.is_terminal()));
            }
            let poison_blocks_group = self
                .poison_ticket
                .is_some_and(|poison| group.tickets.start >= poison);
            let error = if poison_blocks_group {
                group.error.or_else(|| {
                    self.poison_ticket
                        .map(|ticket| format!("WAL poisoned at ticket {ticket}"))
                })
            } else {
                group.error
            };
            #[cfg(feature = "bench")]
            if error.is_none()
                && let Some(timeline) = group.completion_timeline
            {
                events.push(WorkerEvent::CompletionTimeline(Box::new(
                    WalWorkerGroupCompletionTimeline {
                        group_id: group_id.0,
                        ticket_start: group.tickets.start,
                        ticket_end: group.tickets.end,
                        worker_tid: current_kernel_tid(),
                        request_start: group.request_ids.start,
                        request_end: group.request_ids.end,
                        request_id: timeline.request_id,
                        sampled_ticket: timeline.sampled_ticket,
                        frame_ready_at: timeline.frame_ready_at,
                        frame_ready_monotonic_ns: timeline.frame_ready_monotonic_ns,
                        submit_requested_at: timeline.submit_requested_at,
                        worker_queue_enqueued_at: timeline.worker_queue_enqueued_at,
                        worker_accepted_at: timeline.worker_accepted_at,
                        sqe_submitted_at: timeline.sqe_submitted_at,
                        sqe_submitted_monotonic_ns: timeline.sqe_submitted_monotonic_ns,
                        cqe_observed_at: timeline.cqe_observed_at,
                        cqe_observed_monotonic_ns: timeline.cqe_observed_monotonic_ns,
                        group_finished_at: Some(Instant::now()),
                        group_finished_monotonic_ns: monotonic_now_ns(),
                        result_send_started_at: None,
                        reaper_recv_at: None,
                        data_complete_published_at: None,
                        data_complete_published_monotonic_ns: None,
                        data_complete_prefix_end_before: None,
                        data_complete_prefix_end_after: None,
                        hol_blocker_ticket: None,
                        publication_phases: None,
                    },
                )));
            }
            events.push(WorkerEvent::GroupFinished(GroupWriteResult {
                group_id: group_id.0,
                tickets: group.tickets,
                write_count,
                write_bytes,
                error,
            }));
        }

        self.stage_cursor = if self.group_order.is_empty() {
            0
        } else {
            self.stage_cursor % self.group_order.len()
        };
        self.completed_groups_scratch = completed;
    }

    pub(crate) fn close(&mut self) -> Result<Vec<WorkerEvent<B>>, WorkerError> {
        if self
            .writes
            .values()
            .any(|write| write.state.may_be_kernel_owned())
            || self
                .durability_ops
                .iter()
                .flatten()
                .any(|op| op.state.may_be_kernel_owned())
        {
            return Err(WorkerError::RequestNotOutstanding);
        }

        let mut cancelled_by_group = AHashMap::<GroupId, usize>::new();
        for write in self.writes.values_mut() {
            if write.state == WriteState::Ready {
                write.state = WriteState::Cancelled;
                write.buffer.take();
                *cancelled_by_group.entry(write.group_id).or_default() += 1;
            }
        }
        self.ready_by_offset.clear();
        self.ready_write_count = 0;
        for (group_id, cancelled_writes) in cancelled_by_group {
            let group = self
                .groups
                .get_mut(&group_id)
                .expect("cancelled write's group exists");
            group.remaining_writes = group
                .remaining_writes
                .checked_sub(cancelled_writes)
                .expect("cancelled writes contribute to group count");
        }
        let mut events = self.finish_completed_groups();
        for slot in &mut self.durability_ops {
            if let Some(op) = slot.take() {
                debug_assert_eq!(op.state, WriteState::Ready);
                let kind = match op.kind {
                    WorkerSqeKind::FrontierWrite => DurabilitySqeKind::FrontierWrite,
                    WorkerSqeKind::Fsync => DurabilitySqeKind::Fsync,
                    WorkerSqeKind::Data => unreachable!("durability_ops cannot hold Data kind"),
                };
                if let Some(buffer) = op.buffer {
                    events.push(WorkerEvent::BufferRetired(buffer));
                }
                events.push(WorkerEvent::DurabilityCancelled {
                    kind,
                    token: op.token,
                });
            }
        }
        self.assert_invariants();

        Ok(events)
    }

    fn has_ready_writes(&self) -> bool {
        self.writes
            .values()
            .any(|write| write.state == WriteState::Ready)
    }

    fn has_active_durability_op(&self) -> bool {
        self.durability_ops.iter().any(|op| op.is_some())
    }

    fn has_ready_durability_op(&self) -> bool {
        self.durability_ops
            .iter()
            .flatten()
            .any(|op| op.state == WriteState::Ready)
    }

    fn group_count(&self) -> usize {
        self.groups.len()
    }

    fn available_group_slots(&self) -> usize {
        self.max_inflight_groups.saturating_sub(self.groups.len())
    }

    fn can_receive_command(&self, stopping: bool) -> bool {
        !stopping && self.group_count() < self.max_inflight_groups
    }

    #[cfg(feature = "chaos-testing")]
    fn lowest_group_ticket(&self) -> Option<u64> {
        self.groups.values().map(|group| group.tickets.start).min()
    }

    #[cfg(feature = "chaos-testing")]
    fn request_ticket_start(&self, request_id: RequestId) -> Option<u64> {
        let write = self.writes.get(&request_id)?;

        self.groups
            .get(&write.group_id)
            .map(|group| group.tickets.start)
    }

    fn outstanding_sqe_count(&self) -> usize {
        self.outstanding_sqes
    }

    fn inflight_data_sqe_count(&self) -> usize {
        let active_durability_sqes = self
            .durability_ops
            .iter()
            .flatten()
            .filter(|op| matches!(op.state, WriteState::Submitted | WriteState::Ambiguous))
            .count();
        self.outstanding_sqes.saturating_sub(active_durability_sqes)
    }

    fn inflight_group_count(&self) -> usize {
        self.groups
            .values()
            .filter(|group| {
                group.request_ids.clone().map(RequestId).any(|request_id| {
                    self.writes.get(&request_id).is_some_and(|write| {
                        matches!(write.state, WriteState::Submitted | WriteState::Ambiguous)
                    })
                })
            })
            .count()
    }

    pub(crate) fn is_idle(&self) -> bool {
        self.groups.is_empty()
            && !self.has_active_durability_op()
            && self.staged_sqes == 0
            && self.outstanding_sqes == 0
    }

    fn failed_group_results(&self, reason: &str) -> Vec<GroupWriteResult> {
        self.group_order
            .iter()
            .filter_map(|group_id| {
                self.groups.get(group_id).map(|group| GroupWriteResult {
                    group_id: group_id.0,
                    tickets: group.tickets.clone(),
                    write_count: group.request_ids.end - group.request_ids.start,
                    write_bytes: group.write_bytes,
                    error: Some(reason.to_owned()),
                })
            })
            .collect()
    }

    fn poison_at(&mut self, ticket: u64) {
        self.poison_ticket = Some(
            self.poison_ticket
                .map_or(ticket, |current| current.min(ticket)),
        );
    }

    fn validate_rebase(&self, cursor: WorkerRebaseCursor) -> Result<(), WorkerError> {
        if self.poison_ticket.is_some() {
            return Err(WorkerError::Poisoned);
        }
        if !self.is_idle()
            || !self.group_order.is_empty()
            || !self.writes.is_empty()
            || self.stage_cursor != 0
        {
            return Err(WorkerError::NotQuiescent);
        }
        if cursor.generation == 0
            || self
                .last_rebase_generation
                .is_some_and(|last| cursor.generation <= last)
        {
            return Err(WorkerError::StaleRebaseGeneration);
        }
        if self
            .next_ticket
            .is_some_and(|current| cursor.next_ticket < current)
        {
            return Err(WorkerError::InvalidRebaseCursor);
        }
        if let Some(next_offset) = cursor.next_file_offset
            && (!next_offset.is_multiple_of(DIRECT_IO_ALIGNMENT as u64)
                || next_offset > MAX_WAL_FILE_SIZE)
        {
            return Err(WorkerError::InvalidRebaseCursor);
        }
        match (self.next_file_offset, cursor.next_file_offset) {
            (Some(_), None) => {
                return Err(WorkerError::InvalidRebaseCursor);
            }
            (Some(current), Some(next)) if next < current => {
                return Err(WorkerError::InvalidRebaseCursor);
            }
            _ => {}
        }
        Ok(())
    }

    fn apply_rebase_unchecked(&mut self, cursor: WorkerRebaseCursor) {
        self.next_ticket = Some(cursor.next_ticket);
        self.next_file_offset = cursor.next_file_offset;
        self.last_rebase_generation = Some(cursor.generation);
    }

    fn rebase(&mut self, cursor: WorkerRebaseCursor) -> Result<(), WorkerError> {
        self.validate_rebase(cursor)?;
        self.apply_rebase_unchecked(cursor);
        Ok(())
    }

    fn assert_invariants(&self) {
        #[cfg(debug_assertions)]
        {
            debug_assert!(self.groups.len() <= self.max_inflight_groups);
            debug_assert_eq!(self.group_order.len(), self.groups.len());
            debug_assert!(self.active_durability_op_count() <= self.max_active_durability_ops);
            debug_assert!(self.staged_sqes + self.outstanding_sqes <= MAX_OUTSTANDING_SQES);
            debug_assert!(self.stage_cursor < self.group_order.len().max(1));
            debug_assert_eq!(
                self.ready_write_count,
                self.writes
                    .values()
                    .filter(|w| w.state == WriteState::Ready)
                    .count()
            );

            if self.allow_out_of_order_groups {
                for (index, first_id) in self.group_order.iter().enumerate() {
                    let first = self.groups.get(first_id).expect("ordered group exists");
                    for second_id in self.group_order.iter().skip(index + 1) {
                        let second = self.groups.get(second_id).expect("ordered group exists");
                        debug_assert!(
                            first.tickets.end <= second.tickets.start
                                || second.tickets.end <= first.tickets.start
                        );
                        debug_assert!(
                            first.file_range.end <= second.file_range.start
                                || second.file_range.end <= first.file_range.start
                        );
                    }
                }
            } else {
                for (first_id, second_id) in
                    self.group_order.iter().zip(self.group_order.iter().skip(1))
                {
                    let first = self.groups.get(first_id).expect("ordered group exists");
                    let second = self.groups.get(second_id).expect("ordered group exists");
                    debug_assert!(first.tickets.end <= second.tickets.start);
                    debug_assert!(first.file_range.end <= second.file_range.start);
                }
            }

            if self.data_writev_max_iovecs <= 1 {
                debug_assert!(self.ready_by_offset.is_empty());
            } else {
                for (&offset, &gid) in &self.ready_by_offset {
                    let group = self.groups.get(&gid).expect("ready_by_offset group exists");
                    debug_assert!(
                        !self
                            .poison_ticket
                            .is_some_and(|poison| group.tickets.start >= poison)
                    );
                    let group_len = (group.request_ids.end - group.request_ids.start) as usize;
                    debug_assert!(group.next_ready_index < group_len);
                    let rid = RequestId(group.request_ids.start + group.next_ready_index as u64);
                    let write = self.writes.get(&rid).expect("ready_by_offset write exists");
                    debug_assert_eq!(write.state, WriteState::Ready);
                    debug_assert_eq!(write.file_offset, offset);
                }
                for (&gid, group) in &self.groups {
                    if self
                        .poison_ticket
                        .is_some_and(|poison| group.tickets.start >= poison)
                    {
                        continue;
                    }
                    let group_len = (group.request_ids.end - group.request_ids.start) as usize;
                    if group.next_ready_index < group_len {
                        let rid =
                            RequestId(group.request_ids.start + group.next_ready_index as u64);
                        if let Some(write) = self.writes.get(&rid)
                            && write.state == WriteState::Ready
                        {
                            debug_assert_eq!(
                                self.ready_by_offset.get(&write.file_offset).copied(),
                                Some(gid)
                            );
                        }
                    }
                }
            }
        }
    }
}

impl<B: WorkerBuffer> Drop for WorkerCore<B> {
    fn drop(&mut self) {
        for (lead_id, coalesced) in self.coalesced_sqes.drain() {
            if self
                .writes
                .get(&lead_id)
                .is_some_and(|write| write.state.may_be_kernel_owned())
            {
                std::mem::forget(coalesced.iovecs);
            }
        }
        for write in self.writes.values_mut() {
            if write.state.may_be_kernel_owned()
                && let Some(buffer) = write.buffer.take()
            {
                // SAFETY: the submission result may be ambiguous, so the
                // kernel may still be reading this allocation. Leaking it is
                // required to prevent DirectBuf::drop from freeing it early.
                std::mem::forget(buffer);
            }
        }
        for op in self.durability_ops.iter_mut().flatten() {
            if op.state.may_be_kernel_owned()
                && let Some(buffer) = op.buffer.take()
            {
                // SAFETY: same kernel-ownership protection for FRONTIER buffers.
                std::mem::forget(buffer);
            }
        }
    }
}

struct SlotState {
    next_group_id: u64,
    closed: bool,
}

pub(crate) struct GroupSlots {
    state: Mutex<SlotState>,
    active_groups: AtomicUsize,
    capacity_waiters: AtomicUsize,
    available: Condvar,
    limit: usize,
}

struct GroupSlotWaiterGuard<'a>(&'a AtomicUsize);

impl<'a> GroupSlotWaiterGuard<'a> {
    fn enter(waiters: &'a AtomicUsize) -> Self {
        waiters.fetch_add(1, Ordering::SeqCst);
        Self(waiters)
    }
}

impl Drop for GroupSlotWaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl GroupSlots {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(SlotState {
                next_group_id: 0,
                closed: false,
            }),
            active_groups: AtomicUsize::new(0),
            capacity_waiters: AtomicUsize::new(0),
            available: Condvar::new(),
            limit: DEFAULT_INFLIGHT_GROUPS,
        }
    }

    pub(crate) fn with_limit(limit: usize) -> Self {
        assert!(limit > 0, "WAL worker group-slot limit must be nonzero");
        assert!(
            limit <= MAX_INFLIGHT_GROUPS,
            "WAL worker group-slot limit exceeds its core bound"
        );
        Self {
            state: Mutex::new(SlotState {
                next_group_id: 0,
                closed: false,
            }),
            active_groups: AtomicUsize::new(0),
            capacity_waiters: AtomicUsize::new(0),
            available: Condvar::new(),
            limit,
        }
    }

    fn limit(&self) -> usize {
        self.limit
    }
}

pub(crate) struct GroupPermit {
    slots: Arc<GroupSlots>,
}

impl Drop for GroupPermit {
    fn drop(&mut self) {
        let prev = self.slots.active_groups.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(
            prev > 0,
            "WAL worker GroupPermit dropped with active_groups == 0"
        );
        if self.slots.capacity_waiters.load(Ordering::SeqCst) > 0 {
            let _state = self.slots.state.lock();
            self.slots.available.notify_one();
        }
    }
}

enum WorkerCommand<B = DirectBuf> {
    Group {
        id: GroupId,
        group: WriteGroup<B>,
        permit: GroupPermit,
    },
    Rebase {
        cursor: WorkerRebaseCursor,
        reply: Sender<std::result::Result<u64, String>>,
    },
    Wake,
    #[cfg(feature = "bench")]
    FlushDiagnostics(Sender<()>),
    Shutdown(Sender<Result<(), String>>),
}

/// Wakes the worker when a command arrives while it is waiting for a CQE.
/// Only the worker reads the eventfd; submitters share its write side.
struct WorkerWake {
    fd: OwnedFd,
    pending: AtomicBool,
    waiting_for_progress: AtomicBool,
}

impl WorkerWake {
    fn new() -> io::Result<Self> {
        // SAFETY: eventfd receives only integer arguments and returns a new descriptor or -1.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }

        // SAFETY: eventfd returned a fresh descriptor, now owned by this value.
        Ok(Self {
            // SAFETY: eventfd succeeded, so fd is a new descriptor transferred to this OwnedFd.
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
            pending: AtomicBool::new(false),
            waiting_for_progress: AtomicBool::new(false),
        })
    }

    /// Signal only when the worker is waiting for ring or command readiness.
    /// The worker publishes that state before checking the command queue, so a
    /// command either makes that check observe it or sees the published state
    /// and writes the eventfd before the worker polls.
    fn signal_if_waiting(&self) -> io::Result<bool> {
        if !self.waiting_for_progress.load(Ordering::SeqCst) {
            return Ok(false);
        }

        self.signal()
    }

    /// Set the wakeup only on the transition from no pending event to pending.
    /// Commands are enqueued before this method is called, so one eventfd write
    /// wakes the worker to drain every command accumulated behind it.
    fn signal(&self) -> io::Result<bool> {
        if self.pending.swap(true, Ordering::AcqRel) {
            return Ok(false);
        }

        let value = 1_u64;

        loop {
            // SAFETY: eventfd requires an eight-byte write; `value` remains
            // valid for the duration of this call.
            let written = unsafe {
                libc::write(
                    self.fd.as_raw_fd(),
                    (&value as *const u64).cast(),
                    std::mem::size_of::<u64>(),
                )
            };
            if written == std::mem::size_of::<u64>() as isize {
                return Ok(true);
            }
            if written >= 0 {
                self.pending.store(false, Ordering::Release);
                return Err(io::Error::other("short WAL worker wakeup write"));
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => return Ok(false),
                _ => {
                    self.pending.store(false, Ordering::Release);
                    return Err(error);
                }
            }
        }
    }

    fn drain(&self) -> io::Result<()> {
        let mut value = 0_u64;

        loop {
            // SAFETY: eventfd requires an eight-byte read into live storage.
            let read = unsafe {
                libc::read(
                    self.fd.as_raw_fd(),
                    (&mut value as *mut u64).cast(),
                    std::mem::size_of::<u64>(),
                )
            };
            if read == std::mem::size_of::<u64>() as isize {
                self.pending.store(false, Ordering::Release);
                return Ok(());
            }
            if read >= 0 {
                self.pending.store(false, Ordering::Release);
                return Err(io::Error::other("short WAL worker wakeup read"));
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => {
                    self.pending.store(false, Ordering::Release);
                    return Ok(());
                }
                _ => return Err(error),
            }
        }
    }
}

struct SharedWorkerThreadJoin {
    remaining_lanes: AtomicUsize,
    thread_id: thread::ThreadId,
    join: Mutex<Option<JoinHandle<Result<()>>>>,
}

enum WorkerThreadJoin {
    Dedicated(JoinHandle<Result<()>>),
    Shared(Arc<SharedWorkerThreadJoin>),
}

/// Configuration for one independent WAL lane hosted on a shared [`IoWorker`] thread.
pub(crate) struct SharedEmbeddedLaneSpec<B: WorkerBuffer> {
    pub(crate) wal_file: Arc<File>,
    pub(crate) buffer_pool: Arc<ArrayQueue<B>>,
    pub(crate) async_write_min_bytes: Option<usize>,
    pub(crate) allow_out_of_order_groups: bool,
    pub(crate) completion_handle: WalV8WorkerCompletionHandle,
    pub(crate) group_limit: usize,
    pub(crate) make_handler:
        Box<dyn FnOnce(Arc<WalSyncProgress>) -> Box<dyn DurabilityCqeHandler<B> + Send> + Send>,
}

/// A handle to one WAL lane's write worker (dedicated or shared). The worker
/// thread creates and owns its registered ring and retains the WAL file(s)
/// until all CQEs are reaped.
pub(crate) struct IoWorker<B: WorkerBuffer = DirectBuf> {
    commands: Sender<WorkerCommand<B>>,
    slots: Arc<GroupSlots>,
    wake: Arc<WorkerWake>,
    sync_progress: Arc<WalSyncProgress>,
    completions: Option<Receiver<GroupWriteResult>>,
    failure_events: Option<Sender<GroupWriteResult>>,
    join: Option<WorkerThreadJoin>,
    shutdown_sent: bool,
}

/// Cloneable submission handle for the worker. Completion ownership remains
/// with the WAL durability coordinator.
pub(crate) struct IoWorkerClient<B: WorkerBuffer> {
    commands: Sender<WorkerCommand<B>>,
    slots: Arc<GroupSlots>,
    wake: Arc<WorkerWake>,
    sync_progress: Arc<WalSyncProgress>,
    marker: PhantomData<fn() -> B>,
}

impl<B: WorkerBuffer> Clone for IoWorkerClient<B> {
    fn clone(&self) -> Self {
        Self {
            commands: self.commands.clone(),
            slots: Arc::clone(&self.slots),
            wake: Arc::clone(&self.wake),
            sync_progress: Arc::clone(&self.sync_progress),
            marker: PhantomData,
        }
    }
}

#[cfg(all(feature = "bench", target_os = "linux"))]
fn configure_bench_io_worker_affinity() -> Result<Option<(String, libc::cpu_set_t)>> {
    const IO_WORKER_CPU_ENV: &str = "TOYKV_BENCH_IO_WORKER_CPU";
    const IOWQ_AFFINITY_ENV: &str = "TOYKV_BENCH_IOWQ_AFFINITY";

    let worker_cpu = std::env::var(IO_WORKER_CPU_ENV).ok();
    let iowq_affinity = std::env::var(IOWQ_AFFINITY_ENV).ok();
    configure_bench_io_worker_affinity_from_values(worker_cpu.as_deref(), iowq_affinity.as_deref())
}

#[cfg(all(feature = "bench", target_os = "linux"))]
fn configure_bench_io_worker_affinity_from_values(
    worker_cpu: Option<&str>,
    iowq_affinity: Option<&str>,
) -> Result<Option<(String, libc::cpu_set_t)>> {
    const IO_WORKER_CPU_ENV: &str = "TOYKV_BENCH_IO_WORKER_CPU";

    if worker_cpu.is_none() && iowq_affinity.is_none() {
        return Ok(None);
    }

    // Capture the unrestricted thread affinity before pinning the WAL worker
    // so `io-wq` can still be registered against the original CPU mask.
    let inherited_mask = current_cpu_affinity()?;

    if let Some(worker_cpu_raw) = worker_cpu {
        let cpu = worker_cpu_raw
            .trim()
            .parse::<usize>()
            .with_context(|| format!("invalid CPU in {IO_WORKER_CPU_ENV}={worker_cpu_raw:?}"))?;
        ensure!(
            cpu < libc::CPU_SETSIZE as usize,
            "{IO_WORKER_CPU_ENV} contains a CPU ID outside cpu_set_t"
        );
        // SAFETY: `cpu` was bounds-checked against `CPU_SETSIZE` and `inherited_mask` is
        // initialized.
        let allowed = unsafe { libc::CPU_ISSET(cpu, &inherited_mask) };
        ensure!(
            allowed,
            "{IO_WORKER_CPU_ENV}={cpu} is outside the WAL worker's inherited affinity mask"
        );
        // SAFETY: `cpu_set_t` is an integer bitset, so zero is a valid empty mask.
        let mut worker_mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
        // SAFETY: `cpu` was bounds-checked against `CPU_SETSIZE` and `worker_mask` is writable.
        unsafe { libc::CPU_SET(cpu, &mut worker_mask) };
        // SAFETY: `worker_mask` is initialized and pid 0 targets the current WAL worker thread
        // only.
        let result = unsafe {
            libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &worker_mask)
        };
        ensure!(
            result == 0,
            "pin WAL worker to CPU {cpu}: {}",
            io::Error::last_os_error()
        );
        if std::env::var_os("TOYKV_BENCH_IOWQ_DEBUG").is_some() {
            eprintln!("benchmark WAL I/O worker pinned to CPU {cpu}");
        }
    }

    let resolved_iowq = match (worker_cpu, iowq_affinity) {
        (_, Some(value)) => Some(value.to_string()),
        (Some(_), None) => Some("all".to_string()),
        (None, None) => None,
    };

    Ok(resolved_iowq.map(|value| (value, inherited_mask)))
}

#[cfg(all(feature = "bench", target_os = "linux"))]
fn register_bench_iowq_affinity(
    ring: &io_uring::IoUring,
    value: &str,
    inherited_mask: &libc::cpu_set_t,
) -> Result<()> {
    const AFFINITY_ENV: &str = "TOYKV_BENCH_IOWQ_AFFINITY";

    let allowed_cpus = (0..libc::CPU_SETSIZE as usize)
        // SAFETY: each CPU index is bounded by CPU_SETSIZE and inherited_mask is initialized.
        .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, inherited_mask) })
        .collect::<Vec<_>>();
    ensure!(
        !allowed_cpus.is_empty(),
        "WAL worker has an empty inherited CPU affinity mask"
    );
    if std::env::var_os("TOYKV_BENCH_IOWQ_DEBUG").is_some() {
        eprintln!("benchmark WAL I/O worker inherited CPUs: {allowed_cpus:?}");
    }

    let mut requested_mask = *inherited_mask;
    match value {
        "all" => {}
        value if value.starts_with("cpu:") || value.starts_with("cpus:") => {
            let cpu_list = value
                .strip_prefix("cpu:")
                .or_else(|| value.strip_prefix("cpus:"))
                .context("missing CPU prefix in io_uring affinity mode")?;
            let mut cpus = cpu_list
                .split(',')
                .map(|cpu| {
                    cpu.parse::<usize>()
                        .with_context(|| format!("invalid CPU in {AFFINITY_ENV}={value:?}"))
                })
                .collect::<Result<Vec<_>>>()?;
            cpus.sort_unstable();
            ensure!(
                !cpus.is_empty(),
                "{AFFINITY_ENV} CPU list must not be empty"
            );
            ensure!(
                cpus.windows(2).all(|pair| pair[0] != pair[1]),
                "{AFFINITY_ENV} CPU list must not contain duplicates"
            );
            ensure!(
                cpus.iter().all(|cpu| *cpu < libc::CPU_SETSIZE as usize),
                "{AFFINITY_ENV} contains a CPU ID outside cpu_set_t"
            );
            ensure!(
                cpus.iter().all(|cpu| allowed_cpus.contains(cpu)),
                "{AFFINITY_ENV} contains CPUs outside the WAL worker's inherited affinity mask"
            );
            // SAFETY: cpu_set_t is an integer bitset, so zero is a valid empty mask.
            requested_mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
            for cpu in cpus {
                // SAFETY: every CPU was checked against CPU_SETSIZE and requested_mask is writable.
                unsafe { libc::CPU_SET(cpu, &mut requested_mask) };
            }
        }
        _ => bail!("{AFFINITY_ENV} must be 'all', 'cpu:<id>', or 'cpus:<id>,<id>'"),
    }

    ring.submitter()
        .register_iowq_aff(&requested_mask)
        .with_context(|| format!("register io_uring worker affinity {value:?}"))?;
    if std::env::var_os("TOYKV_BENCH_IOWQ_DEBUG").is_some() {
        let registered_cpus = (0..libc::CPU_SETSIZE as usize)
            // SAFETY: each CPU index is bounded by CPU_SETSIZE and requested_mask is initialized.
            .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &requested_mask) })
            .collect::<Vec<_>>();
        eprintln!("benchmark io-wq registered CPUs: {registered_cpus:?}");
    }
    Ok(())
}

#[cfg(all(feature = "bench", target_os = "linux"))]
fn current_cpu_affinity() -> Result<libc::cpu_set_t> {
    // SAFETY: `cpu_set_t` is an integer bitset, so zero is a valid empty mask.
    let mut current_mask = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    // SAFETY: the initialized mask is writable and pid 0 asks for this thread's affinity.
    let result = unsafe {
        libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut current_mask)
    };
    ensure!(
        result == 0,
        "read WAL worker CPU affinity: {}",
        io::Error::last_os_error()
    );
    let has_allowed_cpu = (0..libc::CPU_SETSIZE as usize).any(|cpu| {
        // SAFETY: cpu is bounded by CPU_SETSIZE and current_mask is initialized.
        unsafe { libc::CPU_ISSET(cpu, &current_mask) }
    });
    ensure!(has_allowed_cpu, "WAL worker has an empty CPU affinity mask");

    Ok(current_mask)
}

impl<B: WorkerBuffer> IoWorker<B> {
    pub(crate) fn spawn(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
    ) -> Result<Self> {
        Self::spawn_with_group_ordering(wal_file, buffer_pool, async_write_min_bytes, false)
    }

    pub(crate) fn spawn_out_of_order(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
    ) -> Result<Self> {
        Self::spawn_with_group_ordering(wal_file, buffer_pool, async_write_min_bytes, true)
    }

    pub(crate) fn spawn_with_group_limit(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        group_limit: usize,
    ) -> Result<Self> {
        Self::spawn_with_group_ordering_and_limit(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            Some(group_limit),
        )
    }

    fn spawn_with_group_ordering(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
    ) -> Result<Self> {
        Self::spawn_with_group_ordering_and_limit(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            None,
        )
    }

    fn spawn_with_group_ordering_and_limit(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        group_limit: Option<usize>,
    ) -> Result<Self> {
        let (completion_tx, completion_rx) = unbounded::<GroupWriteResult>();
        let failure_events = completion_tx.clone();
        Self::spawn_with_completion_sender(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            WorkerCompletionConfig {
                sender: WorkerCompletionSender::Relay(completion_tx),
                receiver: Some(completion_rx),
                failure_events: Some(failure_events),
                durability_handler: None,
                group_limit,
            },
        )
    }

    pub(crate) fn spawn_embedded_durability<F>(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        completion_handle: WalV8WorkerCompletionHandle,
        make_handler: F,
    ) -> Result<Self>
    where
        F: FnOnce(Arc<WalSyncProgress>) -> Box<dyn DurabilityCqeHandler<B> + Send>,
    {
        Self::spawn_embedded_durability_inner(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            completion_handle,
            make_handler,
            None,
        )
    }

    pub(crate) fn spawn_embedded_durability_with_group_limit<F>(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        completion_handle: WalV8WorkerCompletionHandle,
        make_handler: F,
        group_limit: usize,
    ) -> Result<Self>
    where
        F: FnOnce(Arc<WalSyncProgress>) -> Box<dyn DurabilityCqeHandler<B> + Send>,
    {
        Self::spawn_embedded_durability_inner(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            completion_handle,
            make_handler,
            Some(group_limit),
        )
    }

    fn spawn_embedded_durability_inner<F>(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        completion_handle: WalV8WorkerCompletionHandle,
        make_handler: F,
        group_limit: Option<usize>,
    ) -> Result<Self>
    where
        F: FnOnce(Arc<WalSyncProgress>) -> Box<dyn DurabilityCqeHandler<B> + Send>,
    {
        let sync_progress = Arc::new(WalSyncProgress::default());
        let handler = make_handler(Arc::clone(&sync_progress));
        Self::spawn_with_completion_sender_and_progress(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            sync_progress,
            WorkerCompletionConfig {
                sender: WorkerCompletionSender::EmbeddedDurability {
                    handle: completion_handle,
                },
                receiver: None,
                failure_events: None,
                durability_handler: Some(handler),
                group_limit,
            },
        )
    }

    pub(crate) fn spawn_cursor_direct_completions(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        completion_tx: Sender<DirectGroupWriteCompletion>,
        completion_handle: WalV8WorkerCompletionHandle,
    ) -> Result<Self> {
        Self::spawn_with_completion_sender(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            WorkerCompletionConfig {
                sender: WorkerCompletionSender::CursorDirect {
                    sender: completion_tx,
                    handle: completion_handle,
                },
                receiver: None,
                failure_events: None,
                durability_handler: None,
                group_limit: None,
            },
        )
    }

    pub(crate) fn spawn_cursor_direct_completions_with_group_limit(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        completion_tx: Sender<DirectGroupWriteCompletion>,
        completion_handle: WalV8WorkerCompletionHandle,
        group_limit: usize,
    ) -> Result<Self> {
        Self::spawn_with_completion_sender(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            WorkerCompletionConfig {
                sender: WorkerCompletionSender::CursorDirect {
                    sender: completion_tx,
                    handle: completion_handle,
                },
                receiver: None,
                failure_events: None,
                durability_handler: None,
                group_limit: Some(group_limit),
            },
        )
    }

    fn spawn_with_completion_sender(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        completion: WorkerCompletionConfig<B>,
    ) -> Result<Self> {
        Self::spawn_with_completion_sender_and_progress(
            wal_file,
            buffer_pool,
            async_write_min_bytes,
            allow_out_of_order_groups,
            Arc::new(WalSyncProgress::default()),
            completion,
        )
    }

    fn spawn_with_completion_sender_and_progress(
        wal_file: Arc<File>,
        buffer_pool: Arc<ArrayQueue<B>>,
        async_write_min_bytes: Option<usize>,
        allow_out_of_order_groups: bool,
        sync_progress: Arc<WalSyncProgress>,
        completion: WorkerCompletionConfig<B>,
    ) -> Result<Self> {
        let completion_sender = completion.sender;
        let completion_receiver = completion.receiver;
        let failure_events = completion.failure_events;
        let durability_handler = completion.durability_handler;
        let group_limit = completion.group_limit;

        let (command_tx, command_rx) = unbounded();
        let (startup_tx, startup_rx) = bounded::<Result<()>>(1);
        let slots = Arc::new(group_limit.map_or_else(GroupSlots::new, GroupSlots::with_limit));
        let worker_slots = Arc::clone(&slots);
        let worker_sync_progress = Arc::clone(&sync_progress);
        let worker_file = Arc::clone(&wal_file);
        let wake = Arc::new(WorkerWake::new().context("failed to create WAL worker wakeup")?);
        let worker_wake = Arc::clone(&wake);
        let failure_slots = Arc::clone(&slots);
        let worker_failure_handle = completion_sender.failure_handle();
        let join = thread::Builder::new()
            .name("wal-io-worker".to_owned())
            .spawn(move || {
                let completion_sender_keepalive = worker_failure_handle
                    .as_ref()
                    .map(|_| completion_sender.clone());
                let mut exit_guard = WorkerCompletionExitGuard::new(
                    failure_slots,
                    worker_failure_handle.clone(),
                    completion_sender_keepalive,
                );
                #[cfg(all(feature = "bench", target_os = "linux"))]
                let bench_io_affinity = match configure_bench_io_worker_affinity() {
                    Ok(affinity) => affinity,
                    Err(error) => {
                        let _ = startup_tx.send(Err(
                            error.context("failed to configure WAL I/O worker affinity")
                        ));
                        return Err(anyhow!("WAL I/O worker affinity configuration failed"));
                    }
                };

                // This thread creates, submits to, and reaps the ring. Let
                // completion task work run at kernel transitions instead of
                // interrupting userspace, and advertise the single issuer.
                // Keep the existing setup on kernels without these flags.
                let configured_ring = io_uring::IoUring::builder()
                    .setup_coop_taskrun()
                    .setup_single_issuer()
                    .build(RING_SIZE as u32);
                let configured_ring = match configured_ring {
                    Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                        io_uring::IoUring::new(RING_SIZE as u32)
                    }
                    result => result,
                };
                let mut ring = match configured_ring {
                    Ok(ring) => ring,
                    Err(error) => {
                        let _ = startup_tx
                            .send(Err(anyhow!(error).context("failed to create WAL io_uring")));
                        return Err(anyhow!("WAL io_uring initialization failed"));
                    }
                };
                #[cfg(all(feature = "bench", target_os = "linux"))]
                if let Some((iowq_affinity, inherited_mask)) = bench_io_affinity.as_ref()
                    && let Err(error) =
                        register_bench_iowq_affinity(&ring, iowq_affinity, inherited_mask)
                {
                    let _ = startup_tx
                        .send(Err(error.context("failed to set io_uring worker affinity")));
                    return Err(anyhow!(
                        "WAL io_uring worker affinity initialization failed"
                    ));
                }
                if let Err(error) = ring.submitter().register_files(&[worker_file.as_raw_fd()]) {
                    let _ = startup_tx.send(Err(
                        anyhow!(error).context("failed to register WAL file with io_uring")
                    ));
                    return Err(anyhow!("WAL io_uring file registration failed"));
                }
                if durability_handler.as_ref().is_some_and(|handler| {
                    handler.sqe_durability_mode() == WalSqeDurabilityMode::DirectDsync
                }) && let Err(error) = probe_io_uring_rwf_dsync(&worker_file)
                {
                    let _ = startup_tx.send(Err(error));
                    return Err(anyhow!("WAL io_uring RWF_DSYNC probe failed"));
                }
                startup_tx
                    .send(Ok(()))
                    .map_err(|_| anyhow!("WAL worker startup receiver was dropped"))?;

                let embedded_durability = completion_sender.is_embedded_durability();
                let result = run_worker(
                    &mut ring,
                    buffer_pool,
                    command_rx,
                    completion_sender,
                    worker_slots,
                    &worker_wake,
                    worker_sync_progress,
                    async_write_min_bytes,
                    allow_out_of_order_groups,
                    durability_handler,
                );
                match &result {
                    Ok(()) => exit_guard.complete(),
                    Err(_) => {
                        if let Some(handle) = &worker_failure_handle {
                            if embedded_durability {
                                handle.embedded_worker_failed_after_cleanup();
                            } else {
                                handle.worker_failed_after_cleanup();
                            }
                            exit_guard.failure_reported();
                        }
                    }
                }
                result
            })
            .context("failed to spawn WAL I/O worker")?;

        match startup_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                commands: command_tx,
                slots,
                wake,
                sync_progress,
                completions: completion_receiver,
                failure_events,
                join: Some(WorkerThreadJoin::Dedicated(join)),
                shutdown_sent: false,
            }),
            Ok(Err(error)) => {
                let _ = join.join();
                Err(error).context("failed to start WAL I/O worker")
            }
            Err(receive_error) => match join.join() {
                Ok(Err(worker_error)) => Err(worker_error)
                    .context("WAL worker exited before reporting its startup result"),
                Err(_) => Err(anyhow!(
                    "WAL worker panicked before reporting its startup result: {receive_error}"
                )),
                Ok(Ok(())) => Err(anyhow!(
                    "WAL worker exited before reporting its startup result: {receive_error}"
                )),
            },
        }
    }

    /// Spawn one shared `io_uring` worker thread multiplexing multiple embedded-durability lanes.
    pub(crate) fn spawn_shared_embedded_durability_group(
        specs: Vec<SharedEmbeddedLaneSpec<B>>,
    ) -> Result<Vec<Self>> {
        ensure!(
            !specs.is_empty() && specs.len() <= MAX_SHARED_WORKER_LANES,
            "shared WAL worker lane count {} is outside supported range 1..={MAX_SHARED_WORKER_LANES}",
            specs.len()
        );
        let lane_count = specs.len();
        let wake =
            Arc::new(WorkerWake::new().context("failed to create shared WAL worker wakeup")?);
        let (startup_tx, startup_rx) = bounded::<Result<()>>(1);

        let mut handles_meta = Vec::with_capacity(lane_count);
        let mut thread_specs = Vec::with_capacity(lane_count);
        for spec in specs {
            let (command_tx, command_rx) = unbounded();
            let slots = Arc::new(GroupSlots::with_limit(spec.group_limit));
            let sync_progress = Arc::new(WalSyncProgress::default());
            let completions = WorkerCompletionSender::EmbeddedDurability {
                handle: spec.completion_handle,
            };
            handles_meta.push((command_tx, Arc::clone(&slots), Arc::clone(&sync_progress)));
            thread_specs.push((
                spec.wal_file,
                spec.buffer_pool,
                command_rx,
                completions,
                slots,
                sync_progress,
                spec.async_write_min_bytes,
                spec.allow_out_of_order_groups,
                spec.make_handler,
            ));
        }

        let worker_wake = Arc::clone(&wake);
        let ring_size = (RING_SIZE * lane_count).min(1024) as u32;
        let join = thread::Builder::new()
            .name("wal-io-worker".to_owned())
            .spawn(move || {
                let mut exit_guards = Vec::with_capacity(thread_specs.len());
                let mut raw_fds = Vec::with_capacity(thread_specs.len());
                let mut files_keepalive = Vec::with_capacity(thread_specs.len());
                let mut runtimes = Vec::with_capacity(thread_specs.len());

                for (
                    wal_file,
                    buffer_pool,
                    commands,
                    completions,
                    slots,
                    sync_progress,
                    async_write_min_bytes,
                    allow_out_of_order_groups,
                    make_handler,
                ) in thread_specs
                {
                    let failure_handle = completions.failure_handle();
                    let keepalive = failure_handle.as_ref().map(|_| completions.clone());
                    exit_guards.push(WorkerCompletionExitGuard::new(
                        Arc::clone(&slots),
                        failure_handle,
                        keepalive,
                    ));
                    raw_fds.push(wal_file.as_raw_fd());
                    files_keepalive.push(wal_file);
                    let handler = make_handler(Arc::clone(&sync_progress));
                    let mut core =
                        WorkerCore::<B>::with_limits(allow_out_of_order_groups, slots.limit());
                    core.set_max_active_durability_ops(handler.max_active_durability_ops());
                    if handler.link_frontier_sync() {
                        if core.max_active_durability_ops != 1
                            || handler.sqe_durability_mode() != WalSqeDurabilityMode::BufferedFsync
                        {
                            let _ = startup_tx.send(Err(anyhow!(
                                "linked FRONTIER requires one durability cycle and io_uring DATASYNC"
                            )));
                            return Err(anyhow!(
                                "shared WAL worker linked FRONTIER validation failed"
                            ));
                        }
                        core.enable_linked_frontier();
                    }
                    core.set_data_writev_max_iovecs(handler.data_writev_max_iovecs());
                    let durability_ready_data_drain_cap = handler.durability_ready_data_drain_cap();
                    let writev_coalesce_policy = handler.data_writev_coalesce_policy();
                    runtimes.push(SharedLaneRuntime {
                        buffer_pool,
                        commands,
                        completions,
                        slots,
                        sync_progress,
                        async_write_min_bytes,
                        core,
                        group_permits: AHashMap::new(),
                        shutdown_reply: None,
                        stopping: false,
                        closed: false,
                        durability_handler: handler,
                        durability_ready_data_drain_cap,
                        writev_coalesce_policy,
                        writev_coalesce_state: WritevCoalesceState::default(),
                    });
                }

                #[cfg(all(feature = "bench", target_os = "linux"))]
                let bench_io_affinity = match configure_bench_io_worker_affinity() {
                    Ok(affinity) => affinity,
                    Err(error) => {
                        let _ = startup_tx.send(Err(
                            error.context("failed to configure shared WAL I/O worker affinity")
                        ));
                        return Err(anyhow!(
                            "shared WAL I/O worker affinity configuration failed"
                        ));
                    }
                };

                let configured_ring = io_uring::IoUring::builder()
                    .setup_coop_taskrun()
                    .setup_single_issuer()
                    .build(ring_size);
                let configured_ring = match configured_ring {
                    Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                        io_uring::IoUring::new(ring_size)
                    }
                    result => result,
                };
                let mut ring = match configured_ring {
                    Ok(ring) => ring,
                    Err(error) => {
                        let _ = startup_tx.send(Err(
                            anyhow!(error).context("failed to create shared WAL io_uring")
                        ));
                        return Err(anyhow!("shared WAL io_uring initialization failed"));
                    }
                };
                #[cfg(all(feature = "bench", target_os = "linux"))]
                if let Some((iowq_affinity, inherited_mask)) = bench_io_affinity.as_ref()
                    && let Err(error) =
                        register_bench_iowq_affinity(&ring, iowq_affinity, inherited_mask)
                {
                    let _ = startup_tx
                        .send(Err(error.context("failed to set io_uring worker affinity")));
                    return Err(anyhow!(
                        "shared WAL io_uring worker affinity initialization failed"
                    ));
                }
                if let Err(error) = ring.submitter().register_files(&raw_fds) {
                    let _ = startup_tx.send(Err(
                        anyhow!(error).context("failed to register shared WAL files with io_uring")
                    ));
                    return Err(anyhow!("shared WAL io_uring file registration failed"));
                }
                for (lane, file) in runtimes.iter().zip(files_keepalive.iter()) {
                    if lane.durability_handler.sqe_durability_mode()
                        == WalSqeDurabilityMode::DirectDsync
                        && let Err(error) = probe_io_uring_rwf_dsync(file)
                    {
                        let _ = startup_tx.send(Err(error));
                        return Err(anyhow!("shared WAL io_uring RWF_DSYNC probe failed"));
                    }
                }
                startup_tx
                    .send(Ok(()))
                    .map_err(|_| anyhow!("shared WAL worker startup receiver was dropped"))?;

                let result = run_shared_worker(&mut ring, &mut runtimes, &worker_wake);
                match &result {
                    Ok(()) => {
                        for guard in &mut exit_guards {
                            guard.complete();
                        }
                    }
                    Err(_) => {
                        for guard in &mut exit_guards {
                            if let Some(handle) = &guard.failure_handle {
                                handle.embedded_worker_failed_after_cleanup();
                                guard.failure_reported();
                            }
                        }
                    }
                }
                drop(files_keepalive);
                result
            })
            .context("failed to spawn shared WAL I/O worker")?;

        match startup_rx.recv() {
            Ok(Ok(())) => {
                let shared_join = Arc::new(SharedWorkerThreadJoin {
                    remaining_lanes: AtomicUsize::new(lane_count),
                    thread_id: join.thread().id(),
                    join: Mutex::new(Some(join)),
                });
                Ok(handles_meta
                    .into_iter()
                    .map(|(commands, slots, sync_progress)| Self {
                        commands,
                        slots,
                        wake: Arc::clone(&wake),
                        sync_progress,
                        completions: None,
                        failure_events: None,
                        join: Some(WorkerThreadJoin::Shared(Arc::clone(&shared_join))),
                        shutdown_sent: false,
                    })
                    .collect())
            }
            Ok(Err(error)) => {
                let _ = join.join();
                Err(error).context("failed to start shared WAL I/O worker")
            }
            Err(receive_error) => match join.join() {
                Ok(Err(worker_error)) => Err(worker_error)
                    .context("shared WAL worker exited before reporting its startup result"),
                Err(_) => Err(anyhow!(
                    "shared WAL worker panicked before reporting its startup result: {receive_error}"
                )),
                Ok(Ok(())) => Err(anyhow!(
                    "shared WAL worker exited before reporting its startup result: {receive_error}"
                )),
            },
        }
    }

    /// Queue a preallocated group. Backpressure counts queued and in-flight
    /// groups together, not just groups already submitted to the ring.
    pub(crate) fn submit_group(&self, group: WriteGroup<B>) -> Result<u64> {
        self.client().submit_group(group)
    }

    pub(crate) fn client(&self) -> IoWorkerClient<B> {
        IoWorkerClient {
            commands: self.commands.clone(),
            slots: Arc::clone(&self.slots),
            wake: Arc::clone(&self.wake),
            sync_progress: Arc::clone(&self.sync_progress),
            marker: PhantomData,
        }
    }

    pub(crate) fn sync_progress(&self) -> Arc<WalSyncProgress> {
        Arc::clone(&self.sync_progress)
    }

    pub(crate) fn take_completions(&mut self) -> Receiver<GroupWriteResult> {
        self.completions
            .take()
            .expect("WAL worker completions may be transferred only once")
    }

    pub(crate) fn failure_sender(&self) -> Sender<GroupWriteResult> {
        self.failure_events
            .clone()
            .expect("failure events are unavailable for direct Cursor completion delivery")
    }

    pub(crate) fn completions(&self) -> &Receiver<GroupWriteResult> {
        self.completions
            .as_ref()
            .expect("WAL worker completions were transferred")
    }

    #[cfg(test)]
    pub(crate) fn active_group_count_for_test(&self) -> usize {
        self.slots.active_groups.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn group_slot_limit_for_test(&self) -> usize {
        self.slots.limit()
    }

    #[cfg(test)]
    pub(crate) fn close_group_admission_for_test(&self) {
        close_group_admission(&self.slots);
    }

    #[cfg(test)]
    pub(crate) fn worker_thread_id_for_test(&self) -> Option<thread::ThreadId> {
        match self.join.as_ref()? {
            WorkerThreadJoin::Dedicated(join) => Some(join.thread().id()),
            WorkerThreadJoin::Shared(shared) => Some(shared.thread_id),
        }
    }

    pub(crate) fn wake_handle(&self) -> Arc<dyn Fn() + Send + Sync> {
        let commands = self.commands.clone();
        let wake = Arc::clone(&self.wake);
        Arc::new(move || {
            let _ = commands.send(WorkerCommand::Wake);
            let _ = wake.signal_if_waiting();
        })
    }

    #[cfg(feature = "bench")]
    pub(crate) fn flush_durability_diagnostics(&self) {
        let (tx, rx) = bounded(1);
        if self
            .commands
            .send(WorkerCommand::FlushDiagnostics(tx))
            .is_ok()
        {
            let _ = self.wake.signal_if_waiting();
            let _ = rx.recv();
        }
    }

    pub(crate) fn close(mut self) -> Result<()> {
        self.shutdown_and_join()
    }

    fn shutdown_and_join(&mut self) -> Result<()> {
        let mut ack_receiver = None;
        let mut wake_result = Ok(());
        if !self.shutdown_sent {
            let (ack_tx, ack_rx) = bounded(1);
            let mut state = self.slots.state.lock();
            state.closed = true;
            self.slots.available.notify_all();
            let send_result = self.commands.send(WorkerCommand::Shutdown(ack_tx));
            drop(state);
            self.shutdown_sent = true;
            if send_result.is_ok() {
                ack_receiver = Some(ack_rx);
                wake_result = self
                    .wake
                    .signal_if_waiting()
                    .map(|_| ())
                    .context("failed to wake WAL I/O worker for shutdown");
            }
        }

        let ack_result = if let Some(receiver) = ack_receiver {
            match receiver.recv() {
                Ok(Ok(())) => Ok(()),
                Ok(Err(message)) => Err(anyhow!(message)),
                Err(error) => Err(anyhow!(
                    "WAL worker exited before acknowledging shutdown: {error}"
                )),
            }
        } else {
            Ok(())
        };
        let join_result = match self.join.take() {
            Some(WorkerThreadJoin::Dedicated(join)) => join
                .join()
                .map_err(|_| anyhow!("WAL I/O worker panicked"))?,
            Some(WorkerThreadJoin::Shared(shared)) => {
                if shared.remaining_lanes.fetch_sub(1, Ordering::AcqRel) == 1 {
                    match shared.join.lock().take() {
                        Some(join) => join
                            .join()
                            .map_err(|_| anyhow!("shared WAL I/O worker panicked"))?,
                        None => Ok(()),
                    }
                } else {
                    Ok(())
                }
            }
            None => Ok(()),
        };

        wake_result.and(ack_result).and(join_result)
    }
}

impl<B: WorkerBuffer> IoWorkerClient<B> {
    /// Queue a preallocated group. Backpressure counts queued and in-flight
    /// groups together, not just groups already submitted to the ring.
    pub(crate) fn submit_group(&self, group: WriteGroup<B>) -> Result<u64> {
        let group_id = self.enqueue_group_without_wake(group)?;
        self.signal_worker_if_waiting();

        Ok(group_id)
    }

    /// Queue a preallocated group without signaling the worker eventfd yet, so
    /// callers can release outer locks before waking the I/O worker.
    pub(crate) fn enqueue_group_without_wake(&self, group: WriteGroup<B>) -> Result<u64> {
        #[cfg(feature = "bench")]
        let mut group = group;
        #[cfg(feature = "bench")]
        let has_ticket_sample = group
            .writes
            .iter()
            .any(|write| write.ticket_timeline.is_some());
        #[cfg(feature = "bench")]
        if has_ticket_sample {
            group.submit_requested_at = Some(Instant::now());
        }
        let tickets = group.tickets.clone();
        for write in group.writes.iter() {
            ensure!(
                write.write_len == write.buffer.len() && write.write_len <= write.buffer.cap(),
                "WAL write length exceeds its owned DirectBuf"
            );
        }
        let limit = self.slots.limit();
        let mut state =
            crate::wal::data_submit_cpu::measure!(GroupSlotsWait, self.slots.state.lock());
        if self.slots.active_groups.load(Ordering::Acquire) >= limit && !state.closed {
            #[cfg(feature = "bench")]
            if completion_cycle_diagnostics_enabled()
                && let Some(profile) = self.sync_progress.profile()
            {
                profile
                    .wal_worker_group_slot_waits
                    .fetch_add(1, Ordering::Relaxed);
            }
            let _waiter_guard = GroupSlotWaiterGuard::enter(&self.slots.capacity_waiters);
            while self.slots.active_groups.load(Ordering::SeqCst) >= limit && !state.closed {
                self.signal_worker_if_waiting();
                crate::wal::data_submit_cpu::measure!(
                    GroupSlotsCapacityWait,
                    self.slots.available.wait(&mut state)
                );
            }
        }
        ensure!(!state.closed, "WAL I/O worker is closed");

        if let Some(id) = state.next_group_id.checked_add(1) {
            let group_id = GroupId(state.next_group_id);
            state.next_group_id = id;
            self.slots.active_groups.fetch_add(1, Ordering::AcqRel);
            let permit = GroupPermit {
                slots: Arc::clone(&self.slots),
            };
            #[cfg(feature = "bench")]
            if has_ticket_sample {
                group.worker_queue_enqueued_at = Some(Instant::now());
            }
            let send_result = crate::wal::data_submit_cpu::measure!(
                ChannelSend,
                self.commands.send(WorkerCommand::Group {
                    id: group_id,
                    group,
                    permit,
                })
            );
            drop(state);
            match send_result {
                Ok(()) => Ok(group_id.0),
                Err(error) => {
                    drop(error.0);
                    Err(anyhow!("WAL I/O worker has stopped"))
                }
            }
        } else {
            Err(anyhow!("WAL I/O group identifier overflow"))
        }
        .with_context(|| format!("failed to enqueue WAL group for tickets {tickets:?}"))
    }

    /// Wake the I/O worker if it is currently waiting on ring/eventfd progress.
    pub(crate) fn signal_worker_if_waiting(&self) {
        // The channel wakes the idle receive path. Signal the eventfd only when
        // the worker is about to wait on ring progress; a wakeup failure cannot
        // undo group admission.
        match crate::wal::data_submit_cpu::measure!(WorkerSignal, self.wake.signal_if_waiting()) {
            Ok(wrote_eventfd) => {
                self.sync_progress.record_worker_eventfd_notification();
                if wrote_eventfd {
                    self.sync_progress.record_worker_eventfd_write();
                }
            }
            Err(error) => log::error!("failed to wake WAL I/O worker: {error}"),
        }
    }

    pub(crate) fn is_quiescent(&self) -> bool {
        let state = self.slots.state.lock();
        self.slots.active_groups.load(Ordering::Acquire) == 0 && !state.closed
    }

    #[cfg(test)]
    pub(crate) fn acquire_group_permit_for_test(&self) -> Result<GroupPermit> {
        let limit = self.slots.limit();
        let mut state = self.slots.state.lock();
        if self.slots.active_groups.load(Ordering::Acquire) >= limit && !state.closed {
            let _waiter_guard = GroupSlotWaiterGuard::enter(&self.slots.capacity_waiters);
            while self.slots.active_groups.load(Ordering::SeqCst) >= limit && !state.closed {
                self.slots.available.wait(&mut state);
            }
        }
        ensure!(!state.closed, "WAL I/O worker is closed");
        self.slots.active_groups.fetch_add(1, Ordering::AcqRel);
        Ok(GroupPermit {
            slots: Arc::clone(&self.slots),
        })
    }

    pub(crate) fn rebase_cursor(&self, cursor: WorkerRebaseCursor) -> Result<u64> {
        ensure!(
            cursor.generation > 0,
            "WAL I/O worker rebase generation must be positive"
        );
        let (ack_tx, ack_rx) = bounded(1);
        let state = self.slots.state.lock();
        ensure!(!state.closed, "WAL I/O worker is closed");
        let active_groups = self.slots.active_groups.load(Ordering::Acquire);
        ensure!(
            active_groups == 0,
            "WAL I/O worker is not quiescent for rebase (active_groups={active_groups})",
        );
        self.commands
            .send(WorkerCommand::Rebase {
                cursor,
                reply: ack_tx,
            })
            .map_err(|_| anyhow!("WAL I/O worker has stopped"))?;
        drop(state);

        let _ = self.wake.signal_if_waiting();
        match ack_rx.recv() {
            Ok(Ok(ack_generation)) => {
                ensure!(
                    ack_generation == cursor.generation,
                    "WAL worker rebase generation mismatch: expected {}, got {ack_generation}",
                    cursor.generation
                );
                Ok(ack_generation)
            }
            Ok(Err(message)) => Err(anyhow!(message)),
            Err(error) => Err(anyhow!(
                "WAL worker exited before acknowledging rebase: {error}"
            )),
        }
    }
}

impl<B: WorkerBuffer> Drop for IoWorker<B> {
    fn drop(&mut self) {
        if self.join.is_some()
            && let Err(error) = self.shutdown_and_join()
        {
            log::error!("failed to shut down WAL I/O worker: {error:#}");
        }
    }
}

struct SharedLaneRuntime<B: WorkerBuffer> {
    buffer_pool: Arc<ArrayQueue<B>>,
    commands: Receiver<WorkerCommand<B>>,
    completions: WorkerCompletionSender,
    slots: Arc<GroupSlots>,
    sync_progress: Arc<WalSyncProgress>,
    async_write_min_bytes: Option<usize>,
    core: WorkerCore<B>,
    group_permits: AHashMap<GroupId, GroupPermit>,
    shutdown_reply: Option<Sender<Result<(), String>>>,
    stopping: bool,
    closed: bool,
    durability_handler: Box<dyn DurabilityCqeHandler<B> + Send>,
    durability_ready_data_drain_cap: Option<usize>,
    writev_coalesce_policy: DataWritevCoalescePolicy,
    writev_coalesce_state: WritevCoalesceState,
}

fn run_shared_worker<B: WorkerBuffer>(
    ring: &mut io_uring::IoUring,
    lanes: &mut [SharedLaneRuntime<B>],
    wake: &WorkerWake,
) -> Result<()> {
    let mut ring_staged = VecDeque::<(u8, WorkerSqeTag)>::new();
    let result = run_shared_worker_loop(ring, lanes, wake, &mut ring_staged);
    if let Err(error) = &result {
        let reason = format!("shared WAL I/O worker stopped: {error:#}");
        for (slot_idx, lane) in lanes.iter_mut().enumerate() {
            close_group_admission(&lane.slots);
            let staged_for_lane: Vec<WorkerSqeTag> = ring_staged
                .iter()
                .filter_map(|&(s, tag)| (usize::from(s) == slot_idx).then_some(tag))
                .collect();
            if !staged_for_lane.is_empty()
                && let Ok(events) = lane.core.mark_staged_tags_ambiguous(&staged_for_lane)
            {
                let io_event = lane.sync_progress.begin_io_event();
                let mut batch = CompletionBatch::default();
                let _ = process_worker_events(
                    events,
                    &lane.buffer_pool,
                    &mut lane.group_permits,
                    &lane.completions,
                    &io_event,
                    &mut batch,
                    Some(lane.durability_handler.as_mut() as &mut dyn DurabilityCqeHandler<B>),
                );
                let _ = batch.flush(&lane.completions);
            }
            fail_shutdown_reply(&mut lane.shutdown_reply, &reason);
            for failed in lane.core.failed_group_results(&reason) {
                lane.completions.send_terminal(failed);
            }
            for command in lane.commands.try_iter() {
                match command {
                    WorkerCommand::Group { id, group, permit } => {
                        let tickets = group.tickets.clone();
                        drop(group);
                        drop(permit);
                        lane.completions.send_terminal(GroupWriteResult {
                            group_id: id.0,
                            tickets,
                            write_count: 0,
                            write_bytes: 0,
                            error: Some(reason.clone()),
                        });
                    }
                    WorkerCommand::Rebase { reply, .. } => {
                        let _ = reply.send(Err(reason.clone()));
                    }
                    WorkerCommand::Wake => {}
                    #[cfg(feature = "bench")]
                    WorkerCommand::FlushDiagnostics(reply) => {
                        let _ = reply.send(());
                    }
                    WorkerCommand::Shutdown(reply) => {
                        let _ = reply.send(Err(reason.clone()));
                    }
                }
            }
        }
    }

    result
}

fn run_shared_worker_loop<B: WorkerBuffer>(
    ring: &mut io_uring::IoUring,
    lanes: &mut [SharedLaneRuntime<B>],
    wake: &WorkerWake,
    ring_staged: &mut VecDeque<(u8, WorkerSqeTag)>,
) -> Result<()> {
    let lane_count = lanes.len();
    let mut staged_sqes = Vec::<StagedSqe>::with_capacity(RING_SIZE);
    let mut completed_cqes = Vec::<(u64, i32)>::with_capacity(RING_SIZE * lane_count);
    let mut per_lane_cqes: Vec<Vec<(u64, i32)>> = (0..lane_count)
        .map(|_| Vec::with_capacity(RING_SIZE))
        .collect();
    let mut worker_events = Vec::<WorkerEvent<B>>::with_capacity(RING_SIZE);
    let mut per_lane_submitted = vec![0_u64; lane_count];
    let mut rr_offset = 0_usize;

    // Bind exactly one CPU sampler per shared worker thread (attached to lane 0's sink)
    // so stage timings and loop counts are never double-counted across sibling lanes.
    #[cfg(feature = "bench")]
    let mut sampler = lanes[0]
        .durability_handler
        .cpu_sink()
        .and_then(cpu::Sampler::new);

    loop {
        #[cfg(feature = "bench")]
        let _iteration = sampler.as_mut().and_then(cpu::Sampler::begin);
        #[cfg(feature = "bench")]
        let _cpu_loop_glue = cpu::enter(|s| &mut s.loop_glue);

        let mut deferred_has_more_work = false;
        for step in 0..lane_count {
            let idx = (rr_offset + step) % lane_count;
            let lane = &mut lanes[idx];
            if lane.closed || lane.stopping {
                continue;
            }
            #[cfg(feature = "bench")]
            let _cpu_command_drain = cpu::enter(|s| &mut s.command_drain);
            let had_ready_durability_op = lane.core.has_ready_durability_op();
            let data_drain_cap = lane
                .durability_ready_data_drain_cap
                .filter(|_| had_ready_durability_op);
            let mut drained_data_groups = 0_usize;
            while lane.core.can_receive_command(lane.stopping)
                && data_drain_cap.is_none_or(|cap| drained_data_groups < cap)
            {
                match lane.commands.try_recv() {
                    Ok(WorkerCommand::Group { id, group, permit }) => {
                        #[cfg(feature = "bench")]
                        let timeline_sample_every =
                            lane.sync_progress.completion_timeline_sample_every();
                        #[cfg(not(feature = "bench"))]
                        let timeline_sample_every = 0;
                        ensure!(
                            lane.completions.supports_completion_timeline()
                                || timeline_sample_every == 0,
                            "WAL completion timeline diagnostics are unsupported with Cursor direct completion"
                        );
                        enqueue_group_command(
                            id,
                            group,
                            permit,
                            &mut lane.core,
                            &mut lane.group_permits,
                            &lane.completions,
                            timeline_sample_every,
                        )?;
                        drained_data_groups += 1;
                    }
                    Ok(WorkerCommand::Rebase { cursor, reply }) => {
                        lane.writev_coalesce_state.clear();
                        if ring_staged.iter().any(|&(s, _)| usize::from(s) == idx) {
                            let _ = reply
                                .send(Err("WAL I/O worker is not quiescent for rebase".to_owned()));
                        } else {
                            let _ = reply.send(handle_rebase_command(
                                cursor,
                                &mut lane.core,
                                &VecDeque::new(),
                                &lane.group_permits,
                                &lane.completions,
                                &lane.sync_progress,
                                lane.stopping,
                            ));
                        }
                    }
                    Ok(WorkerCommand::Wake) => {}
                    #[cfg(feature = "bench")]
                    Ok(WorkerCommand::FlushDiagnostics(reply)) => {
                        lane.durability_handler.on_worker_idle_flush_diagnostics();
                        let _ = reply.send(());
                    }
                    Ok(WorkerCommand::Shutdown(reply)) => {
                        lane.shutdown_reply = Some(reply);
                        lane.stopping = true;
                        break;
                    }
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        lane.stopping = true;
                        break;
                    }
                }
            }
            #[cfg(feature = "bench")]
            drop(_cpu_command_drain);

            if !lane.stopping && lane.durability_handler.has_pending_deferred_data() {
                #[cfg(feature = "bench")]
                let _cpu_deferred_poll_glue = cpu::enter(|s| &mut s.deferred_poll_glue);
                let remaining_cap = data_drain_cap
                    .map_or(usize::MAX, |cap| cap.saturating_sub(drained_data_groups))
                    .min(lane.core.available_group_slots());
                if remaining_cap > 0 {
                    let (deferred_groups, has_more) = lane
                        .durability_handler
                        .poll_deferred_data_groups(remaining_cap, Instant::now())?;
                    deferred_has_more_work |= has_more;
                    #[cfg(feature = "bench")]
                    let timeline_sample_every =
                        lane.sync_progress.completion_timeline_sample_every();
                    #[cfg(not(feature = "bench"))]
                    let timeline_sample_every = 0;
                    for group in deferred_groups {
                        #[cfg(feature = "bench")]
                        let offset = group.first_data_offset();
                        enqueue_worker_placed_group(
                            group,
                            &mut lane.core,
                            &lane.completions,
                            timeline_sample_every,
                        )?;
                        #[cfg(feature = "bench")]
                        {
                            lane.durability_handler.on_deferred_enqueue(offset);
                            drained_data_groups += 1;
                        }
                    }
                }
            }
            #[cfg(feature = "bench")]
            if had_ready_durability_op {
                let cap_hit = data_drain_cap.is_some_and(|cap| drained_data_groups >= cap)
                    && (!lane.commands.is_empty()
                        || lane.durability_handler.has_pending_deferred_data());
                let deferred_commands = if cap_hit { lane.commands.len() } else { 0 };
                lane.durability_handler.on_durability_ready_data_drain(
                    drained_data_groups,
                    cap_hit,
                    deferred_commands,
                );
            }
        }

        if ring_staged.is_empty() {
            #[cfg(feature = "bench")]
            let _cpu_sqe_stage = cpu::enter(|s| &mut s.sqe_stage);
            let submission_queue = ring.submission();
            let mut available = submission_queue.capacity() - submission_queue.len();
            drop(submission_queue);
            for step in 0..lane_count {
                if available == 0 {
                    break;
                }
                let idx = (rr_offset + step) % lane_count;
                let lane = &mut lanes[idx];
                if lane.closed {
                    continue;
                }
                let durability_mode = lane.durability_handler.sqe_durability_mode();
                let has_admitted_not_ready = lane.writev_coalesce_policy.is_enabled()
                    && lane.durability_handler.has_admitted_not_ready_tickets();
                #[cfg(feature = "bench")]
                let mut on_coalesce_event = |event: DataWritevCoalesceEvent| {
                    lane.durability_handler.on_data_writev_coalesce_event(event);
                };
                #[cfg(feature = "bench")]
                let state = {
                    use crate::wal::v8::arrival::Durability;
                    if lane.core.has_ready_durability_op() {
                        Durability::Ready
                    } else if lane.core.has_active_durability_op() {
                        Durability::Inflight
                    } else {
                        Durability::Idle
                    }
                };
                lane.core
                    .stage_sqes_into_with_coalescing(
                        available,
                        &mut staged_sqes,
                        lane.writev_coalesce_policy,
                        &mut lane.writev_coalesce_state,
                        has_admitted_not_ready,
                        lane.stopping,
                        None,
                        #[cfg(feature = "bench")]
                        &mut on_coalesce_event,
                    )
                    .map_err(|error| {
                        anyhow!("invalid shared WAL worker scheduling state: {error:?}")
                    })?;
                #[cfg(test)]
                lane.durability_handler.on_test_sqes_staged(&staged_sqes);
                for staged in staged_sqes.drain(..) {
                    #[cfg(feature = "bench")]
                    if let StagedSqe::Data(ref submission) = staged {
                        lane.durability_handler.on_arrival_stage(
                            state,
                            submission.file_offset + submission.write_len as u64,
                            submission.write_len,
                            submission.writev_diag,
                        );
                        lane.durability_handler
                            .on_data_sqe_staged(submission.writev_diag);
                    }
                    #[cfg(test)]
                    if let StagedSqe::Data(ref submission) = staged
                        && submission.iovecs_ptr.is_some()
                        && submission.iovecs_len > 1
                    {
                        lane.durability_handler
                            .record_test_data_writev_sqe(submission.iovecs_len as usize);
                    }
                    let (tag, sqe) = build_staged_sqe_for_fd(
                        staged,
                        idx as u32,
                        idx as u8,
                        lane.async_write_min_bytes,
                        durability_mode,
                        true,
                    )?;
                    let sqe = if tag.kind == WorkerSqeKind::FrontierWrite
                        && lane.core.linked_pair.is_some()
                    {
                        sqe.flags(io_uring::squeue::Flags::IO_LINK)
                    } else {
                        sqe
                    };
                    // SAFETY: each lane's `core` owns its DirectBuf until its CQE is
                    // consumed. The ring is private to this worker thread and has no SQPOLL.
                    unsafe {
                        ring.submission().push(&sqe).map_err(|_| {
                            anyhow!("shared WAL io_uring submission queue unexpectedly full")
                        })?;
                    }
                    ring_staged.push_back((idx as u8, tag));
                    available -= 1;
                }
            }
        }

        if !ring_staged.is_empty() {
            #[cfg(feature = "bench")]
            let _cpu_ring_submit = cpu::enter(|s| &mut s.ring_submit);
            while !ring_staged.is_empty() {
                #[cfg(feature = "bench")]
                let submit_started_at = lanes
                    .iter()
                    .any(|l| !l.closed && l.durability_handler.worker_critical_path_enabled())
                    .then(Instant::now);
                let submitted = retry_interrupted(|| ring.submit())
                    .context("failed to submit shared WAL writes to io_uring")?;
                #[cfg(feature = "bench")]
                let submit_done_at = submit_started_at.map(|_| Instant::now());
                ensure!(
                    submitted <= ring_staged.len(),
                    "io_uring submitted more shared WAL writes than staged"
                );
                if submitted > 0 {
                    let &(last_slot, last_tag) = &ring_staged[submitted - 1];
                    let last_lane = &lanes[usize::from(last_slot)];
                    if let Some(pair) = &last_lane.core.linked_pair {
                        ensure!(
                            last_tag != WorkerSqeTag::frontier_write(pair.token),
                            "partial shared WAL submission split a linked durability pair"
                        );
                    }
                }
                per_lane_submitted.fill(0);
                for _ in 0..submitted {
                    let (slot_idx, tag) = ring_staged
                        .pop_front()
                        .expect("validated submitted prefix remains staged");
                    let idx = usize::from(slot_idx);
                    let lane = &mut lanes[idx];
                    #[cfg(feature = "bench")]
                    match tag.kind {
                        WorkerSqeKind::FrontierWrite => {
                            lane.durability_handler.on_durability_sqe_submitted_count(
                                DurabilitySqeKind::FrontierWrite,
                            );
                            if let Some((start, done)) = submit_started_at.zip(submit_done_at) {
                                lane.durability_handler.on_durability_sqe_submitted(
                                    DurabilitySqeKind::FrontierWrite,
                                    tag.token,
                                    start,
                                    done,
                                );
                            }
                        }
                        WorkerSqeKind::Fsync => {
                            lane.durability_handler
                                .on_durability_sqe_submitted_count(DurabilitySqeKind::Fsync);
                            if lane.core.linked_pair.is_some() {
                                lane.durability_handler.on_linked_fsync_submitted();
                            }
                            if let Some((start, done)) = submit_started_at.zip(submit_done_at) {
                                lane.durability_handler.on_durability_sqe_submitted(
                                    DurabilitySqeKind::Fsync,
                                    tag.token,
                                    start,
                                    done,
                                );
                            }
                        }
                        WorkerSqeKind::Data => {
                            let buffers = lane.core.data_sqe_buffer_count(RequestId(tag.token));
                            lane.durability_handler.on_data_sqe_submitted(buffers);
                        }
                    }
                    lane.core.mark_tag_submitted(tag).map_err(|error| {
                        anyhow!("invalid shared WAL worker submission state: {error:?}")
                    })?;
                    per_lane_submitted[idx] += 1;
                }
                for (idx, &count) in per_lane_submitted.iter().enumerate() {
                    if count == 0 {
                        continue;
                    }
                    let lane = &mut lanes[idx];
                    #[cfg(feature = "bench")]
                    if let Some(started) = submit_started_at
                        && lane.durability_handler.worker_critical_path_enabled()
                    {
                        lane.durability_handler
                            .on_worker_sqe_submit(started.elapsed(), count as usize);
                    }
                    let mut io_event = lane.sync_progress.begin_io_event();
                    let at = io_event.event_timestamp();
                    io_event.set_event_at(at);
                    io_event.record_write_submission(
                        count,
                        lane.core.inflight_group_count() as u64,
                        lane.core.outstanding_sqe_count() as u64,
                    );
                }
                ensure!(
                    submitted > 0,
                    "io_uring made no progress with staged shared WAL writes"
                );
            }
            #[cfg(all(test, feature = "chaos-testing"))]
            crate::chaos::failpoint::before_parallel_wal_completion_drain();
        }

        let completion_count = {
            #[cfg(feature = "bench")]
            let mut _cpu_cq = cpu::enter(|s| &mut s.cq_reap);
            drain_completions_into(ring, &mut completed_cqes);
            #[cfg(feature = "bench")]
            cpu::count(|w| {
                w.cqes += completed_cqes.len() as u64;
                w.empty_cq_polls += u64::from(completed_cqes.is_empty())
            });
            #[cfg(feature = "bench")]
            _cpu_cq.transition(|s| &mut s.completion);
            let completion_count = completed_cqes.len();
            if completion_count > 0 {
                for buf in &mut per_lane_cqes {
                    buf.clear();
                }
                for &(raw_user_data, cqe_result) in &completed_cqes {
                    let (slot_idx, tag) = decode_shared_sqe_user_data(raw_user_data)
                        .map_err(|error| anyhow!("invalid shared WAL CQE tag: {error:?}"))?;
                    let idx = usize::from(slot_idx);
                    ensure!(
                        idx < lane_count,
                        "shared WAL CQE slot {idx} out of range ({lane_count})"
                    );
                    let encoded = tag
                        .encode()
                        .map_err(|error| anyhow!("invalid re-encoded WAL CQE tag: {error:?}"))?;
                    per_lane_cqes[idx].push((encoded, cqe_result));
                }
                for idx in 0..lane_count {
                    if per_lane_cqes[idx].is_empty() {
                        continue;
                    }
                    let lane = &mut lanes[idx];
                    let mut completion_event = lane.sync_progress.begin_io_event();
                    let completion_at = completion_event.event_timestamp();
                    completion_event.set_event_at(completion_at);
                    completion_event.record_write_completions(per_lane_cqes[idx].len() as u64);
                    #[cfg(feature = "bench")]
                    let completion_result = process_completions_impl(
                        &per_lane_cqes[idx],
                        &mut lane.core,
                        &lane.buffer_pool,
                        &mut lane.group_permits,
                        &lane.completions,
                        &lane.slots,
                        &completion_event,
                        Some(lane.durability_handler.as_mut() as &mut dyn DurabilityCqeHandler<B>),
                        &mut worker_events,
                        // SAFETY: this thread exclusively owns `ring` and does not mutate CQ here.
                        Some(&|| unsafe { ring.completion_shared().len() }),
                    );
                    #[cfg(not(feature = "bench"))]
                    let completion_result = process_completions_impl(
                        &per_lane_cqes[idx],
                        &mut lane.core,
                        &lane.buffer_pool,
                        &mut lane.group_permits,
                        &lane.completions,
                        &lane.slots,
                        &completion_event,
                        Some(lane.durability_handler.as_mut() as &mut dyn DurabilityCqeHandler<B>),
                        &mut worker_events,
                    );
                    completion_result?;
                    #[cfg(feature = "bench")]
                    lane.durability_handler
                        .on_post_cqe_batch_after_fsync(lane.core.inflight_data_sqe_count());
                }
            }
            completion_count
        };

        #[cfg(feature = "bench")]
        let _cpu_durability = cpu::enter(|s| &mut s.durability);
        #[cfg_attr(not(feature = "bench"), allow(unused_mut))]
        let mut prepare_has_more_work = false;
        let mut any_ready_durability = false;
        let mut earliest_deadline: Option<Instant> = None;
        let now = Instant::now();
        let mut all_closed = true;
        for (idx, lane) in lanes.iter_mut().enumerate() {
            if lane.closed {
                continue;
            }
            if !lane.core.can_accept_durability_op() {
                #[cfg(feature = "bench")]
                {
                    prepare_has_more_work |= lane.durability_handler.poll_prepare_next_cycle()?;
                }
            } else {
                #[cfg(feature = "bench")]
                lane.durability_handler
                    .set_inflight_data_sqes(lane.core.inflight_data_sqe_count());
                let next_op = lane.durability_handler.poll_durability(now)?;
                let op_id = next_op.identity();
                if let Err(error) = lane.core.apply_durability_next_op(next_op) {
                    if let Some((kind, token)) = op_id {
                        lane.durability_handler
                            .on_durability_enqueue_failed(kind, token);
                    }
                    return Err(anyhow!(
                        "failed to enqueue scheduled shared WAL durability SQE: {error:?}"
                    ));
                }
            }

            let mut durability_idle = lane.durability_handler.durability_is_idle();
            let mut durability_deadline = lane.durability_handler.next_durability_deadline();
            if lane.core.ready_write_count == 0 && lane.writev_coalesce_state.deadline().is_some() {
                #[cfg(feature = "bench")]
                let mut on_coalesce_event = |event: DataWritevCoalesceEvent| {
                    lane.durability_handler.on_data_writev_coalesce_event(event);
                };
                clear_writev_coalesce_state_as_flush_or_stop(
                    &mut lane.writev_coalesce_state,
                    None,
                    #[cfg(feature = "bench")]
                    &mut on_coalesce_event,
                );
            }
            durability_deadline = merge_writev_coalesce_wake_deadline(
                durability_deadline,
                lane.writev_coalesce_state.deadline(),
                lane.core.outstanding_sqe_count(),
            );

            let lane_has_staged = ring_staged.iter().any(|&(s, _)| usize::from(s) == idx);
            if lane.stopping
                && lane.core.is_idle()
                && !lane_has_staged
                && !durability_idle
                && !lane.durability_handler.has_active_durability_work()
                && lane.durability_handler.has_pending_deferred_data()
            {
                lane.durability_handler
                    .on_shutdown_abandon_unrunnable_deferred();
                durability_idle = lane.durability_handler.durability_is_idle();
                durability_deadline = lane.durability_handler.next_durability_deadline();
            }

            if lane.stopping
                && !lane_has_staged
                && !durability_idle
                && lane.durability_handler.is_durability_poisoned()
                && let Ok(events) = lane.core.close()
            {
                settle_durability_events(&events, lane.durability_handler.as_mut())?;
                let io_event = lane.sync_progress.begin_io_event();
                let mut batch = CompletionBatch::default();
                process_worker_events(
                    events,
                    &lane.buffer_pool,
                    &mut lane.group_permits,
                    &lane.completions,
                    &io_event,
                    &mut batch,
                    None,
                )?;
                batch.flush(&lane.completions)?;
                durability_idle = lane.durability_handler.durability_is_idle();
                durability_deadline = lane.durability_handler.next_durability_deadline();
            }

            if lane.stopping
                && lane.core.is_idle()
                && !lane_has_staged
                && durability_idle
                && durability_deadline.is_none()
            {
                if let Some(reply) = lane.shutdown_reply.take() {
                    let _ = reply.send(Ok(()));
                }
                lane.closed = true;
                continue;
            }

            all_closed = false;
            any_ready_durability |= lane.core.has_ready_durability_op();
            if let Some(deadline) = durability_deadline {
                earliest_deadline = Some(match earliest_deadline {
                    Some(existing) => existing.min(deadline),
                    None => deadline,
                });
            }
        }
        #[cfg(feature = "bench")]
        drop(_cpu_durability);

        if all_closed {
            return Ok(());
        }

        rr_offset = (rr_offset + 1) % lane_count;

        if completion_count == 0
            && ring_staged.is_empty()
            && !any_ready_durability
            && !prepare_has_more_work
            && !deferred_has_more_work
        {
            #[cfg(feature = "bench")]
            let _cpu_poll = cpu::enter(|s| &mut s.poll);
            // Match single-lane `run_worker_loop`: check only queued commands, never
            // `has_pending_deferred_data()`. Held deferred tickets remain in the queue
            // while armed with `deferred_retry_after` inside `earliest_deadline`; checking
            // queue non-emptiness causes `ImmediateCommand` busy-spinning. New arrivals
            // enqueue `WorkerCommand::Wake` and signal the shared `WorkerWake`.
            let commands_pending = || {
                lanes.iter().any(|lane| {
                    !lane.closed
                        && lane.core.can_receive_command(lane.stopping)
                        && !lane.commands.is_empty()
                })
            };
            #[cfg(feature = "bench")]
            if lanes[0].durability_handler.worker_critical_path_enabled() {
                let (wait_duration, reason) = wait_for_worker_progress_with_diagnostics(
                    ring.as_raw_fd(),
                    wake,
                    earliest_deadline,
                    commands_pending,
                )
                .context("failed while waiting for shared WAL I/O progress")?;
                lanes[0]
                    .durability_handler
                    .on_worker_wait_finished(wait_duration, reason);
            } else {
                wait_for_worker_progress(
                    ring.as_raw_fd(),
                    wake,
                    earliest_deadline,
                    commands_pending,
                )
                .context("failed while waiting for shared WAL I/O progress")?;
            }
            #[cfg(not(feature = "bench"))]
            wait_for_worker_progress(ring.as_raw_fd(), wake, earliest_deadline, commands_pending)
                .context("failed while waiting for shared WAL I/O progress")?;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_worker<B: WorkerBuffer>(
    ring: &mut io_uring::IoUring,
    buffer_pool: Arc<ArrayQueue<B>>,
    commands: Receiver<WorkerCommand<B>>,
    completions: WorkerCompletionSender,
    slots: Arc<GroupSlots>,
    wake: &WorkerWake,
    sync_progress: Arc<WalSyncProgress>,
    async_write_min_bytes: Option<usize>,
    allow_out_of_order_groups: bool,
    mut durability_handler: Option<Box<dyn DurabilityCqeHandler<B> + Send>>,
) -> Result<()> {
    let mut core = WorkerCore::<B>::with_limits(allow_out_of_order_groups, slots.limit());
    if let Some(handler) = durability_handler.as_deref() {
        core.set_max_active_durability_ops(handler.max_active_durability_ops());
        if handler.link_frontier_sync() {
            ensure!(
                core.max_active_durability_ops == 1
                    && handler.sqe_durability_mode() == WalSqeDurabilityMode::BufferedFsync,
                "linked FRONTIER requires one durability cycle and io_uring DATASYNC"
            );
            core.enable_linked_frontier();
        }
        core.set_data_writev_max_iovecs(handler.data_writev_max_iovecs());
    }
    let mut group_permits = AHashMap::<GroupId, GroupPermit>::new();
    let mut ring_staged = VecDeque::<WorkerSqeTag>::new();
    let mut shutdown_reply = None;
    let mut stopping = false;

    let result = run_worker_loop(
        ring,
        &buffer_pool,
        &commands,
        &completions,
        &slots,
        wake,
        &sync_progress,
        async_write_min_bytes,
        &mut core,
        &mut group_permits,
        &mut ring_staged,
        &mut shutdown_reply,
        &mut stopping,
        durability_handler
            .as_deref_mut()
            .map(|handler| handler as &mut dyn DurabilityCqeHandler<B>),
    );
    if let Err(error) = &result {
        close_group_admission(&slots);
        if !ring_staged.is_empty() {
            let staged = ring_staged.iter().copied().collect::<Vec<_>>();
            if let Ok(events) = core.mark_staged_tags_ambiguous(&staged) {
                let io_event = sync_progress.begin_io_event();
                let mut batch = CompletionBatch::default();
                let _ = process_worker_events(
                    events,
                    &buffer_pool,
                    &mut group_permits,
                    &completions,
                    &io_event,
                    &mut batch,
                    durability_handler
                        .as_deref_mut()
                        .map(|handler| handler as &mut dyn DurabilityCqeHandler<B>),
                );
                let _ = batch.flush(&completions);
            }
        }
        let reason = format!("WAL I/O worker stopped: {error:#}");
        fail_shutdown_reply(&mut shutdown_reply, &reason);
        for result in core.failed_group_results(&reason) {
            completions.send_terminal(result);
        }
        for command in commands.try_iter() {
            match command {
                WorkerCommand::Group { id, group, permit } => {
                    let tickets = group.tickets.clone();
                    drop(group);
                    drop(permit);
                    completions.send_terminal(GroupWriteResult {
                        group_id: id.0,
                        tickets,
                        write_count: 0,
                        write_bytes: 0,
                        error: Some(reason.clone()),
                    });
                }
                WorkerCommand::Rebase { reply, .. } => {
                    let _ = reply.send(Err(reason.clone()));
                }
                WorkerCommand::Wake => {}
                #[cfg(feature = "bench")]
                WorkerCommand::FlushDiagnostics(reply) => {
                    let _ = reply.send(());
                }
                WorkerCommand::Shutdown(reply) => {
                    let _ = reply.send(Err(reason.clone()));
                }
            }
        }
    }

    result
}

#[allow(clippy::too_many_arguments)]
fn run_worker_loop<'h, B: WorkerBuffer>(
    ring: &mut io_uring::IoUring,
    buffer_pool: &ArrayQueue<B>,
    commands: &Receiver<WorkerCommand<B>>,
    completions: &WorkerCompletionSender,
    slots: &GroupSlots,
    wake: &WorkerWake,
    sync_progress: &WalSyncProgress,
    async_write_min_bytes: Option<usize>,
    core: &mut WorkerCore<B>,
    group_permits: &mut AHashMap<GroupId, GroupPermit>,
    ring_staged: &mut VecDeque<WorkerSqeTag>,
    shutdown_reply: &mut Option<Sender<Result<(), String>>>,
    stopping: &mut bool,
    mut durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
) -> Result<()> {
    #[cfg(feature = "chaos-testing")]
    let mut deferred_lowest_group_completions = Vec::new();
    let mut staged_sqes = Vec::<StagedSqe>::with_capacity(RING_SIZE);
    let mut completed_cqes = Vec::<(u64, i32)>::with_capacity(RING_SIZE);
    let mut worker_events = Vec::<WorkerEvent<B>>::with_capacity(RING_SIZE);
    let durability_ready_data_drain_cap = durability_handler
        .as_deref()
        .and_then(|handler| handler.durability_ready_data_drain_cap());
    let writev_coalesce_policy = durability_handler
        .as_deref()
        .map_or_else(DataWritevCoalescePolicy::default, |handler| {
            handler.data_writev_coalesce_policy()
        });
    let mut writev_coalesce_state = WritevCoalesceState::default();

    #[cfg(feature = "bench")]
    let mut sampler = durability_handler
        .as_deref()
        .and_then(|h| h.cpu_sink())
        .and_then(cpu::Sampler::new);
    loop {
        #[cfg(feature = "bench")]
        let _iteration = sampler.as_mut().and_then(cpu::Sampler::begin);
        #[cfg(feature = "bench")]
        let _cpu_loop_glue = cpu::enter(|s| &mut s.loop_glue);
        let mut deferred_has_more_work = false;
        if !*stopping {
            #[cfg(feature = "bench")]
            let _cpu_command_drain = cpu::enter(|s| &mut s.command_drain);
            let had_ready_durability_op = core.has_ready_durability_op();
            let data_drain_cap =
                durability_ready_data_drain_cap.filter(|_| had_ready_durability_op);
            let mut drained_data_groups = 0usize;
            while core.can_receive_command(*stopping)
                && data_drain_cap.is_none_or(|cap| drained_data_groups < cap)
            {
                match commands.try_recv() {
                    Ok(WorkerCommand::Group { id, group, permit }) => {
                        #[cfg(feature = "bench")]
                        let timeline_sample_every =
                            sync_progress.completion_timeline_sample_every();
                        #[cfg(not(feature = "bench"))]
                        let timeline_sample_every = 0;
                        ensure!(
                            completions.supports_completion_timeline()
                                || timeline_sample_every == 0,
                            "WAL completion timeline diagnostics are unsupported with Cursor direct completion"
                        );
                        enqueue_group_command(
                            id,
                            group,
                            permit,
                            core,
                            group_permits,
                            completions,
                            timeline_sample_every,
                        )?;
                        drained_data_groups += 1;
                    }
                    Ok(WorkerCommand::Rebase { cursor, reply }) => {
                        writev_coalesce_state.clear();
                        let _ = reply.send(handle_rebase_command(
                            cursor,
                            core,
                            ring_staged,
                            group_permits,
                            completions,
                            sync_progress,
                            *stopping,
                        ));
                    }
                    Ok(WorkerCommand::Wake) => {}
                    #[cfg(feature = "bench")]
                    Ok(WorkerCommand::FlushDiagnostics(reply)) => {
                        if let Some(handler) = durability_handler.as_deref_mut() {
                            handler.on_worker_idle_flush_diagnostics();
                        }
                        let _ = reply.send(());
                    }
                    Ok(WorkerCommand::Shutdown(reply)) => {
                        *shutdown_reply = Some(reply);
                        *stopping = true;
                        break;
                    }
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        *stopping = true;
                        break;
                    }
                }
            }
            #[cfg(feature = "bench")]
            drop(_cpu_command_drain);
            if !*stopping
                && let Some(handler) = durability_handler.as_deref_mut()
                && handler.has_pending_deferred_data()
            {
                #[cfg(feature = "bench")]
                let _cpu_deferred_poll_glue = cpu::enter(|s| &mut s.deferred_poll_glue);
                let remaining_cap = data_drain_cap
                    .map_or(usize::MAX, |cap| cap.saturating_sub(drained_data_groups))
                    .min(core.available_group_slots());
                if remaining_cap > 0 {
                    let (deferred_groups, has_more) =
                        handler.poll_deferred_data_groups(remaining_cap, Instant::now())?;
                    deferred_has_more_work = has_more;
                    #[cfg(feature = "bench")]
                    let timeline_sample_every = sync_progress.completion_timeline_sample_every();
                    #[cfg(not(feature = "bench"))]
                    let timeline_sample_every = 0;
                    for group in deferred_groups {
                        #[cfg(feature = "bench")]
                        let offset = group.first_data_offset();
                        enqueue_worker_placed_group(
                            group,
                            core,
                            completions,
                            timeline_sample_every,
                        )?;
                        #[cfg(feature = "bench")]
                        {
                            handler.on_deferred_enqueue(offset);
                            drained_data_groups += 1;
                        }
                    }
                }
            }
            #[cfg(feature = "bench")]
            if had_ready_durability_op && let Some(handler) = durability_handler.as_deref_mut() {
                let cap_hit = data_drain_cap.is_some_and(|cap| drained_data_groups >= cap)
                    && (!commands.is_empty() || handler.has_pending_deferred_data());
                let deferred_commands = if cap_hit { commands.len() } else { 0 };
                handler.on_durability_ready_data_drain(
                    drained_data_groups,
                    cap_hit,
                    deferred_commands,
                );
            }
        }

        if ring_staged.is_empty() {
            #[cfg(feature = "bench")]
            let _cpu_sqe_stage = cpu::enter(|s| &mut s.sqe_stage);
            let submission_queue = ring.submission();
            let available = submission_queue.capacity() - submission_queue.len();
            drop(submission_queue);
            let durability_mode = durability_handler
                .as_deref()
                .map_or(WalSqeDurabilityMode::BufferedFsync, |handler| {
                    handler.sqe_durability_mode()
                });
            let has_admitted_not_ready = writev_coalesce_policy.is_enabled()
                && durability_handler
                    .as_deref()
                    .is_some_and(|handler| handler.has_admitted_not_ready_tickets());
            #[cfg(feature = "bench")]
            let mut on_coalesce_event = |event: DataWritevCoalesceEvent| {
                if let Some(handler) = durability_handler.as_deref_mut() {
                    handler.on_data_writev_coalesce_event(event);
                }
            };
            #[cfg(feature = "bench")]
            let state = {
                use crate::wal::v8::arrival::Durability;
                if core.has_ready_durability_op() {
                    Durability::Ready
                } else if core.has_active_durability_op() {
                    Durability::Inflight
                } else {
                    Durability::Idle
                }
            };
            core.stage_sqes_into_with_coalescing(
                available,
                &mut staged_sqes,
                writev_coalesce_policy,
                &mut writev_coalesce_state,
                has_admitted_not_ready,
                *stopping,
                None,
                #[cfg(feature = "bench")]
                &mut on_coalesce_event,
            )
            .map_err(|error| anyhow!("invalid WAL worker scheduling state: {error:?}"))?;
            #[cfg(test)]
            if let Some(handler) = durability_handler.as_deref_mut() {
                handler.on_test_sqes_staged(&staged_sqes);
            }
            for staged in staged_sqes.drain(..) {
                #[cfg(feature = "bench")]
                if let StagedSqe::Data(ref submission) = staged
                    && let Some(handler) = durability_handler.as_deref_mut()
                {
                    handler.on_arrival_stage(
                        state,
                        submission.file_offset + submission.write_len as u64,
                        submission.write_len,
                        submission.writev_diag,
                    );
                    handler.on_data_sqe_staged(submission.writev_diag);
                }
                #[cfg(test)]
                if let StagedSqe::Data(ref submission) = staged
                    && submission.iovecs_ptr.is_some()
                    && submission.iovecs_len > 1
                    && let Some(handler) = durability_handler.as_deref_mut()
                {
                    handler.record_test_data_writev_sqe(submission.iovecs_len as usize);
                }
                let (tag, sqe) = build_staged_sqe(staged, async_write_min_bytes, durability_mode)?;
                let sqe = if tag.kind == WorkerSqeKind::FrontierWrite && core.linked_pair.is_some()
                {
                    sqe.flags(io_uring::squeue::Flags::IO_LINK)
                } else {
                    sqe
                };
                // SAFETY: `core` owns the DirectBuf and retains it until its CQE is
                // consumed. The ring is private to this worker thread and has no
                // SQPOLL mode, so a pushed SQE cannot outlive this ownership path.
                unsafe {
                    ring.submission()
                        .push(&sqe)
                        .map_err(|_| anyhow!("WAL io_uring submission queue unexpectedly full"))?;
                }
                ring_staged.push_back(tag);
            }
        }

        if !ring_staged.is_empty() {
            #[cfg(feature = "bench")]
            let _cpu_ring_submit = cpu::enter(|s| &mut s.ring_submit);
            #[cfg(feature = "bench")]
            flush_staged_writes_with_diagnostics(
                ring_staged,
                core,
                sync_progress,
                durability_handler.as_deref_mut(),
                || ring.submit(),
            )?;
            #[cfg(not(feature = "bench"))]
            flush_staged_writes(ring_staged, core, sync_progress, || ring.submit())?;
            #[cfg(all(test, feature = "chaos-testing"))]
            crate::chaos::failpoint::before_parallel_wal_completion_drain();
        }

        let completion_count = {
            #[cfg(feature = "bench")]
            let mut _cpu_cq = cpu::enter(|s| &mut s.cq_reap);
            let mut completion_event = sync_progress.begin_io_event();
            drain_completions_into(ring, &mut completed_cqes);
            #[cfg(feature = "bench")]
            cpu::count(|w| {
                w.cqes += completed_cqes.len() as u64;
                w.empty_cq_polls += u64::from(completed_cqes.is_empty())
            });
            #[cfg(feature = "bench")]
            _cpu_cq.transition(|s| &mut s.completion);
            let completion_at = completion_event.event_timestamp();
            completion_event.set_event_at(completion_at);
            completion_event.record_write_completions(completed_cqes.len() as u64);
            #[cfg(feature = "chaos-testing")]
            if crate::chaos::failpoint::defer_lowest_parallel_wal_group_completion()
                && let Some(lowest_ticket) = core.lowest_group_ticket()
            {
                completed_cqes.retain(|&completion| {
                    if let Ok(tag) = WorkerSqeTag::decode(completion.0)
                        && tag.kind == WorkerSqeKind::Data
                        && core.request_ticket_start(RequestId(tag.token)) == Some(lowest_ticket)
                    {
                        deferred_lowest_group_completions.push(completion);
                        false
                    } else {
                        true
                    }
                });
            }
            let completion_count = completed_cqes.len();
            #[cfg(feature = "bench")]
            let mut cpu_sample = {
                let profile = sync_progress.profile();
                (completion_count > 0)
                    .then_some(profile.as_ref())
                    .flatten()
                    .and_then(|profile| {
                        profile.begin_wal_cpu_thread_sample(
                            crate::mem_table::WalCpuThreadRole::IoWorkerCompletionProcessing,
                            completion_count as u64,
                        )
                    })
            };
            #[cfg(feature = "bench")]
            let completion_result = process_completions_impl(
                &completed_cqes,
                core,
                buffer_pool,
                group_permits,
                completions,
                slots,
                &completion_event,
                durability_handler.as_deref_mut(),
                &mut worker_events,
                // SAFETY: The worker thread exclusively owns `ring` and does not
                // mutate the completion queue while `process_completions_impl` runs.
                Some(&|| unsafe { ring.completion_shared().len() }),
            );
            #[cfg(not(feature = "bench"))]
            let completion_result = process_completions_impl(
                &completed_cqes,
                core,
                buffer_pool,
                group_permits,
                completions,
                slots,
                &completion_event,
                durability_handler.as_deref_mut(),
                &mut worker_events,
            );
            #[cfg(feature = "bench")]
            if let Some(sample) = cpu_sample.as_mut()
                && completion_result.is_ok()
            {
                sample.mark_completed();
            }
            completion_result?;
            completion_count
        };

        #[cfg(feature = "bench")]
        if completion_count > 0
            && let Some(handler) = durability_handler.as_deref_mut()
        {
            handler.on_post_cqe_batch_after_fsync(core.inflight_data_sqe_count());
        }

        #[cfg(feature = "bench")]
        let _cpu_durability = cpu::enter(|s| &mut s.durability);
        let prepare_has_more_work = if let Some(handler) = durability_handler.as_deref_mut() {
            if !core.can_accept_durability_op() {
                #[cfg(feature = "bench")]
                {
                    handler.poll_prepare_next_cycle()?
                }
                #[cfg(not(feature = "bench"))]
                {
                    false
                }
            } else {
                #[cfg(feature = "bench")]
                handler.set_inflight_data_sqes(core.inflight_data_sqe_count());
                let next_op = handler.poll_durability(Instant::now())?;
                let op_id = next_op.identity();
                if let Err(error) = core.apply_durability_next_op(next_op) {
                    if let Some((kind, token)) = op_id {
                        handler.on_durability_enqueue_failed(kind, token);
                    }
                    return Err(anyhow!(
                        "failed to enqueue scheduled WAL durability SQE: {error:?}"
                    ));
                }
                false
            }
        } else {
            false
        };

        let mut durability_idle = durability_handler
            .as_deref()
            .is_none_or(|handler| handler.durability_is_idle());
        let mut durability_deadline = durability_handler
            .as_deref()
            .and_then(|handler| handler.next_durability_deadline());
        if core.ready_write_count == 0 && writev_coalesce_state.deadline().is_some() {
            #[cfg(feature = "bench")]
            let mut on_coalesce_event = |event: DataWritevCoalesceEvent| {
                if let Some(handler) = durability_handler.as_deref_mut() {
                    handler.on_data_writev_coalesce_event(event);
                }
            };
            clear_writev_coalesce_state_as_flush_or_stop(
                &mut writev_coalesce_state,
                None,
                #[cfg(feature = "bench")]
                &mut on_coalesce_event,
            );
        }
        durability_deadline = merge_writev_coalesce_wake_deadline(
            durability_deadline,
            writev_coalesce_state.deadline(),
            core.outstanding_sqe_count(),
        );

        if *stopping
            && core.is_idle()
            && ring_staged.is_empty()
            && !durability_idle
            && let Some(handler) = durability_handler.as_deref_mut()
            && !handler.has_active_durability_work()
            && handler.has_pending_deferred_data()
        {
            handler.on_shutdown_abandon_unrunnable_deferred();
            durability_idle = handler.durability_is_idle();
            durability_deadline = handler.next_durability_deadline();
        }

        #[cfg(feature = "bench")]
        drop(_cpu_durability);
        if core.is_idle()
            && ring_staged.is_empty()
            && durability_idle
            && durability_deadline.is_none()
        {
            if *stopping {
                if let Some(reply) = shutdown_reply.take() {
                    let _ = reply.send(Ok(()));
                }
                return Ok(());
            }
            let command = {
                #[cfg(feature = "bench")]
                let _cpu_poll = cpu::enter(|s| &mut s.poll);
                commands.recv()
            };
            match command {
                Ok(WorkerCommand::Group { id, group, permit }) => {
                    #[cfg(feature = "bench")]
                    let timeline_sample_every = sync_progress.completion_timeline_sample_every();
                    #[cfg(not(feature = "bench"))]
                    let timeline_sample_every = 0;
                    ensure!(
                        completions.supports_completion_timeline() || timeline_sample_every == 0,
                        "WAL completion timeline diagnostics are unsupported with Cursor direct completion"
                    );
                    enqueue_group_command(
                        id,
                        group,
                        permit,
                        core,
                        group_permits,
                        completions,
                        timeline_sample_every,
                    )?;
                }
                Ok(WorkerCommand::Rebase { cursor, reply }) => {
                    let _ = reply.send(handle_rebase_command(
                        cursor,
                        core,
                        ring_staged,
                        group_permits,
                        completions,
                        sync_progress,
                        *stopping,
                    ));
                }
                Ok(WorkerCommand::Wake) => {}
                #[cfg(feature = "bench")]
                Ok(WorkerCommand::FlushDiagnostics(reply)) => {
                    if let Some(handler) = durability_handler.as_deref_mut() {
                        handler.on_worker_idle_flush_diagnostics();
                    }
                    let _ = reply.send(());
                }
                Ok(WorkerCommand::Shutdown(reply)) => {
                    *shutdown_reply = Some(reply);
                    *stopping = true;
                }
                Err(_) => *stopping = true,
            }
            wake.drain().context("failed to drain WAL worker wakeup")?;
            continue;
        }

        if *stopping
            && ring_staged.is_empty()
            && !durability_idle
            && let Some(handler) = durability_handler.as_deref_mut()
            && handler.is_durability_poisoned()
            && let Ok(events) = core.close()
        {
            // Fatal abort / poisoned path: cancel any Ready unsubmitted op and settle
            // its token before exiting. Graceful shutdown drains active cycles above.
            settle_durability_events(&events, handler)?;
            let io_event = sync_progress.begin_io_event();
            let mut batch = CompletionBatch::default();
            process_worker_events(
                events,
                buffer_pool,
                group_permits,
                completions,
                &io_event,
                &mut batch,
                None,
            )?;
            batch.flush(completions)?;
            if handler.durability_is_idle()
                && core.is_idle()
                && let Some(reply) = shutdown_reply.take()
            {
                let _ = reply.send(Ok(()));
                return Ok(());
            }
        }

        if completion_count == 0
            && ring_staged.is_empty()
            && !core.has_ready_durability_op()
            && !prepare_has_more_work
            && !deferred_has_more_work
            && (core.outstanding_sqe_count() > 0
                || durability_deadline.is_some()
                || !durability_idle)
        {
            #[cfg(feature = "bench")]
            let _cpu_poll = cpu::enter(|s| &mut s.poll);
            // Wake on either a later group, a CQE, or the next durability deadline.
            #[cfg(feature = "bench")]
            if durability_handler
                .as_deref()
                .is_some_and(|handler| handler.worker_critical_path_enabled())
            {
                let (wait_duration, reason) = wait_for_worker_progress_with_diagnostics(
                    ring.as_raw_fd(),
                    wake,
                    durability_deadline,
                    || core.can_receive_command(*stopping) && !commands.is_empty(),
                )
                .context("failed while waiting for WAL I/O progress")?;
                if let Some(handler) = durability_handler.as_deref_mut() {
                    handler.on_worker_wait_finished(wait_duration, reason);
                }
            } else {
                wait_for_worker_progress(ring.as_raw_fd(), wake, durability_deadline, || {
                    core.can_receive_command(*stopping) && !commands.is_empty()
                })
                .context("failed while waiting for WAL I/O progress")?;
            }
            #[cfg(not(feature = "bench"))]
            wait_for_worker_progress(ring.as_raw_fd(), wake, durability_deadline, || {
                core.can_receive_command(*stopping) && !commands.is_empty()
            })
            .context("failed while waiting for WAL I/O progress")?;
        }
    }
}

struct ProbeTempFileGuard {
    path: std::path::PathBuf,
}

impl Drop for ProbeTempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) fn probe_io_uring_rwf_dsync_in_dir(dir: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;

    static PROBE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    const PROBE_USER_DATA: u64 = u64::MAX;

    let mut probe_ring =
        io_uring::IoUring::new(4).context("create temporary io_uring for RWF_DSYNC probe")?;

    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe_path = dir.join(format!(
        ".toykv-rwf-dsync-probe-{}-{seq}.tmp",
        std::process::id()
    ));
    let probe_file = std::fs::OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .custom_flags(libc::O_DIRECT)
        .open(&probe_path)
        .with_context(|| {
            format!(
                "open temporary O_DIRECT probe file at {}",
                probe_path.display()
            )
        })?;
    // Construct the cleanup guard only after `create_new(true)` succeeds so an
    // `AlreadyExists` collision can never unlink a pre-existing file.
    let _cleanup = ProbeTempFileGuard { path: probe_path };

    let mut buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
    buf.as_mut_slice().fill(0xA5);
    buf.set_len(DIRECT_IO_ALIGNMENT);
    let mut buf = Some(buf);

    let sqe = io_uring::opcode::Write::new(
        io_uring::types::Fd(probe_file.as_raw_fd()),
        buf.as_ref().expect("probe buffer").as_ptr(),
        DIRECT_IO_ALIGNMENT as u32,
    )
    .offset(0)
    .rw_flags(libc::RWF_DSYNC)
    .build()
    .user_data(PROBE_USER_DATA);
    // SAFETY: `buf` is 4096-byte aligned and remains valid and pinned until the
    // probe CQE is reaped below (or intentionally leaked if cancellation/drain fails).
    unsafe {
        probe_ring
            .submission()
            .push(&sqe)
            .map_err(|_| anyhow!("WAL io_uring submission queue full during RWF_DSYNC probe"))?;
    }

    let wait_res = loop {
        match probe_ring.submit_and_wait(1) {
            Ok(_) => break Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => break Err(err),
        }
    };
    if let Err(err) = wait_res {
        // An SQE was already pushed; cancel and drain before freeing `buf`, or
        // leak `buf` if the kernel completion cannot be reaped.
        let mut reaped_probe = false;
        while let Some(cqe) = probe_ring.completion().next() {
            if cqe.user_data() == PROBE_USER_DATA {
                reaped_probe = true;
            }
        }
        if !reaped_probe {
            let cancel = io_uring::opcode::AsyncCancel::new(PROBE_USER_DATA)
                .build()
                .user_data(PROBE_USER_DATA - 1);
            // SAFETY: `AsyncCancel` references no user memory.
            let pushed = unsafe { probe_ring.submission().push(&cancel).is_ok() };
            if pushed {
                for _ in 0..2 {
                    if probe_ring.submit_and_wait(1).is_err() {
                        break;
                    }
                    while let Some(cqe) = probe_ring.completion().next() {
                        if cqe.user_data() == PROBE_USER_DATA {
                            reaped_probe = true;
                        }
                    }
                    if reaped_probe {
                        break;
                    }
                }
            }
        }
        if !reaped_probe {
            std::mem::forget(buf.take());
        }
        return Err(anyhow!(err)).context("WAL io_uring RWF_DSYNC probe submit_and_wait");
    }

    let cqe = probe_ring
        .completion()
        .next()
        .context("WAL io_uring RWF_DSYNC probe missing completion")?;
    ensure!(
        cqe.user_data() == PROBE_USER_DATA,
        "WAL io_uring RWF_DSYNC probe observed unexpected user_data={}",
        cqe.user_data()
    );
    drop(buf.take());
    let res = cqe.result();
    ensure!(
        res == DIRECT_IO_ALIGNMENT as i32,
        "WAL io_uring RWF_DSYNC probe failed (fail-closed): expected {DIRECT_IO_ALIGNMENT} bytes, got result={res} ({})",
        std::io::Error::from_raw_os_error(-res)
    );
    drop(probe_ring);
    drop(probe_file);
    Ok(())
}

pub(crate) fn probe_io_uring_rwf_dsync(wal_file: &File) -> Result<()> {
    let fd_link = format!("/proc/self/fd/{}", wal_file.as_raw_fd());
    let wal_path = std::fs::read_link(&fd_link)
        .with_context(|| format!("resolve WAL directory via {fd_link} for RWF_DSYNC probe"))?;
    ensure!(
        !wal_path.to_string_lossy().ends_with(" (deleted)"),
        "cannot probe RWF_DSYNC on unlinked WAL file {}",
        wal_path.display()
    );
    let dir = wal_path
        .parent()
        .context("WAL path has no parent directory for RWF_DSYNC probe")?;
    probe_io_uring_rwf_dsync_in_dir(dir)
}

pub(crate) fn build_staged_sqe(
    staged: StagedSqe,
    async_write_min_bytes: Option<usize>,
    durability_mode: WalSqeDurabilityMode,
) -> Result<(WorkerSqeTag, io_uring::squeue::Entry)> {
    build_staged_sqe_for_fd(
        staged,
        WAL_FD_INDEX,
        0,
        async_write_min_bytes,
        durability_mode,
        false,
    )
}

fn build_staged_sqe_for_fd(
    staged: StagedSqe,
    fd_index: u32,
    slot_idx: u8,
    async_write_min_bytes: Option<usize>,
    durability_mode: WalSqeDurabilityMode,
    shared: bool,
) -> Result<(WorkerSqeTag, io_uring::squeue::Entry)> {
    let rw_flags = match durability_mode {
        WalSqeDurabilityMode::BufferedFsync => 0,
        WalSqeDurabilityMode::DirectDsync => libc::RWF_DSYNC,
    };
    let encode_tag = |tag: WorkerSqeTag| {
        if shared {
            encode_shared_sqe_user_data(slot_idx, tag)
        } else {
            tag.encode()
        }
    };
    match staged {
        StagedSqe::Data(submission) => {
            let tag = WorkerSqeTag::data(submission.request_id);
            let user_data =
                encode_tag(tag).map_err(|error| anyhow!("invalid WAL DATA SQE tag: {error:?}"))?;
            let flags =
                if async_write_min_bytes.is_some_and(|minimum| submission.write_len >= minimum) {
                    io_uring::squeue::Flags::ASYNC
                } else {
                    io_uring::squeue::Flags::empty()
                };
            let sqe = if let Some(iovecs_ptr) = submission.iovecs_ptr {
                io_uring::opcode::Writev::new(
                    io_uring::types::Fixed(fd_index),
                    iovecs_ptr,
                    submission.iovecs_len,
                )
                .offset(submission.file_offset)
                .rw_flags(rw_flags)
                .build()
                .flags(flags)
                .user_data(user_data)
            } else {
                io_uring::opcode::Write::new(
                    io_uring::types::Fixed(fd_index),
                    submission.buffer_ptr,
                    submission.write_len as u32,
                )
                .offset(submission.file_offset)
                .rw_flags(rw_flags)
                .build()
                .flags(flags)
                .user_data(user_data)
            };
            Ok((tag, sqe))
        }
        StagedSqe::Durability(submission) => {
            let tag = WorkerSqeTag {
                kind: submission.kind,
                token: submission.token,
            };
            let user_data = encode_tag(tag)
                .map_err(|error| anyhow!("invalid WAL durability SQE tag: {error:?}"))?;
            let sqe = match submission.kind {
                WorkerSqeKind::FrontierWrite => io_uring::opcode::Write::new(
                    io_uring::types::Fixed(fd_index),
                    submission.buffer_ptr,
                    submission.write_len as u32,
                )
                .offset(submission.file_offset)
                .rw_flags(rw_flags)
                .build()
                .user_data(user_data),
                WorkerSqeKind::Fsync => {
                    io_uring::opcode::Fsync::new(io_uring::types::Fixed(fd_index))
                        .flags(io_uring::types::FsyncFlags::DATASYNC)
                        .build()
                        .user_data(user_data)
                }
                WorkerSqeKind::Data => unreachable!("durability SQE cannot be Data"),
            };
            Ok((tag, sqe))
        }
    }
}

fn handle_rebase_command<B: WorkerBuffer>(
    cursor: WorkerRebaseCursor,
    core: &mut WorkerCore<B>,
    ring_staged: &VecDeque<WorkerSqeTag>,
    group_permits: &AHashMap<GroupId, GroupPermit>,
    completions: &WorkerCompletionSender,
    sync_progress: &WalSyncProgress,
    stopping: bool,
) -> std::result::Result<u64, String> {
    if stopping {
        return Err("WAL I/O worker is shutting down".to_owned());
    }
    if !ring_staged.is_empty() || !group_permits.is_empty() {
        return Err("WAL I/O worker is not quiescent for rebase".to_owned());
    }
    if !completions.is_empty() {
        return Err("WAL I/O worker completion queue is not empty for rebase".to_owned());
    }
    core.validate_rebase(cursor)
        .map_err(|error| format!("WAL I/O worker rebase rejected: {error:?}"))?;
    sync_progress.try_realign_frontiers(cursor.next_ticket)?;
    core.apply_rebase_unchecked(cursor);
    Ok(cursor.generation)
}

fn enqueue_group_command<B: WorkerBuffer>(
    id: GroupId,
    group: WriteGroup<B>,
    permit: GroupPermit,
    core: &mut WorkerCore<B>,
    group_permits: &mut AHashMap<GroupId, GroupPermit>,
    completions: &WorkerCompletionSender,
    timeline_sample_every: u64,
) -> Result<()> {
    #[cfg(feature = "bench")]
    let _cpu_group_enqueue = cpu::enter(|s| &mut s.group_enqueue);
    #[cfg(feature = "bench")]
    let mut group = group;
    let tickets = group.tickets.clone();
    #[cfg(feature = "bench")]
    if group
        .writes
        .iter()
        .any(|write| write.ticket_timeline.is_some())
    {
        group.worker_accepted_at = Some(Instant::now());
    }
    match core.enqueue(group) {
        Ok(assigned_id) if assigned_id == id => {
            #[cfg(feature = "bench")]
            core.sample_completion_timeline(id, timeline_sample_every);
            #[cfg(not(feature = "bench"))]
            let _ = timeline_sample_every;
            group_permits.insert(id, permit);
        }
        Ok(_) => bail!("WAL worker assigned an unexpected group identifier"),
        Err(WorkerError::Poisoned) => {
            let poison_ticket = core.poison_ticket.unwrap_or(tickets.start);
            drop(permit);
            completions.send(GroupWriteResult {
                group_id: id.0,
                tickets,
                write_count: 0,
                write_bytes: 0,
                error: Some(format!("WAL poisoned at ticket {poison_ticket}")),
            })?;
        }
        Err(error) => {
            drop(permit);
            completions.send(GroupWriteResult {
                group_id: id.0,
                tickets,
                write_count: 0,
                write_bytes: 0,
                error: Some(format!("WAL worker rejected group: {error:?}")),
            })?;
            bail!("WAL worker rejected group: {error:?}");
        }
    }

    Ok(())
}

fn enqueue_worker_placed_group<B: WorkerBuffer>(
    group: WriteGroup<B>,
    core: &mut WorkerCore<B>,
    completions: &WorkerCompletionSender,
    timeline_sample_every: u64,
) -> Result<()> {
    #[cfg(feature = "bench")]
    let _cpu_group_enqueue = cpu::enter(|s| &mut s.group_enqueue);
    let id = GroupId(core.next_group_id);
    let tickets = group.tickets.clone();
    match core.enqueue(group) {
        Ok(assigned_id) if assigned_id == id => {
            #[cfg(feature = "bench")]
            core.sample_completion_timeline(id, timeline_sample_every);
            #[cfg(not(feature = "bench"))]
            let _ = timeline_sample_every;
        }
        Ok(_) => bail!("WAL worker assigned an unexpected group identifier"),
        Err(WorkerError::Poisoned) => {
            let poison_ticket = core.poison_ticket.unwrap_or(tickets.start);
            completions.send(GroupWriteResult {
                group_id: id.0,
                tickets,
                write_count: 0,
                write_bytes: 0,
                error: Some(format!("WAL poisoned at ticket {poison_ticket}")),
            })?;
        }
        Err(error) => {
            completions.send(GroupWriteResult {
                group_id: id.0,
                tickets,
                write_count: 0,
                write_bytes: 0,
                error: Some(format!("WAL worker rejected deferred group: {error:?}")),
            })?;
            bail!("WAL worker rejected deferred group: {error:?}");
        }
    }

    Ok(())
}

fn close_group_admission(slots: &GroupSlots) {
    let mut state = slots.state.lock();

    if !state.closed {
        state.closed = true;
        slots.available.notify_all();
    }
}

pub(crate) fn flush_staged_writes<B: WorkerBuffer>(
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    sync_progress: &WalSyncProgress,
    submit: impl FnMut() -> io::Result<usize>,
) -> Result<()> {
    flush_staged_writes_inner(
        staged,
        core,
        sync_progress,
        #[cfg(feature = "bench")]
        None,
        submit,
    )
}

#[cfg(feature = "bench")]
fn flush_staged_writes_with_diagnostics<'h, B: WorkerBuffer>(
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    sync_progress: &WalSyncProgress,
    durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
    submit: impl FnMut() -> io::Result<usize>,
) -> Result<()> {
    flush_staged_writes_inner(staged, core, sync_progress, durability_handler, submit)
}

#[cfg(feature = "bench")]
fn flush_staged_writes_inner<'h, B: WorkerBuffer>(
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    sync_progress: &WalSyncProgress,
    mut durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
    mut submit: impl FnMut() -> io::Result<usize>,
) -> Result<()> {
    while !staged.is_empty() {
        let mut io_event = sync_progress.begin_io_event();
        #[cfg(feature = "bench")]
        let submit_started = durability_handler
            .as_deref()
            .is_some_and(|handler| handler.worker_critical_path_enabled())
            .then(Instant::now);
        let (submitted, submitted_at) = submit_staged_writes(
            staged,
            core,
            #[cfg(feature = "bench")]
            durability_handler.as_deref_mut(),
            &mut submit,
            || io_event.event_timestamp(),
        )?;
        #[cfg(feature = "bench")]
        if let Some(started) = submit_started
            && let Some(handler) = durability_handler.as_deref_mut()
        {
            handler.on_worker_sqe_submit(started.elapsed(), submitted);
        }
        io_event.set_event_at(submitted_at);
        io_event.record_write_submission(
            submitted as u64,
            core.inflight_group_count() as u64,
            core.outstanding_sqe_count() as u64,
        );
        ensure!(
            submitted > 0,
            "io_uring made no progress with staged WAL writes"
        );
    }

    Ok(())
}

#[cfg(not(feature = "bench"))]
fn flush_staged_writes_inner<B: WorkerBuffer>(
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    sync_progress: &WalSyncProgress,
    mut submit: impl FnMut() -> io::Result<usize>,
) -> Result<()> {
    while !staged.is_empty() {
        let mut io_event = sync_progress.begin_io_event();
        let (submitted, submitted_at) =
            submit_staged_writes(staged, core, &mut submit, || io_event.event_timestamp())?;
        io_event.set_event_at(submitted_at);
        io_event.record_write_submission(
            submitted as u64,
            core.inflight_group_count() as u64,
            core.outstanding_sqe_count() as u64,
        );
        ensure!(
            submitted > 0,
            "io_uring made no progress with staged WAL writes"
        );
    }

    Ok(())
}

#[cfg(feature = "bench")]
fn submit_staged_writes<'h, B: WorkerBuffer>(
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
    mut submit: impl FnMut() -> io::Result<usize>,
    mut timestamp: impl FnMut() -> Option<std::time::Instant>,
) -> Result<(usize, Option<std::time::Instant>)> {
    let record_timestamps = durability_handler
        .as_deref()
        .is_some_and(|handler| handler.worker_critical_path_enabled());
    let submit_started_at = record_timestamps.then(Instant::now);
    let mut submitted_at = None;
    let submitted = retry_interrupted(|| {
        let result = submit();
        if result.is_ok() {
            submitted_at = timestamp();
        }

        result
    })
    .context("failed to submit WAL writes to io_uring")?;
    let submit_done_at = record_timestamps.then(Instant::now);
    mark_submitted_prefix(
        submitted,
        staged,
        core,
        durability_handler,
        submit_started_at.zip(submit_done_at),
    )?;

    Ok((submitted, submitted_at))
}

fn wait_for_worker_progress(
    ring_fd: RawFd,
    wake: &WorkerWake,
    deadline: Option<Instant>,
    commands_pending: impl FnOnce() -> bool,
) -> io::Result<bool> {
    #[cfg(feature = "bench")]
    {
        let (_, reason) =
            wait_for_worker_progress_with_diagnostics(ring_fd, wake, deadline, commands_pending)?;
        Ok(matches!(
            reason,
            WorkerWaitWakeReason::Command
                | WorkerWaitWakeReason::Both
                | WorkerWaitWakeReason::ImmediateCommand
        ))
    }
    #[cfg(not(feature = "bench"))]
    {
        wait_for_worker_progress_impl(ring_fd, wake, deadline, commands_pending)
    }
}

#[cfg(feature = "bench")]
fn wait_for_worker_progress_with_diagnostics(
    ring_fd: RawFd,
    wake: &WorkerWake,
    deadline: Option<Instant>,
    commands_pending: impl FnOnce() -> bool,
) -> io::Result<(std::time::Duration, WorkerWaitWakeReason)> {
    let wait_started = Instant::now();
    wake.waiting_for_progress.store(true, Ordering::SeqCst);
    if commands_pending() {
        wake.waiting_for_progress.store(false, Ordering::SeqCst);
        return Ok((
            wait_started.elapsed(),
            WorkerWaitWakeReason::ImmediateCommand,
        ));
    }
    if let Some(deadline) = deadline
        && deadline <= Instant::now()
    {
        wake.waiting_for_progress.store(false, Ordering::SeqCst);
        return Ok((
            wait_started.elapsed(),
            WorkerWaitWakeReason::ImmediateDeadline,
        ));
    }

    let mut fds = [
        libc::pollfd {
            fd: ring_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let ready = loop {
        let timeout = match deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break Ok(());
                }
                let capped = remaining.min(std::time::Duration::from_secs(1));
                libc::timespec {
                    tv_sec: capped.as_secs() as libc::time_t,
                    tv_nsec: capped.subsec_nanos() as libc::c_long,
                }
            }
            None => libc::timespec {
                tv_sec: 1,
                tv_nsec: 0,
            },
        };
        // SAFETY: fds points to initialized pollfd entries, timeout is a valid
        // timespec, and ppoll does not retain either pointer.
        let ready = unsafe {
            libc::ppoll(
                fds.as_mut_ptr(),
                fds.len() as libc::nfds_t,
                &timeout,
                std::ptr::null(),
            )
        };
        if ready >= 0 {
            break Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            break Err(error);
        }
    };
    wake.waiting_for_progress.store(false, Ordering::SeqCst);
    ready?;
    if fds
        .iter()
        .any(|fd| fd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0)
    {
        return Err(io::Error::other("WAL worker progress fd failed"));
    }
    let ring_ready = fds[0].revents & libc::POLLIN != 0;
    let command_ready = fds[1].revents & libc::POLLIN != 0;
    if command_ready {
        wake.drain()?;
    }
    let reason = match (ring_ready, command_ready) {
        (true, true) => WorkerWaitWakeReason::Both,
        (true, false) => WorkerWaitWakeReason::RingCqe,
        (false, true) => WorkerWaitWakeReason::Command,
        (false, false) => WorkerWaitWakeReason::Timeout,
    };

    Ok((wait_started.elapsed(), reason))
}

#[cfg(not(feature = "bench"))]
fn wait_for_worker_progress_impl(
    ring_fd: RawFd,
    wake: &WorkerWake,
    deadline: Option<Instant>,
    commands_pending: impl FnOnce() -> bool,
) -> io::Result<bool> {
    wake.waiting_for_progress.store(true, Ordering::SeqCst);
    if commands_pending() {
        wake.waiting_for_progress.store(false, Ordering::SeqCst);
        return Ok(true);
    }
    if let Some(deadline) = deadline
        && deadline <= Instant::now()
    {
        wake.waiting_for_progress.store(false, Ordering::SeqCst);
        return Ok(false);
    }

    let mut fds = [
        libc::pollfd {
            fd: ring_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let ready = loop {
        let timeout = match deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break Ok(());
                }
                let capped = remaining.min(std::time::Duration::from_secs(1));
                libc::timespec {
                    tv_sec: capped.as_secs() as libc::time_t,
                    tv_nsec: capped.subsec_nanos() as libc::c_long,
                }
            }
            None => libc::timespec {
                tv_sec: 1,
                tv_nsec: 0,
            },
        };
        // A timeout is only a fallback if eventfd signaling fails after a
        // command was queued; normal progress is driven by readiness.
        // SAFETY: fds points to initialized pollfd entries, timeout is a valid
        // timespec, and ppoll does not retain either pointer.
        let ready = unsafe {
            libc::ppoll(
                fds.as_mut_ptr(),
                fds.len() as libc::nfds_t,
                &timeout,
                std::ptr::null(),
            )
        };
        if ready >= 0 {
            break Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            break Err(error);
        }
    };
    wake.waiting_for_progress.store(false, Ordering::SeqCst);
    ready?;
    if fds
        .iter()
        .any(|fd| fd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0)
    {
        return Err(io::Error::other("WAL worker progress fd failed"));
    }
    let command_ready = fds[1].revents & libc::POLLIN != 0;
    if command_ready {
        wake.drain()?;
    }

    Ok(command_ready)
}

#[cfg(not(feature = "bench"))]
fn submit_staged_writes<B: WorkerBuffer>(
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    mut submit: impl FnMut() -> io::Result<usize>,
    mut timestamp: impl FnMut() -> Option<std::time::Instant>,
) -> Result<(usize, Option<std::time::Instant>)> {
    let mut submitted_at = None;
    let submitted = retry_interrupted(|| {
        let result = submit();
        if result.is_ok() {
            submitted_at = timestamp();
        }

        result
    })
    .context("failed to submit WAL writes to io_uring")?;
    mark_submitted_prefix(submitted, staged, core)?;

    Ok((submitted, submitted_at))
}

#[cfg(feature = "bench")]
fn mark_submitted_prefix<'h, B: WorkerBuffer>(
    submitted: usize,
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
    mut durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
    submit_window: Option<(Instant, Instant)>,
) -> Result<()> {
    ensure!(
        submitted <= staged.len(),
        "io_uring submitted more WAL writes than the worker staged"
    );
    core.check_linked_prefix(staged, submitted)?;
    for _ in 0..submitted {
        let tag = staged
            .pop_front()
            .expect("validated submitted prefix remains staged");
        if let Some(handler) = durability_handler.as_deref_mut() {
            match tag.kind {
                WorkerSqeKind::FrontierWrite => {
                    #[cfg(feature = "bench")]
                    handler.on_durability_sqe_submitted_count(DurabilitySqeKind::FrontierWrite);
                    if let Some((submit_started_at, submit_done_at)) = submit_window {
                        handler.on_durability_sqe_submitted(
                            DurabilitySqeKind::FrontierWrite,
                            tag.token,
                            submit_started_at,
                            submit_done_at,
                        );
                    }
                }
                WorkerSqeKind::Fsync => {
                    #[cfg(feature = "bench")]
                    handler.on_durability_sqe_submitted_count(DurabilitySqeKind::Fsync);
                    if core.linked_pair.is_some() {
                        handler.on_linked_fsync_submitted();
                    }
                    if let Some((submit_started_at, submit_done_at)) = submit_window {
                        handler.on_durability_sqe_submitted(
                            DurabilitySqeKind::Fsync,
                            tag.token,
                            submit_started_at,
                            submit_done_at,
                        );
                    }
                }
                WorkerSqeKind::Data => {
                    let buffers = core.data_sqe_buffer_count(RequestId(tag.token));
                    handler.on_data_sqe_submitted(buffers);
                }
            }
        }
        core.mark_tag_submitted(tag)
            .map_err(|error| anyhow!("invalid WAL worker submission state: {error:?}"))?;
    }

    Ok(())
}

#[cfg(not(feature = "bench"))]
fn mark_submitted_prefix<B: WorkerBuffer>(
    submitted: usize,
    staged: &mut VecDeque<WorkerSqeTag>,
    core: &mut WorkerCore<B>,
) -> Result<()> {
    ensure!(
        submitted <= staged.len(),
        "io_uring submitted more WAL writes than the worker staged"
    );
    core.check_linked_prefix(staged, submitted)?;
    for _ in 0..submitted {
        let tag = staged
            .pop_front()
            .expect("validated submitted prefix remains staged");
        core.mark_tag_submitted(tag)
            .map_err(|error| anyhow!("invalid WAL worker submission state: {error:?}"))?;
    }

    Ok(())
}

pub(crate) fn drain_completions_into(ring: &mut io_uring::IoUring, out: &mut Vec<(u64, i32)>) {
    out.clear();
    out.extend(ring.completion().map(|cqe| (cqe.user_data(), cqe.result())));
}

pub(crate) fn drain_completions(ring: &mut io_uring::IoUring) -> Vec<(u64, i32)> {
    let mut out = Vec::new();
    drain_completions_into(ring, &mut out);
    out
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn process_completions<'h, B: WorkerBuffer>(
    completed: impl AsRef<[(u64, i32)]>,
    core: &mut WorkerCore<B>,
    buffer_pool: &ArrayQueue<B>,
    group_permits: &mut AHashMap<GroupId, GroupPermit>,
    completion_tx: &WorkerCompletionSender,
    slots: &GroupSlots,
    io_event: &WalIoEvent<'_>,
    durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
) -> Result<()> {
    let mut events_scratch = Vec::new();
    process_completions_impl(
        completed.as_ref(),
        core,
        buffer_pool,
        group_permits,
        completion_tx,
        slots,
        io_event,
        durability_handler,
        &mut events_scratch,
        #[cfg(feature = "bench")]
        None,
    )
}

#[cfg(feature = "bench")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn process_completions_with_cq_len<'h, B: WorkerBuffer>(
    completed: impl AsRef<[(u64, i32)]>,
    core: &mut WorkerCore<B>,
    buffer_pool: &ArrayQueue<B>,
    group_permits: &mut AHashMap<GroupId, GroupPermit>,
    completion_tx: &WorkerCompletionSender,
    slots: &GroupSlots,
    io_event: &WalIoEvent<'_>,
    durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
    cq_ring_len: Option<&dyn Fn() -> usize>,
) -> Result<()> {
    let mut events_scratch = Vec::new();
    process_completions_impl(
        completed.as_ref(),
        core,
        buffer_pool,
        group_permits,
        completion_tx,
        slots,
        io_event,
        durability_handler,
        &mut events_scratch,
        Some(cq_ring_len).flatten(),
    )
}

#[allow(clippy::too_many_arguments)]
fn process_completions_impl<'h, B: WorkerBuffer>(
    completed: &[(u64, i32)],
    core: &mut WorkerCore<B>,
    buffer_pool: &ArrayQueue<B>,
    group_permits: &mut AHashMap<GroupId, GroupPermit>,
    completion_tx: &WorkerCompletionSender,
    slots: &GroupSlots,
    io_event: &WalIoEvent<'_>,
    mut durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
    events_scratch: &mut Vec<WorkerEvent<B>>,
    #[cfg(feature = "bench")] cq_ring_len: Option<&dyn Fn() -> usize>,
) -> Result<()> {
    #[cfg(feature = "bench")]
    let cqe_count = completed.len() as u64;
    let mut batch = CompletionBatch {
        #[cfg(feature = "bench")]
        diagnostics: cqe_count != 0 && completion_cycle_diagnostics_enabled(),
        ..CompletionBatch::default()
    };
    let result = (|| {
        for &(user_data, cqe_result) in completed {
            let tag = WorkerSqeTag::decode(user_data)
                .map_err(|error| anyhow!("invalid WAL io_uring completion tag: {error:?}"))?;
            match tag.kind {
                WorkerSqeKind::Data => {
                    let request_id = RequestId(tag.token);
                    #[cfg(all(test, feature = "chaos-testing"))]
                    let cqe_result = if cqe_result >= 0 {
                        core.request_ticket_start(request_id)
                            .and_then(|ticket_start| {
                                crate::chaos::failpoint::parallel_wal_negative_cqe_result(
                                    ticket_start,
                                )
                                .or_else(|| {
                                    crate::chaos::failpoint::parallel_wal_short_cqe_result(
                                        ticket_start,
                                    )
                                })
                            })
                            .unwrap_or(cqe_result)
                    } else {
                        cqe_result
                    };
                    #[cfg(feature = "bench")]
                    let expected_write_len = core.data_sqe_expected_write_len(request_id);
                    if let Err(error) =
                        core.complete_write_into(request_id, cqe_result, events_scratch)
                    {
                        return Err(anyhow!(
                            "invalid or stale WAL io_uring completion: {error:?}"
                        ));
                    }
                    #[cfg(feature = "bench")]
                    if let Some(handler) = durability_handler.as_deref_mut() {
                        let succeeded = expected_write_len.is_some_and(|expected| {
                            cqe_result >= 0 && cqe_result as usize == expected
                        });
                        handler.on_data_cqe_completed(succeeded);
                    }
                    if core.poison_ticket.is_some() {
                        close_group_admission(slots);
                    }
                    process_worker_events(
                        events_scratch.drain(..),
                        buffer_pool,
                        group_permits,
                        completion_tx,
                        io_event,
                        &mut batch,
                        durability_handler.as_deref_mut(),
                    )?;
                }
                WorkerSqeKind::FrontierWrite | WorkerSqeKind::Fsync => {
                    #[cfg(feature = "bench")]
                    let _cpu_durability = cpu::enter(|s| &mut s.durability);
                    let completed_durability = core
                        .complete_durability_op(tag, cqe_result)
                        .map_err(|error| {
                            anyhow!("invalid or stale WAL durability completion: {error:?}")
                        })?;
                    if let Some(handler) = durability_handler.as_deref_mut() {
                        let (completed_durability, linked_sync) =
                            if let Some(pair) = &mut core.linked_pair {
                                let Some((head, tail)) = pair.collect(completed_durability)? else {
                                    continue;
                                };
                                core.linked_pair = None;
                                (head, Some(tail))
                            } else {
                                (completed_durability, None)
                            };
                        #[cfg(feature = "bench")]
                        let cq_len_if_enabled = if handler.worker_critical_path_enabled() {
                            handler.on_durability_cqe_reaped(
                                completed_durability.kind,
                                completed_durability.token,
                                Instant::now(),
                            );
                            cq_ring_len
                        } else {
                            None
                        };
                        #[cfg(feature = "bench")]
                        let next_op = handler.on_durability_terminal_with_cq_len(
                            DurabilityTerminal::Completed(completed_durability),
                            cq_len_if_enabled,
                        )?;
                        #[cfg(not(feature = "bench"))]
                        let next_op = handler.on_durability_terminal(
                            DurabilityTerminal::Completed(completed_durability),
                        )?;
                        let next_op = match linked_sync {
                            Some(sync) => finish_linked_sync(handler, next_op, sync)?,
                            None => next_op,
                        };
                        let op_id = next_op.identity();
                        if let Err(error) = core.apply_durability_next_op(next_op) {
                            if let Some((kind, token)) = op_id {
                                handler.on_durability_enqueue_failed(kind, token);
                            }
                            return Err(anyhow!(
                                "failed to enqueue follow-up WAL durability SQE: {error:?}"
                            ));
                        }
                    } else {
                        // U2.1 fallback when no durability state machine is attached:
                        // fail fast rather than silently discarding errors or short writes.
                        if completed_durability.result < 0 {
                            return Err(anyhow!(
                                "WAL durability {:?} (token {}) failed: {}",
                                completed_durability.kind,
                                completed_durability.token,
                                io::Error::from_raw_os_error(-completed_durability.result)
                            ));
                        }
                        if completed_durability.kind == DurabilitySqeKind::FrontierWrite
                            && completed_durability.result as usize
                                != completed_durability.write_len
                        {
                            return Err(anyhow!(
                                "WAL FRONTIER short write (token {}): expected {} bytes, wrote {}",
                                completed_durability.token,
                                completed_durability.write_len,
                                completed_durability.result
                            ));
                        }
                    }
                }
            }
        }

        Ok(())
    })();
    #[cfg(feature = "bench")]
    if batch.diagnostics
        && let Some(profile) = io_event.progress.profile()
    {
        profile.record_wal_worker_completion_cycle(
            cqe_count,
            batch.finished,
            batch.released,
            batch.needs_notification,
        );
    }
    // A delivery error must not strand completions already published to the direct queue.
    result.and(batch.flush(completion_tx))
}

#[cfg(feature = "bench")]
fn completion_cycle_diagnostics_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("TOYKV_BENCH_WAL_COMPLETION_CYCLES").is_some_and(|value| value == "1")
    })
}

#[derive(Default)]
struct CompletionBatch {
    needs_notification: bool,
    #[cfg(feature = "bench")]
    diagnostics: bool,
    #[cfg(feature = "bench")]
    finished: u64,
    #[cfg(feature = "bench")]
    released: u64,
}

impl CompletionBatch {
    fn flush(self, sender: &WorkerCompletionSender) -> Result<()> {
        if self.needs_notification {
            sender.notify_completion_queued()?;
        }
        Ok(())
    }
}

pub(crate) fn settle_durability_events<B: WorkerBuffer>(
    events: &[WorkerEvent<B>],
    handler: &mut dyn DurabilityCqeHandler<B>,
) -> Result<()> {
    for event in events {
        if let WorkerEvent::DurabilityCancelled { kind, token } = event {
            let next_op = handler.on_durability_terminal(DurabilityTerminal::Cancelled {
                kind: *kind,
                token: *token,
            })?;
            ensure!(
                matches!(next_op, DurabilityNextOp::None),
                "cancelled durability event cannot schedule follow-up SQE"
            );
        }
    }
    Ok(())
}

fn process_worker_events<'h, B: WorkerBuffer>(
    events: impl IntoIterator<Item = WorkerEvent<B>>,
    buffer_pool: &ArrayQueue<B>,
    group_permits: &mut AHashMap<GroupId, GroupPermit>,
    completion_tx: &WorkerCompletionSender,
    io_event: &WalIoEvent<'_>,
    batch: &mut CompletionBatch,
    mut durability_handler: Option<&mut (dyn DurabilityCqeHandler<B> + 'h)>,
) -> Result<()> {
    #[cfg(feature = "bench")]
    let mut pending_timeline = None;
    let mut first_delivery_error = None;
    for event in events {
        match event {
            WorkerEvent::BufferRetired(buffer) => {
                #[cfg(feature = "bench")]
                let _cpu_buffer_recycle = cpu::enter(|s| &mut s.buffer_recycle);
                #[cfg(feature = "bench")]
                cpu::count(|w| w.buffer_recycles += 1);
                buffer.retire(buffer_pool);
            }
            WorkerEvent::DurabilityCancelled { .. } => {}
            #[cfg(feature = "bench")]
            WorkerEvent::CompletionTimeline(timeline) => {
                pending_timeline = Some(*timeline);
            }
            WorkerEvent::GroupFinished(result) => {
                #[cfg(all(test, feature = "chaos-testing"))]
                let (result, injected_failure) = inject_parallel_wal_group_failure(result);

                io_event.record_group_completion(&result);
                let permit = group_permits.remove(&GroupId(result.group_id));
                #[cfg(feature = "bench")]
                if batch.diagnostics {
                    batch.finished += 1;
                    batch.released += u64::from(permit.is_some());
                }
                drop(permit);
                #[cfg(feature = "bench")]
                if let Some(timeline) = pending_timeline.take() {
                    debug_assert_eq!(timeline.group_id, result.group_id);
                    io_event.record_completion_timeline(timeline);
                    io_event.mark_completion_timeline_send_started(result.group_id);
                }
                let deliver = first_delivery_error.is_none()
                    || !completion_tx.fail_stop_after_delivery_error();
                if !deliver {
                    continue;
                }
                if let Some(handler) = durability_handler.as_deref_mut() {
                    handler.on_data_group_finished(&result)?;
                }
                let delivery_result = completion_tx.enqueue(result).map(|needs_notification| {
                    batch.needs_notification |= needs_notification;
                });
                #[cfg(all(test, feature = "chaos-testing"))]
                if delivery_result.is_ok() && injected_failure {
                    crate::chaos::failpoint::note_parallel_wal_injected_group_failure();
                }
                if let Err(error) = delivery_result {
                    first_delivery_error.get_or_insert(error);
                }
            }
        }
    }

    match first_delivery_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(all(test, feature = "chaos-testing"))]
fn inject_parallel_wal_group_failure(mut result: GroupWriteResult) -> (GroupWriteResult, bool) {
    let injected_failure =
        match crate::chaos::failpoint::parallel_wal_group_completion_error(result.tickets.start) {
            Some(error) => {
                result.error = Some(error);
                true
            }
            None => false,
        };

    (result, injected_failure)
}

fn fail_shutdown_reply(reply: &mut Option<Sender<Result<(), String>>>, reason: &str) {
    if let Some(reply) = reply.take() {
        let _ = reply.send(Err(reason.to_owned()));
    }
}

fn retry_interrupted<T>(mut operation: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match operation() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::{
        collections::VecDeque,
        fs::{File, OpenOptions},
        os::{
            fd::AsRawFd,
            unix::{fs::OpenOptionsExt, net::UnixStream},
        },
        path::Path,
        thread,
        time::Duration,
    };

    #[cfg(feature = "bench")]
    use super::SyncProgressSnapshot;
    use super::{
        DIRECT_IO_ALIGNMENT, DirectBuf, GroupId, GroupPermit, GroupSlots, GroupWriteResult,
        IoWorker, MAX_INFLIGHT_GROUPS, RequestId, SQE_KIND_SHIFT, SQE_TOKEN_MASK, SlotState,
        StagedSqe, WalSyncProgress, WorkerCommand, WorkerCompletionExitGuard,
        WorkerCompletionSender, WorkerCore, WorkerError, WorkerEvent, WorkerRebaseCursor,
        WorkerSqeKind, WorkerSqeTag, WorkerWake, WriteBuffer, WriteGroup, WriteGroupBuffers,
        close_group_admission, drain_completions, enqueue_group_command, fail_shutdown_reply,
        flush_staged_writes, process_completions, process_worker_events, retry_interrupted,
        wait_for_worker_progress,
    };
    use anyhow::{Context, Result, anyhow};
    use crossbeam_channel::bounded;
    use crossbeam_queue::ArrayQueue;
    use parking_lot::{Condvar, Mutex};

    fn cursor_completion_coordinator() -> anyhow::Result<(
        crate::wal::v8::parallel::WalV8ParallelCoordinator,
        crossbeam_channel::Receiver<()>,
    )> {
        use crate::{
            pitr::{ArchiveEpochId, ChainAnchor, SegmentId, TimelineId},
            wal::v8::{
                WAL_V8_HEADER_LEN,
                codec::{WAL_V8_FRAME_LEN, WalV8Header},
                parallel::{WalV8ParallelConfig, WalV8ParallelCoordinator, WalV8ProgressMode},
            },
        };

        let archive_epoch_id = ArchiveEpochId([0x22; 16]);
        let header = WalV8Header {
            timeline_id: TimelineId([0x11; 16]),
            archive_epoch_id,
            segment_id: SegmentId(7),
            predecessor: ChainAnchor::Genesis { archive_epoch_id },
            incarnation: [0x44; 16],
            flags: 0,
            lane_id: 0,
            lane_count: 0,
        };
        let coordinator = WalV8ParallelCoordinator::new(
            header,
            WalV8ParallelConfig {
                next_ticket: 0,
                next_data_offset: (WAL_V8_HEADER_LEN + WAL_V8_FRAME_LEN) as u64,
                last_commit_ts: 0,
                last_recorded_at: None,
                durable_prefix_digest: header.initial_prefix_digest()?,
                max_inflight_tickets: 1,
                max_inflight_bytes: 1024 * 1024,
                max_file_size: super::MAX_WAL_FILE_SIZE,
                progress_mode: WalV8ProgressMode::Cursor,
            },
        )?;
        let progress_tokens = coordinator
            .take_progress_token_receiver()?
            .ok_or_else(|| anyhow::anyhow!("Cursor coordinator did not create a progress token"))?;

        Ok((coordinator, progress_tokens))
    }

    fn direct_completion_result(group_id: u64, ticket: u64) -> GroupWriteResult {
        GroupWriteResult {
            group_id,
            tickets: ticket..ticket + 1,
            write_count: 1,
            write_bytes: DIRECT_IO_ALIGNMENT as u64,
            error: None,
        }
    }

    fn process_one_direct_completion(
        completion_sender: &WorkerCompletionSender,
        slots: &Arc<GroupSlots>,
        drops: &Arc<AtomicUsize>,
    ) -> anyhow::Result<()> {
        let group_id = GroupId(1);
        let mut group_permits = ahash::AHashMap::new();
        slots.active_groups.fetch_add(1, Ordering::AcqRel);
        group_permits.insert(
            group_id,
            GroupPermit {
                slots: Arc::clone(slots),
            },
        );

        let events = vec![
            WorkerEvent::BufferRetired(DropProbe::new(DIRECT_IO_ALIGNMENT, Arc::clone(drops))),
            WorkerEvent::GroupFinished(direct_completion_result(group_id.0, 1)),
        ];
        let sync_progress = WalSyncProgress::default();
        let io_event = sync_progress.begin_io_event();
        let mut batch = super::CompletionBatch::default();
        let result = process_worker_events(
            events,
            &ArrayQueue::new(1),
            &mut group_permits,
            completion_sender,
            &io_event,
            &mut batch,
            None,
        );
        result.and(batch.flush(completion_sender))
    }

    fn finish_failed_direct_worker(
        coordinator: &crate::wal::v8::parallel::WalV8ParallelCoordinator,
        slots: &Arc<GroupSlots>,
        mut exit_guard: WorkerCompletionExitGuard,
    ) {
        // run_worker fences admission and cleans up queued groups before the
        // thread-level guard publishes the terminal coordinator failure.
        close_group_admission(slots);
        coordinator
            .worker_completion_handle()
            .worker_failed_after_cleanup();
        exit_guard.failure_reported();
        drop(exit_guard);
    }

    struct DropProbe {
        bytes: Box<[u8]>,
        drops: Arc<AtomicUsize>,
    }

    impl DropProbe {
        fn new(len: usize, drops: Arc<AtomicUsize>) -> Self {
            Self {
                bytes: vec![0; len].into_boxed_slice(),
                drops,
            }
        }

        fn new_filled(len: usize, fill: u8, drops: Arc<AtomicUsize>) -> Self {
            Self {
                bytes: vec![fill; len].into_boxed_slice(),
                drops,
            }
        }
    }

    impl super::WorkerBuffer for DropProbe {
        fn as_ptr(&self) -> *const u8 {
            self.bytes.as_ptr()
        }

        fn len(&self) -> usize {
            self.bytes.len()
        }

        fn cap(&self) -> usize {
            self.bytes.len()
        }

        fn retire(self, _pool: &ArrayQueue<Self>) {}
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn make_group(
        tickets: std::ops::Range<u64>,
        file_offset: u64,
        write_count: usize,
        len: usize,
        drops: &Arc<AtomicUsize>,
    ) -> WriteGroup<DropProbe> {
        make_group_with_capacity(tickets, file_offset, write_count, len, len, drops)
    }

    fn make_group_with_capacity(
        tickets: std::ops::Range<u64>,
        file_offset: u64,
        write_count: usize,
        write_len: usize,
        allocation_len: usize,
        drops: &Arc<AtomicUsize>,
    ) -> WriteGroup<DropProbe> {
        let writes: Vec<_> = (0..write_count)
            .map(|index| {
                WriteBuffer::new(
                    DropProbe::new(allocation_len, Arc::clone(drops)),
                    file_offset + (index * write_len) as u64,
                    write_len,
                )
            })
            .collect();

        WriteGroup::new(tickets, writes).expect("valid group")
    }

    fn submitted_ids(core: &mut WorkerCore<DropProbe>, available: usize) -> Vec<RequestId> {
        let submissions = core.stage_writes(available).expect("stage writes");
        let request_ids = submissions
            .iter()
            .map(|submission| {
                assert!(!submission.buffer_ptr.is_null());
                let _identity = (submission.group_id, submission.buffer_id);

                submission.request_id
            })
            .collect::<Vec<_>>();
        for request_id in &request_ids {
            core.mark_submitted(*request_id)
                .expect("submit staged write");
        }

        request_ids
    }

    fn take_group_result(events: Vec<WorkerEvent<DropProbe>>) -> GroupWriteResult {
        events
            .into_iter()
            .find_map(|event| match event {
                WorkerEvent::GroupFinished(result) => Some(result),
                WorkerEvent::BufferRetired(buffer) => {
                    drop(buffer);
                    None
                }
                WorkerEvent::DurabilityCancelled { .. } => None,
                #[cfg(feature = "bench")]
                WorkerEvent::CompletionTimeline(_) => None,
            })
            .expect("group completion event")
    }

    #[test]
    fn one_write_group_stays_inline_and_multiple_writes_spill() {
        let mut single = WriteGroupBuffers::with_capacity(1);
        single.push(WriteBuffer::new(1_u8, 0, DIRECT_IO_ALIGNMENT));
        assert_eq!(single.len(), 1);
        assert_eq!(single.rest.capacity(), 0);
        assert_eq!(single.first().map(|write| write.file_offset), Some(0));
        assert_eq!(single.last().map(|write| write.file_offset), Some(0));

        let mut multiple = WriteGroupBuffers::with_capacity(3);
        for offset in [0, 4096, 8192] {
            multiple.push(WriteBuffer::new(1_u8, offset, DIRECT_IO_ALIGNMENT));
        }
        assert_eq!(multiple.len(), 3);
        assert!(multiple.rest.capacity() >= 2);
        assert_eq!(
            multiple
                .iter()
                .map(|write| write.file_offset)
                .collect::<Vec<_>>(),
            [0, 4096, 8192]
        );
    }

    fn io_uring_unavailable(error: &anyhow::Error) -> bool {
        error.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .and_then(|error| error.raw_os_error())
                .is_some_and(|code| matches!(code, libc::EPERM | libc::ENOMEM | libc::ENOSYS))
        })
    }

    fn check_io_worker_writes_groups(async_write_min_bytes: Option<usize>) {
        let base =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-opt/async-dispatch-tests");
        std::fs::create_dir_all(&base).expect("create local test directory");
        let directory = tempfile::tempdir_in(base).expect("create temporary directory");
        let path = directory.path().join("wal");
        let first_len = async_write_min_bytes.map_or(4096, |minimum| minimum + 4096);
        File::create(&path)
            .expect("create buffered WAL file")
            .set_len(first_len as u64 + 4096)
            .expect("size WAL file");
        let file = File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
            .expect("open direct WAL handle");
        let buffer_pool = Arc::new(super::ArrayQueue::<DirectBuf>::new(4));
        let worker = match IoWorker::spawn(Arc::new(file), buffer_pool, async_write_min_bytes) {
            Ok(worker) => worker,
            Err(error) if io_uring_unavailable(&error) => {
                eprintln!("skipping test (io_uring unavailable): {error:#}");
                return;
            }
            Err(error) => panic!("failed to start WAL I/O worker: {error:#}"),
        };

        let mut first_buffer = DirectBuf::new(first_len);
        first_buffer.as_mut_slice().fill(0xa1);
        first_buffer.set_len(first_len);
        let mut second_buffer = DirectBuf::new(4096);
        second_buffer.as_mut_slice().fill(0xb2);
        second_buffer.set_len(4096);
        worker
            .submit_group(
                WriteGroup::new(0..1, vec![WriteBuffer::new(first_buffer, 0, first_len)])
                    .expect("build first group"),
            )
            .expect("submit first group");
        worker
            .submit_group(
                WriteGroup::new(
                    1..2,
                    vec![WriteBuffer::new(second_buffer, first_len as u64, 4096)],
                )
                .expect("build second group"),
            )
            .expect("submit second group");

        let first_result = worker
            .completions()
            .recv_timeout(Duration::from_secs(5))
            .expect("first group completion");
        let second_result = worker
            .completions()
            .recv_timeout(Duration::from_secs(5))
            .expect("second group completion");
        assert_eq!(first_result.error, None);
        assert_eq!(second_result.error, None);
        let mut completed = [
            (first_result.tickets.start, first_result.write_bytes),
            (second_result.tickets.start, second_result.write_bytes),
        ];
        completed.sort_unstable();
        assert_eq!(completed, [(0, first_len as u64), (1, 4096)]);
        worker.close().expect("close worker");

        let bytes = std::fs::read(path).expect("read WAL contents");
        assert!(bytes[..first_len].iter().all(|byte| *byte == 0xa1));
        assert!(bytes[first_len..].iter().all(|byte| *byte == 0xb2));
    }

    #[test]
    fn io_worker_writes_groups_through_its_owned_ring() {
        check_io_worker_writes_groups(None);
    }

    #[test]
    fn io_worker_forces_large_writes_async_beside_ordinary_small_writes() {
        check_io_worker_writes_groups(Some(64 * 1024));
    }

    #[cfg(all(feature = "chaos-testing", target_os = "linux"))]
    #[test]
    fn failpoint_relay_worker_reports_cqe_errors_and_closes_after_rejection() -> anyhow::Result<()>
    {
        use crate::chaos::failpoint::{
            FailScenario, parallel_wal_injected_negative_cqe_count,
            parallel_wal_injected_short_cqe_count, reset_parallel_wal_failure_test_counters,
        };

        for (failpoint, expected_error) in [
            ("parallel_wal.negative_cqe", "io_uring write failed"),
            ("parallel_wal.short_cqe", "short io_uring write"),
        ] {
            let _scenario = FailScenario::setup();
            reset_parallel_wal_failure_test_counters();
            fail::cfg(failpoint, "return").map_err(anyhow::Error::msg)?;

            let parent =
                Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-opt/worker-cqe-failures");
            std::fs::create_dir_all(&parent)?;
            let directory = tempfile::tempdir_in(parent)?;
            let path = directory.path().join("wal");
            File::create(&path)?.set_len((3 * DIRECT_IO_ALIGNMENT) as u64)?;
            let file = File::options()
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT)
                .open(&path)?;
            let buffer_pool = Arc::new(super::ArrayQueue::<DirectBuf>::new(4));
            let mut worker = match IoWorker::spawn(Arc::new(file), buffer_pool, None) {
                Ok(worker) => worker,
                Err(error) if io_uring_unavailable(&error) => {
                    eprintln!("skipping test (io_uring unavailable): {error:#}");
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            let completions = worker.take_completions();

            for ticket in 0..2_u64 {
                let mut buffer = DirectBuf::new(DIRECT_IO_ALIGNMENT);
                buffer.as_mut_slice().fill(0x40 + ticket as u8);
                buffer.set_len(DIRECT_IO_ALIGNMENT);
                let group = WriteGroup::new(
                    ticket..ticket + 1,
                    vec![WriteBuffer::new(
                        buffer,
                        ticket * DIRECT_IO_ALIGNMENT as u64,
                        DIRECT_IO_ALIGNMENT,
                    )],
                )
                .map_err(|error| anyhow::anyhow!("invalid test WAL group: {error:?}"))?;
                worker.submit_group(group)?;
            }

            let mut results = Vec::with_capacity(2);
            for _ in 0..2 {
                results.push(
                    completions
                        .recv_timeout(Duration::from_secs(5))
                        .map_err(anyhow::Error::msg)?,
                );
            }
            results.sort_unstable_by_key(|result| result.tickets.start);
            assert_eq!(results[0].tickets, 0..1);
            assert_eq!(results[0].error, None);
            assert_eq!(results[1].tickets, 1..2);
            assert!(
                results[1]
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains(expected_error)),
                "unexpected ticket 1 completion: {:?}",
                results[1]
            );
            assert_eq!(worker.active_group_count_for_test(), 0);
            assert!(
                worker
                    .submit_group(
                        WriteGroup::new(
                            2..3,
                            vec![WriteBuffer::new(
                                DirectBuf::new(DIRECT_IO_ALIGNMENT),
                                2 * DIRECT_IO_ALIGNMENT as u64,
                                DIRECT_IO_ALIGNMENT,
                            )],
                        )
                        .map_err(|error| {
                            anyhow::anyhow!("invalid rejected test WAL group: {error:?}")
                        })?
                    )
                    .is_err(),
                "a poisoned Relay worker must reject later submissions"
            );
            worker.close()?;

            if failpoint == "parallel_wal.negative_cqe" {
                assert_eq!(parallel_wal_injected_negative_cqe_count(), 1);
                assert_eq!(parallel_wal_injected_short_cqe_count(), 0);
            } else {
                assert_eq!(parallel_wal_injected_negative_cqe_count(), 0);
                assert_eq!(parallel_wal_injected_short_cqe_count(), 1);
            }
        }

        Ok(())
    }

    #[test]
    fn worker_stages_two_groups_before_waiting_for_either_group() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 2, 4096, &drops))
            .expect("enqueue first group");
        core.enqueue(make_group(1..2, 12_288, 2, 4096, &drops))
            .expect("enqueue second group");

        let requests = submitted_ids(&mut core, 256);

        assert_eq!(requests.len(), 4);
        assert_eq!(core.inflight_group_count(), 2);
        assert_eq!(core.outstanding_sqe_count(), 4);

        for request_id in requests.into_iter().rev() {
            let events = core
                .complete_write(request_id, 4096)
                .expect("complete full-length write");
            for event in events {
                if let WorkerEvent::BufferRetired(buffer) = event {
                    drop(buffer);
                }
            }
        }
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 4);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn completion_timeline_requires_a_sampled_wal_ticket() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        let unsampled = WriteGroup::new(
            1..2,
            vec![WriteBuffer::new(
                DropProbe::new(4096, Arc::clone(&drops)),
                0,
                4096,
            )],
        )
        .expect("build unsampled group");
        let unsampled_id = core.enqueue(unsampled).expect("enqueue unsampled group");
        core.sample_completion_timeline(unsampled_id, 128);
        assert!(
            core.groups
                .get(&unsampled_id)
                .unwrap()
                .completion_timeline
                .is_none()
        );

        let frame_ready_at = std::time::Instant::now();
        let sampled = WriteGroup::new(
            128..129,
            vec![
                WriteBuffer::new(DropProbe::new(4096, Arc::clone(&drops)), 4096, 4096)
                    .with_ticket_timeline(128, frame_ready_at),
            ],
        )
        .expect("build sampled group");
        let sampled_id = core.enqueue(sampled).expect("enqueue sampled group");
        core.sample_completion_timeline(sampled_id, 128);
        let timeline = core
            .groups
            .get(&sampled_id)
            .unwrap()
            .completion_timeline
            .as_ref()
            .expect("sampled ticket has a completion timeline");
        assert_eq!(timeline.sampled_ticket, Some(128));
        assert_eq!(timeline.frame_ready_at, Some(frame_ready_at));
    }

    #[test]
    fn worker_can_stage_v8_groups_in_ticket_order_independent_arrival_order() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .expect("enqueue ready successor ticket first");
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue delayed head ticket second");

        let requests = submitted_ids(&mut core, 256);
        assert_eq!(requests.len(), 2);
        assert_eq!(core.inflight_group_count(), 2);

        let mut results = Vec::new();
        for request_id in requests.into_iter().rev() {
            for event in core
                .complete_write(request_id, 4096)
                .expect("complete full-length out-of-order write")
            {
                match event {
                    WorkerEvent::BufferRetired(buffer) => drop(buffer),
                    WorkerEvent::DurabilityCancelled { .. } => {}
                    WorkerEvent::GroupFinished(result) => results.push(result),
                    #[cfg(feature = "bench")]
                    WorkerEvent::CompletionTimeline(_) => {}
                }
            }
        }
        results.sort_by_key(|result| result.tickets.start);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].tickets, 0..1);
        assert_eq!(results[1].tickets, 1..2);
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 2);
    }

    #[test]
    fn worker_rejects_overlapping_v8_groups_when_ordering_is_relaxed() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .expect("enqueue first group");
        assert!(matches!(
            core.enqueue(make_group(1..2, 12_288, 1, 4096, &drops)),
            Err(WorkerError::DuplicateGroup)
        ));
        assert!(matches!(
            core.enqueue(make_group(0..1, 8192, 1, 4096, &drops)),
            Err(WorkerError::InvalidWriteRange)
        ));
        assert_eq!(core.group_count(), 1);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn arrival_leading_frontier_is_a_gap_between_data_writes() {
        use crate::wal::v8::arrival::{Counters, Durability, Probe};

        let drops = Arc::new(AtomicUsize::new(0));
        let group = WriteGroup::new_with_frontiers(
            1..2,
            vec![WriteBuffer::new(DropProbe::new(4096, drops), 8192, 4096)],
            4096..12288,
            &[4096],
        )
        .expect("valid leading FRONTIER");
        let counters = Counters::default();
        let mut probe = Probe::default();
        assert!(probe.stage(Durability::Idle, 1, true, 4096, &counters));
        probe.enqueue(group.first_data_offset(), &counters);
        let row = counters.snapshot().idle;
        assert_eq!(row.offset_gap, 1);
        assert_eq!(row.contiguous_ns_hist, [0; 9]);
    }

    #[test]
    fn worker_accepts_data_groups_split_by_multiple_frontier_frames() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue the first DATA ticket");

        let split_group = WriteGroup::new_with_frontiers(
            1..3,
            vec![
                WriteBuffer::new(DropProbe::new(4096, Arc::clone(&drops)), 8192, 4096),
                WriteBuffer::new(DropProbe::new(4096, Arc::clone(&drops)), 20_480, 4096),
            ],
            8192..24_576,
            &[12_288, 16_384],
        )
        .expect("build DATA group across two reserved FRONTIER frames");
        core.enqueue(split_group)
            .expect("enqueue DATA group after the prior physical allocation");

        let requests = submitted_ids(&mut core, 256);
        assert_eq!(requests.len(), 3);

        let mut results = Vec::new();
        for request_id in requests.into_iter().rev() {
            for event in core
                .complete_write(request_id, 4096)
                .expect("complete full-length DATA write")
            {
                match event {
                    WorkerEvent::BufferRetired(buffer) => drop(buffer),
                    WorkerEvent::DurabilityCancelled { .. } => {}
                    WorkerEvent::GroupFinished(result) => results.push(result),
                    #[cfg(feature = "bench")]
                    WorkerEvent::CompletionTimeline(_) => {}
                }
            }
        }
        results.sort_by_key(|result| result.tickets.start);

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].tickets, 0..1);
        assert_eq!(results[0].write_bytes, 4096);
        assert_eq!(results[1].tickets, 1..3);
        assert_eq!(results[1].write_count, 2);
        assert_eq!(results[1].write_bytes, 8192);
        assert_eq!(core.next_file_offset, Some(24_576));
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 3);
    }

    #[test]
    fn worker_rejects_unreserved_frontier_gaps_in_v7_group() {
        let drops = Arc::new(AtomicUsize::new(0));
        let result = WriteGroup::new_with_frontiers(
            0..2,
            vec![
                WriteBuffer::new(DropProbe::new(4096, Arc::clone(&drops)), 4096, 4096),
                WriteBuffer::new(DropProbe::new(4096, Arc::clone(&drops)), 16_384, 4096),
            ],
            4096..20_480,
            &[12_288],
        );

        assert!(matches!(result, Err(super::WorkerError::InvalidWriteRange)));
        assert_eq!(drops.load(Ordering::Acquire), 2);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sync_progress_records_frontiers_and_write_activity_during_sync() {
        let progress = WalSyncProgress::default();
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        profile.set_wal_sync_diagnostics_enabled(true);
        progress.set_profile(Arc::clone(&profile));

        // The later group finishes first. It must not move the contiguous
        // written frontier past the unresolved first group.
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 1,
                tickets: 1..2,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            false,
            Some(std::time::Instant::now()),
        );
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 0,
                tickets: 0..1,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            false,
            Some(std::time::Instant::now()),
        );

        let sync_start = progress.begin_sync(2, 0);
        // Snapshot preparation happens before the syscall window and must not
        // inflate its activity counts.
        progress.record_write_submission(1, 1, 1, false, None);
        progress.start_sync_activity();
        let syscall_started_at = std::time::Instant::now();
        let event_at = std::time::Instant::now();
        progress.record_write_submission(1, 1, 1, true, Some(event_at));
        progress.record_write_completions(1, true, Some(event_at));
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 2,
                tickets: 2..3,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            true,
            Some(event_at),
        );
        let (sync_end, finished_at) =
            progress.finish_sync(Some(syscall_started_at), Some(std::time::Instant::now()));

        assert!(finished_at.is_some());
        assert_eq!(sync_start.written_frontier_start, 2);
        assert_eq!(sync_start.groups_covered, 2);
        assert_eq!(sync_end.written_frontier_end, 3);
        assert_eq!(sync_end.write_sqes_submitted, 1);
        assert_eq!(sync_end.write_cqes_completed, 1);
        assert_eq!(sync_end.groups_completed, 1);

        // Events observed after the sync window closes must not be attributed
        // to that fdatasync, even if they arrive before the snapshot is read.
        progress.record_write_submission(1, 1, 1, false, None);
        progress.record_write_completions(1, false, None);
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 3,
                tickets: 3..4,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            false,
            Some(std::time::Instant::now()),
        );
        let next_sync = progress.begin_sync(4, 0);
        progress.start_sync_activity();
        let syscall_started_at = std::time::Instant::now();
        let (after_sync, _) =
            progress.finish_sync(Some(syscall_started_at), Some(std::time::Instant::now()));
        assert_eq!(next_sync.groups_covered, 4);
        assert_eq!(after_sync.write_sqes_submitted, 0);
        assert_eq!(after_sync.write_cqes_completed, 0);
        assert_eq!(after_sync.groups_completed, 0);

        let profile = profile.snapshot();
        assert_eq!(profile.wal_inflight_groups_max, 1);
        assert_eq!(profile.wal_outstanding_write_sqes_max, 1);
        assert_eq!(profile.wal_cqe_count, 2);
        assert_eq!(profile.wal_commit_groups, 4);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sync_progress_keeps_aggregate_metrics_without_detailed_diagnostics() {
        let progress = WalSyncProgress::default();
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        progress.set_profile(Arc::clone(&profile));
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 0,
                tickets: 0..1,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            false,
            Some(std::time::Instant::now()),
        );

        let sync_start = progress.begin_sync(1, 0);
        progress.start_sync_activity();
        let syscall_started_at = std::time::Instant::now();
        progress.record_write_submission(1, 1, 1, false, None);
        progress.record_write_completions(1, false, None);
        let (sync_end, finished_at) =
            progress.finish_sync(Some(syscall_started_at), Some(std::time::Instant::now()));

        assert_eq!(sync_start, SyncProgressSnapshot::default());
        assert_eq!(sync_end, SyncProgressSnapshot::default());
        assert!(finished_at.is_some());

        let profile = profile.snapshot();
        assert_eq!(profile.wal_commit_groups, 1);
        assert_eq!(profile.wal_inflight_groups_max, 1);
        assert_eq!(profile.wal_outstanding_write_sqes_max, 1);
        assert_eq!(profile.wal_cqe_count, 1);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sync_progress_retires_diagnostic_groups_at_durable_frontier() {
        let progress = WalSyncProgress::default();
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        profile.set_wal_sync_diagnostics_enabled(true);
        progress.set_profile(profile);
        progress.initialize_frontiers(10);

        for (group_id, tickets) in [(0, 10..11), (1, 11..12), (2, 12..13)] {
            progress.record_group_completion(
                &GroupWriteResult {
                    group_id,
                    tickets,
                    write_count: 1,
                    write_bytes: 4096,
                    error: None,
                },
                false,
                Some(std::time::Instant::now()),
            );
        }
        assert_eq!(progress.state.lock().completed_groups.len(), 3);

        progress.mark_durable(12);

        let state = progress.state.lock();
        assert_eq!(state.completed_groups.len(), 1);
        assert!(state.completed_groups.contains_key(&12));
        assert_eq!(state.durable_frontier, 12);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sync_finish_waits_for_tagged_io_event_accounting() {
        let progress = Arc::new(WalSyncProgress::default());
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        profile.set_wal_sync_diagnostics_enabled(true);
        progress.set_profile(profile);

        progress.begin_sync(1, 0);
        progress.start_sync_activity();
        let syscall_started_at = std::time::Instant::now();
        let io_event = progress.begin_io_event();
        assert!(io_event.during_sync());
        let operation_at = std::time::Instant::now();

        let finish_progress = Arc::clone(&progress);
        let finish = thread::spawn(move || {
            finish_progress.finish_sync(Some(syscall_started_at), Some(std::time::Instant::now()))
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while progress.sync_active.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "sync finish did not close the event window"
            );
            thread::yield_now();
        }

        // The operation happened during sync but metrics were delayed. Finish
        // waits for the tag and uses the operation timestamp, not accounting time.
        progress.record_write_submission(1, 1, 1, io_event.during_sync(), Some(operation_at));
        progress.record_write_completions(1, io_event.during_sync(), Some(operation_at));
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 0,
                tickets: 0..1,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            io_event.during_sync(),
            Some(operation_at),
        );
        drop(io_event);

        let (snapshot, _) = finish.join().expect("sync finish thread");
        assert_eq!(snapshot.write_sqes_submitted, 1);
        assert_eq!(snapshot.write_cqes_completed, 1);
        assert_eq!(snapshot.groups_completed, 1);
        assert_eq!(snapshot.written_frontier_end, 1);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sync_finish_excludes_io_that_runs_after_the_sync_window() {
        let progress = Arc::new(WalSyncProgress::default());
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        profile.set_wal_sync_diagnostics_enabled(true);
        progress.set_profile(profile);

        progress.begin_sync(1, 0);
        progress.start_sync_activity();
        let syscall_started_at = std::time::Instant::now();
        let io_event = progress.begin_io_event();
        assert!(io_event.during_sync());

        let finished_at = std::time::Instant::now();
        let finish_progress = Arc::clone(&progress);
        let finish = thread::spawn(move || {
            finish_progress.finish_sync(Some(syscall_started_at), Some(finished_at))
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while progress.sync_active.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "sync finish did not close the event window"
            );
            thread::yield_now();
        }

        // The old tag is still true, but the actual operation timestamp is
        // after fdatasync returned and must not be counted in its observation.
        let operation_at = std::time::Instant::now();
        progress.record_write_submission(1, 1, 1, io_event.during_sync(), Some(operation_at));
        progress.record_write_completions(1, io_event.during_sync(), Some(operation_at));
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 0,
                tickets: 0..1,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            io_event.during_sync(),
            Some(operation_at),
        );
        drop(io_event);

        let (snapshot, _) = finish.join().expect("sync finish thread");
        assert_eq!(snapshot.write_sqes_submitted, 0);
        assert_eq!(snapshot.write_cqes_completed, 0);
        assert_eq!(snapshot.groups_completed, 0);
        assert_eq!(snapshot.written_frontier_end, 0);
    }

    #[cfg(feature = "bench")]
    #[test]
    fn sync_finish_excludes_io_between_window_setup_and_syscall_start() {
        let progress = WalSyncProgress::default();
        let profile = Arc::new(crate::mem_table::WriteProfile::default());
        profile.set_wal_sync_diagnostics_enabled(true);
        progress.set_profile(profile);

        progress.begin_sync(1, 0);
        progress.start_sync_activity();
        let io_event = progress.begin_io_event();
        assert!(io_event.during_sync());
        let operation_at = std::time::Instant::now();
        progress.record_write_submission(1, 1, 1, io_event.during_sync(), Some(operation_at));
        progress.record_write_completions(1, io_event.during_sync(), Some(operation_at));
        progress.record_group_completion(
            &GroupWriteResult {
                group_id: 0,
                tickets: 0..1,
                write_count: 1,
                write_bytes: 4096,
                error: None,
            },
            io_event.during_sync(),
            Some(operation_at),
        );
        drop(io_event);

        let syscall_started_at = std::time::Instant::now();
        let (snapshot, _) =
            progress.finish_sync(Some(syscall_started_at), Some(std::time::Instant::now()));

        assert_eq!(snapshot.written_frontier_start, 1);
        assert_eq!(snapshot.written_frontier_end, 1);
        assert_eq!(snapshot.write_sqes_submitted, 0);
        assert_eq!(snapshot.write_cqes_completed, 0);
        assert_eq!(snapshot.groups_completed, 0);
    }

    #[test]
    fn worker_bounds_thirty_two_groups_and_256_outstanding_sqes() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        let bytes_per_group = 17 * 4096;
        for group_index in 0..32 {
            core.enqueue(make_group(
                group_index..group_index + 1,
                4096 + group_index * bytes_per_group,
                17,
                4096,
                &drops,
            ))
            .expect("enqueue group within in-flight limit");
        }
        assert!(matches!(
            core.enqueue(make_group(
                32..33,
                4096 + 32 * bytes_per_group,
                1,
                4096,
                &drops
            )),
            Err(WorkerError::TooManyGroups)
        ));

        let first_wave = submitted_ids(&mut core, 512);
        assert_eq!(first_wave.len(), 256);
        assert_eq!(core.group_count(), 32);
        assert_eq!(core.inflight_group_count(), 32);
        assert_eq!(core.outstanding_sqe_count(), 256);
        assert!(core.stage_writes(1).expect("ring at capacity").is_empty());

        for request_id in first_wave {
            for event in core
                .complete_write(request_id, 4096)
                .expect("complete first wave")
            {
                if let WorkerEvent::BufferRetired(buffer) = event {
                    drop(buffer);
                }
            }
        }

        let second_wave = submitted_ids(&mut core, 256);
        assert_eq!(second_wave.len(), 256);
        assert_eq!(core.inflight_group_count(), 32);
        assert_eq!(core.outstanding_sqe_count(), 256);
        for request_id in second_wave {
            for event in core
                .complete_write(request_id, 4096)
                .expect("complete second wave")
            {
                if let WorkerEvent::BufferRetired(buffer) = event {
                    drop(buffer);
                }
            }
        }

        let third_wave = submitted_ids(&mut core, 256);
        assert_eq!(third_wave.len(), 32);
        assert_eq!(core.inflight_group_count(), 32);
        assert_eq!(core.outstanding_sqe_count(), 32);
        for request_id in third_wave {
            for event in core
                .complete_write(request_id, 4096)
                .expect("complete third wave")
            {
                if let WorkerEvent::BufferRetired(buffer) = event {
                    drop(buffer);
                }
            }
        }

        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 32 * 17 + 1);
    }

    #[test]
    fn oversized_buffer_retires_before_the_rest_of_its_group() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group_with_capacity(
            0..1,
            4096,
            2,
            240 * 1024 * 1024,
            4096,
            &drops,
        ))
        .expect("enqueue oversized group");
        let requests = submitted_ids(&mut core, 256);

        let events = core
            .complete_write(requests[0], 240 * 1024 * 1024)
            .expect("complete first write");
        let mut retired = 0;
        let mut group_finished = false;
        for event in events {
            match event {
                WorkerEvent::BufferRetired(buffer) => {
                    retired += 1;
                    drop(buffer);
                }
                WorkerEvent::DurabilityCancelled { .. } => {}
                WorkerEvent::GroupFinished(_) => group_finished = true,
                #[cfg(feature = "bench")]
                WorkerEvent::CompletionTimeline(_) => {}
            }
        }

        assert_eq!(retired, 1);
        assert!(!group_finished);
        assert_eq!(drops.load(Ordering::Acquire), 1);
        assert_eq!(core.outstanding_sqe_count(), 1);

        let events = core
            .complete_write(requests[1], 240 * 1024 * 1024)
            .expect("complete second write");
        let result = take_group_result(events);
        assert_eq!(result.error, None);
        assert_eq!(drops.load(Ordering::Acquire), 2);
    }

    #[test]
    fn ambiguous_submission_close_error_and_drop_do_not_free_kernel_owned_buffer() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group_with_capacity(
            0..1,
            4096,
            1,
            240 * 1024 * 1024,
            4096,
            &drops,
        ))
        .expect("enqueue oversized group");
        let staged = core.stage_writes(1).expect("stage oversized write");
        let request_id = staged[0].request_id;
        let events = core.mark_ambiguous(&[request_id]).expect("mark ambiguous");
        assert!(events.is_empty());

        assert!(matches!(
            core.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        drop(core);

        assert_eq!(drops.load(Ordering::Acquire), 0);
    }

    #[test]
    fn missing_cqe_blocks_close_until_matching_completion_retires_buffer() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue group");
        let requests = submitted_ids(&mut core, 1);

        assert_eq!(core.outstanding_sqe_count(), 1);
        assert!(matches!(
            core.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        assert_eq!(drops.load(Ordering::Acquire), 0);

        let events = core
            .complete_write(requests[0], 4096)
            .expect("matching CQE retires the outstanding request");
        for event in events {
            if let WorkerEvent::BufferRetired(buffer) = event {
                drop(buffer);
            }
        }

        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 1);
        assert!(core.close().is_ok());
    }

    #[test]
    fn partial_submission_keeps_unsubmitted_sqe_staged_without_resubmitting_it() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 2, 4096, &drops))
            .expect("enqueue group");
        let staged = core.stage_writes(2).expect("stage two writes");

        core.mark_submitted(staged[0].request_id)
            .expect("submit partial prefix");
        assert_eq!(core.outstanding_sqe_count(), 1);
        assert_eq!(core.staged_sqes, 1);
        assert!(core.stage_writes(2).expect("stage remaining").is_empty());

        core.mark_submitted(staged[1].request_id)
            .expect("submit remaining SQE");
        assert_eq!(core.outstanding_sqe_count(), 2);

        // The test has verified submission accounting. Deliver the matching
        // CQEs so the mock worker can retire its buffers instead of leaking
        // kernel-owned allocations when Core is dropped.
        for submission in staged {
            drop(
                core.complete_write(submission.request_id, 4096)
                    .expect("complete staged write for test cleanup"),
            );
        }
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 2);
    }

    #[test]
    fn short_or_negative_cqe_poisons_group_and_cancels_later_unsubmitted_groups() {
        for cqe_result in [-libc::EIO, 2048] {
            let drops = Arc::new(AtomicUsize::new(0));
            let mut core = WorkerCore::new();
            core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
                .expect("enqueue first group");
            core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
                .expect("enqueue second group");
            let requests = submitted_ids(&mut core, 1);

            let events = core
                .complete_write(requests[0], cqe_result)
                .expect("complete failed write");
            let result = take_group_result(events);

            assert_eq!(result.tickets, 0..1);
            assert!(result.error.is_some());
            assert_eq!(core.poison_ticket, Some(0));
            assert_eq!(core.group_count(), 0);
            assert_eq!(drops.load(Ordering::Acquire), 2);
        }
    }

    #[cfg(all(feature = "bench", target_os = "linux"))]
    #[test]
    fn cpu_counts_only_accepted_command_and_deferred_groups() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        let slots = Arc::new(GroupSlots {
            state: Mutex::new(SlotState {
                next_group_id: 1,
                closed: false,
            }),
            active_groups: AtomicUsize::new(1),
            capacity_waiters: AtomicUsize::new(0),
            available: Condvar::new(),
            limit: MAX_INFLIGHT_GROUPS,
        });
        let (tx, _rx) = crossbeam_channel::unbounded();
        let sender = WorkerCompletionSender::Relay(tx);
        let mut permits = ahash::AHashMap::new();
        let snapshot = crate::wal::worker_cpu::capture_for_test(|| {
            enqueue_group_command(
                GroupId(0),
                make_group(0..1, 4096, 1, 4096, &drops),
                GroupPermit { slots },
                &mut core,
                &mut permits,
                &sender,
                0,
            )
            .unwrap();
            super::enqueue_worker_placed_group(
                make_group(1..2, 8192, 1, 4096, &drops),
                &mut core,
                &sender,
                0,
            )
            .unwrap();
            core.poison_ticket = Some(2);
            // Poison rejection reports a completion and returns Ok without insertion.
            super::enqueue_worker_placed_group(
                make_group(2..3, 12288, 1, 4096, &drops),
                &mut core,
                &sender,
                0,
            )
            .unwrap();
        });
        assert_eq!(snapshot.stages.group_enqueue.calls, 3);
        assert_eq!(snapshot.work.groups_enqueued, 2);
    }

    #[test]
    fn poisoned_queued_group_does_not_abort_an_earlier_inflight_group() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue prefix group");
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .expect("enqueue failing group");
        let requests = submitted_ids(&mut core, 2);

        let failed_group = take_group_result(
            core.complete_write(requests[1], -libc::EIO)
                .expect("fail second group"),
        );
        assert_eq!(failed_group.tickets, 1..2);
        assert!(failed_group.error.is_some());
        assert_eq!(core.poison_ticket, Some(1));
        assert_eq!(core.group_count(), 1);

        let slots = Arc::new(GroupSlots {
            state: Mutex::new(SlotState {
                next_group_id: 4,
                closed: false,
            }),
            active_groups: AtomicUsize::new(2),
            capacity_waiters: AtomicUsize::new(0),
            available: Condvar::new(),
            limit: MAX_INFLIGHT_GROUPS,
        });
        close_group_admission(&slots);
        let permit = GroupPermit {
            slots: Arc::clone(&slots),
        };
        let (completion_tx, completion_rx) = crossbeam_channel::unbounded();
        let completion_sender = WorkerCompletionSender::Relay(completion_tx);
        let mut group_permits = ahash::AHashMap::new();
        enqueue_group_command(
            GroupId(2),
            make_group(2..3, 12_288, 1, 4096, &drops),
            GroupPermit {
                slots: Arc::clone(&slots),
            },
            &mut core,
            &mut group_permits,
            &completion_sender,
            0,
        )
        .expect("reject poisoned group without stopping the worker");
        enqueue_group_command(
            GroupId(3),
            make_group(3..4, 16_384, 1, 4096, &drops),
            permit,
            &mut core,
            &mut group_permits,
            &completion_sender,
            0,
        )
        .expect("reject later poisoned group without a ticket-hole failure");

        let first_rejected_group = completion_rx
            .recv()
            .expect("first post-poison group receives a failure result");
        let second_rejected_group = completion_rx
            .recv()
            .expect("later post-poison group receives a failure result");
        assert_eq!(first_rejected_group.tickets, 2..3);
        assert!(first_rejected_group.error.is_some());
        assert_eq!(second_rejected_group.tickets, 3..4);
        assert!(second_rejected_group.error.is_some());
        assert!(slots.state.lock().closed);
        assert_eq!(slots.active_groups.load(Ordering::Acquire), 0);
        assert_eq!(core.group_count(), 1);
        assert_eq!(core.inflight_group_count(), 1);

        let prefix_group = take_group_result(
            core.complete_write(requests[0], 4096)
                .expect("complete pre-poison group"),
        );
        assert_eq!(prefix_group.tickets, 0..1);
        assert_eq!(prefix_group.error, None);
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 4);
    }

    #[test]
    fn partial_submission_is_fully_accounted_before_processing_failure_cqe() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue prefix group");
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .expect("enqueue failing group");
        core.enqueue(make_group(2..3, 12_288, 1, 4096, &drops))
            .expect("enqueue later group");
        let submissions = core.stage_writes(3).expect("stage writes across groups");
        let requests = submissions
            .iter()
            .map(|submission| submission.request_id)
            .collect::<Vec<_>>();
        let mut ring_staged = requests
            .iter()
            .copied()
            .map(WorkerSqeTag::data)
            .collect::<VecDeque<_>>();
        let mut submission_counts = [2, 1].into_iter();
        let mut submit_attempts = 0;

        let sync_progress = WalSyncProgress::default();
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || {
            submit_attempts += 1;

            Ok(submission_counts.next().expect("expected partial submit"))
        })
        .expect("flush partial submissions before polling CQEs");

        assert_eq!(submit_attempts, 2);
        assert!(ring_staged.is_empty());
        assert_eq!(core.outstanding_sqe_count(), 3);
        assert!(
            requests
                .iter()
                .all(|request_id| core.writes[request_id].state == super::WriteState::Submitted)
        );

        let failed_group = take_group_result(
            core.complete_write(requests[1], -libc::EIO)
                .expect("process failure CQE after staged suffix was submitted"),
        );
        assert_eq!(failed_group.tickets, 1..2);
        assert!(failed_group.error.is_some());
        assert_eq!(core.poison_ticket, Some(1));

        let prefix_group = take_group_result(
            core.complete_write(requests[0], 4096)
                .expect("complete earlier group"),
        );
        assert_eq!(prefix_group.error, None);
        let later_group = take_group_result(
            core.complete_write(requests[2], 4096)
                .expect("complete submitted later group"),
        );
        assert!(later_group.error.is_some());
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 3);
    }

    #[test]
    fn stale_completion_is_rejected_without_releasing_any_owned_buffer() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue group");
        let requests = submitted_ids(&mut core, 1);

        assert!(matches!(
            core.complete_write(RequestId(requests[0].0 + 100), 4096),
            Err(WorkerError::UnknownRequest)
        ));
        assert_eq!(drops.load(Ordering::Acquire), 0);

        drop(
            core.complete_write(requests[0], 4096)
                .expect("complete the real request for test cleanup"),
        );
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 1);
    }

    #[test]
    fn process_completions_rejects_stale_cqe_without_releasing_outstanding_buffer() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue group");
        let requests = submitted_ids(&mut core, 1);
        let buffer_pool = ArrayQueue::new(1);
        let mut group_permits = ahash::AHashMap::new();
        let (completion_tx, completion_rx) = crossbeam_channel::unbounded();
        let completion_sender = WorkerCompletionSender::Relay(completion_tx);
        let slots = GroupSlots::new();
        let sync_progress = WalSyncProgress::default();
        let io_event = sync_progress.begin_io_event();

        let error = process_completions(
            vec![(requests[0].0 + 100, 4096)],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_sender,
            &slots,
            &io_event,
            None,
        )
        .expect_err("unknown completion IDs must fail the live completion path");

        assert!(format!("{error:#}").contains("invalid or stale WAL io_uring completion"));
        assert_eq!(core.outstanding_sqe_count(), 1);
        assert_eq!(drops.load(Ordering::Acquire), 0);
        assert!(completion_rx.try_recv().is_err());

        let events = core
            .complete_write(requests[0], 4096)
            .expect("the real request remains outstanding after stale completion");
        for event in events {
            if let super::WorkerEvent::BufferRetired(buffer) = event {
                drop(buffer);
            }
        }
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 1);
    }

    #[test]
    fn retry_interrupted_repeats_submit_until_it_stops_returning_eintr() {
        let mut attempts = 0;

        let result = retry_interrupted(|| {
            attempts += 1;

            if attempts < 3 {
                Err(std::io::Error::from(std::io::ErrorKind::Interrupted))
            } else {
                Ok(7)
            }
        });

        assert_eq!(result.expect("submit retry succeeds"), 7);
        assert_eq!(attempts, 3);
    }

    #[test]
    fn worker_wakeup_coalesces_signals_until_the_eventfd_is_drained() {
        let (fake_cq, _peer) = UnixStream::pair().expect("fake CQ socket");
        let wake = WorkerWake::new().expect("eventfd");

        assert!(wake.signal().expect("write first wakeup"));
        assert!(!wake.signal().expect("coalesce second wakeup"));
        assert!(
            wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || false)
                .expect("worker wakes")
        );
        assert!(!wake.pending.load(Ordering::Acquire));

        assert!(wake.signal().expect("write wakeup after drain"));
        assert!(
            wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || false)
                .expect("worker wakes again")
        );
    }

    #[test]
    fn worker_wakeup_skips_eventfd_when_the_worker_is_not_waiting() {
        let wake = WorkerWake::new().expect("eventfd");

        assert!(
            !wake
                .signal_if_waiting()
                .expect("active worker needs no wake")
        );
        assert!(!wake.pending.load(Ordering::Acquire));

        wake.waiting_for_progress.store(true, Ordering::SeqCst);
        assert!(
            wake.signal_if_waiting()
                .expect("waiting worker is signaled")
        );
        wake.waiting_for_progress.store(false, Ordering::SeqCst);
        wake.drain().expect("drain eventfd");
    }

    #[test]
    fn worker_checks_queued_commands_before_polling() {
        let (fake_cq, _peer) = UnixStream::pair().expect("fake CQ socket");
        let wake = WorkerWake::new().expect("eventfd");
        let (command_tx, command_rx) = crossbeam_channel::unbounded();
        command_tx.send(()).expect("queue command");

        assert!(
            wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || !command_rx.is_empty())
                .expect("queued command avoids polling")
        );
        assert!(!wake.waiting_for_progress.load(Ordering::SeqCst));
        assert!(!wake.pending.load(Ordering::Acquire));
    }

    #[test]
    fn queued_shutdown_does_not_bypass_polling_when_groups_are_full() {
        use std::io::Write as _;

        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        for ticket in 0..super::DEFAULT_INFLIGHT_GROUPS as u64 {
            core.enqueue(make_group(
                ticket..ticket + 1,
                (ticket + 1) * DIRECT_IO_ALIGNMENT as u64,
                1,
                DIRECT_IO_ALIGNMENT,
                &drops,
            ))
            .expect("fill worker groups");
        }
        let requests = submitted_ids(&mut core, super::DEFAULT_INFLIGHT_GROUPS);
        let (fake_cq, mut peer) = UnixStream::pair().expect("fake CQ socket");
        peer.write_all(b"completion").expect("make CQ ready");
        let wake = WorkerWake::new().expect("eventfd");
        let (command_tx, command_rx) = crossbeam_channel::unbounded::<WorkerCommand<DropProbe>>();
        let (reply_tx, _reply_rx) = crossbeam_channel::bounded(1);
        command_tx
            .send(WorkerCommand::Shutdown(reply_tx))
            .expect("queue shutdown");

        assert!(
            !wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || {
                core.can_receive_command(false) && !command_rx.is_empty()
            })
            .expect("full worker polls for CQ readiness")
        );
        drop(
            core.complete_write(requests[0], DIRECT_IO_ALIGNMENT as i32)
                .expect("complete a group to restore intake capacity"),
        );
        assert!(
            wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || {
                core.can_receive_command(false) && !command_rx.is_empty()
            })
            .expect("worker with capacity observes queued shutdown")
        );
        assert!(
            !wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || {
                core.can_receive_command(true) && !command_rx.is_empty()
            })
            .expect("stopping worker polls instead of consuming new commands")
        );
        assert!(matches!(
            command_rx.try_recv().expect("shutdown remains queued"),
            WorkerCommand::Shutdown(_)
        ));
        for request in requests.into_iter().skip(1) {
            drop(
                core.complete_write(request, DIRECT_IO_ALIGNMENT as i32)
                    .expect("complete remaining write"),
            );
        }
        assert!(core.is_idle());
        assert_eq!(
            drops.load(Ordering::Acquire),
            super::DEFAULT_INFLIGHT_GROUPS
        );
    }

    #[test]
    fn worker_core_respects_128_group_limit() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_limits(true, 128);
        for ticket in 0..128_u64 {
            core.enqueue(make_group(
                ticket..ticket + 1,
                (ticket + 1) * DIRECT_IO_ALIGNMENT as u64,
                1,
                DIRECT_IO_ALIGNMENT,
                &drops,
            ))
            .expect("enqueue group within 128 limit");
        }
        assert!(matches!(
            core.enqueue(make_group(
                128..129,
                129 * DIRECT_IO_ALIGNMENT as u64,
                1,
                DIRECT_IO_ALIGNMENT,
                &drops,
            )),
            Err(WorkerError::TooManyGroups)
        ));
    }

    #[test]
    fn later_group_wakes_worker_before_earlier_write_completes() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .expect("enqueue group");
        let first = submitted_ids(&mut core, 1);
        assert_eq!(core.outstanding_sqe_count(), 1);

        // The fake CQ descriptor is never written: only the later group may
        // wake the worker, while the first write remains outstanding.
        let (fake_cq, _peer) = UnixStream::pair().expect("fake CQ socket");
        let wake = Arc::new(WorkerWake::new().expect("eventfd"));
        let (group_tx, group_rx) = crossbeam_channel::unbounded();
        let producer_wake = Arc::clone(&wake);
        let producer_drops = Arc::clone(&drops);
        let producer = thread::spawn(move || {
            group_tx
                .send(make_group(1..2, 8192, 1, 4096, &producer_drops))
                .expect("enqueue later group");
            producer_wake
                .signal_if_waiting()
                .expect("signal worker if it has reached the poll");
        });

        assert!(
            wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, None, || !group_rx.is_empty())
                .expect("worker wakes or observes queued group")
        );
        producer.join().expect("producer joins");
        core.enqueue(group_rx.try_recv().expect("later group queued"))
            .expect("worker accepts later group");
        let second = submitted_ids(&mut core, 1);
        assert_eq!(core.inflight_group_count(), 2);
        assert_eq!(core.outstanding_sqe_count(), 2);

        drop(
            core.complete_write(second[0], 4096)
                .expect("later write CQE"),
        );
        drop(
            core.complete_write(first[0], 4096)
                .expect("earlier write CQE"),
        );
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 2);
    }

    #[test]
    fn worker_failure_reports_error_to_consumed_shutdown_request() {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let mut reply = Some(reply_tx);

        fail_shutdown_reply(&mut reply, "injected worker failure");

        assert!(reply.is_none());
        assert_eq!(
            reply_rx.recv().expect("shutdown reply remains connected"),
            Err("injected worker failure".to_owned())
        );
    }

    #[test]
    fn shutdown_joins_worker_even_when_acknowledgement_sender_disconnects() {
        let (command_tx, command_rx) = crossbeam_channel::unbounded();
        let join = thread::spawn(move || -> anyhow::Result<()> {
            if let Ok(WorkerCommand::Shutdown(reply)) = command_rx.recv() {
                drop(reply);
            }

            Ok(())
        });
        let slots = Arc::new(GroupSlots::new());
        let (failure_events, completions) = crossbeam_channel::unbounded();
        let mut worker: IoWorker<DirectBuf> = IoWorker {
            commands: command_tx,
            slots,
            wake: Arc::new(WorkerWake::new().expect("eventfd")),
            sync_progress: Arc::new(WalSyncProgress::default()),
            completions: Some(completions),
            failure_events: Some(failure_events),
            join: Some(super::WorkerThreadJoin::Dedicated(join)),
            shutdown_sent: false,
        };

        assert!(worker.shutdown_and_join().is_err());
        assert!(worker.join.is_none());
    }

    fn direct_completion_slots() -> Arc<GroupSlots> {
        Arc::new(GroupSlots::new())
    }

    fn assert_delivery_failure_cleanup(
        coordinator: &crate::wal::v8::parallel::WalV8ParallelCoordinator,
        slots: Arc<GroupSlots>,
        drops: &AtomicUsize,
        error: anyhow::Error,
        exit_guard: WorkerCompletionExitGuard,
    ) {
        assert!(!error.to_string().is_empty());
        assert_eq!(
            drops.load(Ordering::Acquire),
            1,
            "retired DATA buffer was not dropped"
        );
        assert_eq!(
            slots.active_groups.load(Ordering::Acquire),
            0,
            "group permit was not released"
        );

        finish_failed_direct_worker(coordinator, &slots, exit_guard);

        assert!(
            slots.state.lock().closed,
            "worker failure left group admission open"
        );
        assert!(
            coordinator.is_poisoned(),
            "worker failure did not poison the coordinator"
        );
    }

    #[test]
    fn cursor_direct_cycle_notifies_after_partial_enqueue_failure() -> anyhow::Result<()> {
        check_cursor_direct_completion_cycle(1)
    }

    #[test]
    fn cursor_direct_cycle_delivers_all_groups_with_one_token_attempt() -> anyhow::Result<()> {
        check_cursor_direct_completion_cycle(2)
    }

    fn check_cursor_direct_completion_cycle(capacity: usize) -> anyhow::Result<()> {
        let (coordinator, progress_tokens) = cursor_completion_coordinator()?;
        #[cfg(feature = "bench")]
        coordinator.set_progress_counters_enabled(true)?;
        let (sender, receiver) = bounded(capacity);
        let completion_sender = WorkerCompletionSender::CursorDirect {
            sender,
            handle: coordinator.worker_completion_handle(),
        };
        let drops = Arc::new(AtomicUsize::new(0));
        let slots = direct_completion_slots();
        slots.active_groups.store(2, Ordering::Release);
        let mut core = WorkerCore::new();
        let mut permits = ahash::AHashMap::new();
        for ticket in 0..2 {
            let group = core
                .enqueue(make_group(
                    ticket..ticket + 1,
                    (ticket + 1) * 4096,
                    1,
                    4096,
                    &drops,
                ))
                .unwrap();
            permits.insert(
                group,
                GroupPermit {
                    slots: Arc::clone(&slots),
                },
            );
        }
        let cqes: Vec<_> = submitted_ids(&mut core, 2)
            .into_iter()
            .map(|id| (id.0, 4096))
            .collect();
        let progress = WalSyncProgress::default();
        let result = process_completions(
            cqes,
            &mut core,
            &ArrayQueue::new(1),
            &mut permits,
            &completion_sender,
            &slots,
            &progress.begin_io_event(),
            None,
        );
        if capacity == 1 {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("queue overflow or disconnect")
            );
        } else {
            result?;
        }
        assert_eq!(progress_tokens.try_recv(), Ok(()));
        for ticket in 0..capacity as u64 {
            assert_eq!(receiver.try_recv()?.result.tickets, ticket..ticket + 1);
        }
        assert!(receiver.try_recv().is_err());
        #[cfg(feature = "bench")]
        {
            let diagnostics = coordinator.progress_diagnostics().unwrap();
            assert_eq!(diagnostics.token_attempts, 1);
            assert_eq!(diagnostics.token_accepts, 1);
        }
        assert!(progress_tokens.try_recv().is_err());
        assert_eq!(slots.active_groups.load(Ordering::Acquire), 0);
        Ok(())
    }

    #[test]
    fn cursor_direct_completion_queue_overflow_cleans_up_and_poisons() -> anyhow::Result<()> {
        let (coordinator, progress_tokens) = cursor_completion_coordinator()?;
        let (completion_tx, completion_rx) = bounded(1);
        let completion_sender = WorkerCompletionSender::CursorDirect {
            sender: completion_tx,
            handle: coordinator.worker_completion_handle(),
        };
        completion_sender.send(direct_completion_result(0, 0))?;
        assert_eq!(progress_tokens.try_recv(), Ok(()));

        let slots = direct_completion_slots();
        let drops = Arc::new(AtomicUsize::new(0));
        let exit_guard = WorkerCompletionExitGuard::new(
            Arc::clone(&slots),
            Some(coordinator.worker_completion_handle()),
            None,
        );
        let error = process_one_direct_completion(&completion_sender, &slots, &drops)
            .expect_err("full direct-completion queue must fail the worker");

        assert!(error.to_string().contains("queue overflow or disconnect"));
        assert_eq!(
            completion_rx.len(),
            1,
            "full queue should retain its first event"
        );
        assert_delivery_failure_cleanup(&coordinator, slots, &drops, error, exit_guard);

        Ok(())
    }

    #[test]
    fn cursor_direct_completion_enqueues_once_and_signals_progress() -> anyhow::Result<()> {
        let (coordinator, progress_tokens) = cursor_completion_coordinator()?;
        let (completion_tx, completion_rx) = bounded(1);
        let completion_sender = WorkerCompletionSender::CursorDirect {
            sender: completion_tx,
            handle: coordinator.worker_completion_handle(),
        };
        let slots = direct_completion_slots();
        let drops = Arc::new(AtomicUsize::new(0));

        process_one_direct_completion(&completion_sender, &slots, &drops)?;

        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert_eq!(slots.active_groups.load(Ordering::Acquire), 0);
        assert_eq!(progress_tokens.try_recv(), Ok(()));
        let completion = completion_rx.try_recv()?;
        assert_eq!(completion.result, direct_completion_result(1, 1));
        assert!(
            completion_rx.is_empty(),
            "worker duplicated the DATA completion"
        );

        Ok(())
    }

    #[test]
    fn cursor_direct_completion_disconnect_cleans_up_and_poisons() -> anyhow::Result<()> {
        let (coordinator, _progress_tokens) = cursor_completion_coordinator()?;
        let (completion_tx, completion_rx) = bounded(1);
        drop(completion_rx);
        let completion_sender = WorkerCompletionSender::CursorDirect {
            sender: completion_tx,
            handle: coordinator.worker_completion_handle(),
        };
        let slots = direct_completion_slots();
        let drops = Arc::new(AtomicUsize::new(0));
        let exit_guard = WorkerCompletionExitGuard::new(
            Arc::clone(&slots),
            Some(coordinator.worker_completion_handle()),
            None,
        );
        let error = process_one_direct_completion(&completion_sender, &slots, &drops)
            .expect_err("disconnected direct-completion queue must fail the worker");

        assert!(error.to_string().contains("queue overflow or disconnect"));
        assert_delivery_failure_cleanup(&coordinator, slots, &drops, error, exit_guard);

        Ok(())
    }

    #[test]
    fn cursor_direct_worker_failure_publishes_poison_before_queue_disconnect() -> anyhow::Result<()>
    {
        let (coordinator, progress_tokens) = cursor_completion_coordinator()?;
        let (completion_tx, completion_rx) = bounded(1);
        let completion_sender = WorkerCompletionSender::CursorDirect {
            sender: completion_tx,
            handle: coordinator.worker_completion_handle(),
        };
        let slots = direct_completion_slots();
        let exit_guard = WorkerCompletionExitGuard::new(
            Arc::clone(&slots),
            Some(coordinator.worker_completion_handle()),
            Some(completion_sender.clone()),
        );

        // Model run_worker returning and dropping its sender before the
        // thread entry point publishes terminal worker failure.
        drop(completion_sender);
        assert!(matches!(
            completion_rx.try_recv(),
            Err(crossbeam_channel::TryRecvError::Empty)
        ));
        assert!(!coordinator.is_poisoned());

        finish_failed_direct_worker(&coordinator, &slots, exit_guard);

        assert!(coordinator.is_poisoned());
        assert!(progress_tokens.try_recv().is_ok());
        assert!(matches!(
            completion_rx.try_recv(),
            Err(crossbeam_channel::TryRecvError::Disconnected)
        ));
        Ok(())
    }

    #[test]
    fn cursor_direct_completion_notification_failure_poison_after_enqueue() -> anyhow::Result<()> {
        let (coordinator, progress_tokens) = cursor_completion_coordinator()?;
        drop(progress_tokens);
        let (completion_tx, completion_rx) = bounded(1);
        let completion_sender = WorkerCompletionSender::CursorDirect {
            sender: completion_tx,
            handle: coordinator.worker_completion_handle(),
        };
        let slots = direct_completion_slots();
        let drops = Arc::new(AtomicUsize::new(0));
        let exit_guard = WorkerCompletionExitGuard::new(
            Arc::clone(&slots),
            Some(coordinator.worker_completion_handle()),
            None,
        );
        let error = process_one_direct_completion(&completion_sender, &slots, &drops)
            .expect_err("disconnected progress-token receiver must fail the worker");

        assert!(
            error
                .to_string()
                .contains("progress token receiver disconnected")
        );
        let queued = completion_rx
            .try_recv()
            .expect("completion is enqueued before notification is attempted");
        assert_eq!(queued.result, direct_completion_result(1, 1));
        assert_delivery_failure_cleanup(&coordinator, slots, &drops, error, exit_guard);

        Ok(())
    }

    #[test]
    fn cursor_direct_worker_exit_wakes_waiters_and_clean_shutdown_stays_open() -> anyhow::Result<()>
    {
        let (coordinator, _progress_tokens) = cursor_completion_coordinator()?;
        let slots = direct_completion_slots();
        slots.active_groups.store(1, Ordering::Release);
        let active_permit = GroupPermit {
            slots: Arc::clone(&slots),
        };
        let (started_tx, started_rx) = bounded(1);
        let (closed_tx, closed_rx) = bounded(1);
        let waiter_slots = Arc::clone(&slots);
        let waiter = thread::spawn(move || {
            let mut state = waiter_slots.state.lock();
            started_tx.send(()).expect("test waiter started receiver");
            while !state.closed {
                waiter_slots.available.wait(&mut state);
            }
            closed_tx.send(()).expect("test waiter exit receiver");
        });
        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("submitter waiter did not start");

        let exit_guard = WorkerCompletionExitGuard::new(
            Arc::clone(&slots),
            Some(coordinator.worker_completion_handle()),
            None,
        );
        drop(exit_guard);
        closed_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("worker exit did not wake a blocked submitter");
        waiter.join().expect("submitter waiter joins");
        assert!(slots.state.lock().closed);
        assert!(coordinator.is_poisoned());
        drop(active_permit);
        assert_eq!(slots.active_groups.load(Ordering::Acquire), 0);

        let (clean_coordinator, _progress_tokens) = cursor_completion_coordinator()?;
        let clean_slots = direct_completion_slots();
        let mut clean_guard = WorkerCompletionExitGuard::new(
            Arc::clone(&clean_slots),
            Some(clean_coordinator.worker_completion_handle()),
            None,
        );
        clean_guard.complete();
        drop(clean_guard);
        assert!(!clean_slots.state.lock().closed);
        assert!(!clean_coordinator.is_poisoned());

        Ok(())
    }

    #[test]
    fn worker_core_rebase_advances_ticket_and_offset_when_quiescent() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..2, 0, 1, 8_192, &drops))
            .expect("enqueue initial group");
        let staged = core.stage_writes(1).expect("stage write");
        assert_eq!(staged.len(), 1);
        core.mark_submitted(staged[0].request_id)
            .expect("mark submitted");
        drop(
            core.complete_write(staged[0].request_id, 8_192)
                .expect("complete write"),
        );
        assert!(core.is_idle());

        core.rebase(WorkerRebaseCursor {
            next_ticket: 10,
            next_file_offset: Some(40_960),
            generation: 1,
        })
        .expect("quiescent worker core should rebase cleanly");
        assert_eq!(core.next_ticket, Some(10));
        assert_eq!(core.next_file_offset, Some(40_960));
        assert_eq!(core.last_rebase_generation, Some(1));

        assert_eq!(
            core.enqueue(make_group(2..3, 8_192, 1, 4_096, &drops)),
            Err(WorkerError::TicketHole)
        );
        assert_eq!(
            core.enqueue(make_group(10..11, 8_192, 1, 4_096, &drops)),
            Err(WorkerError::InvalidWriteRange)
        );
        core.enqueue(make_group(10..12, 40_960, 1, 8_192, &drops))
            .expect("enqueue after gen 1 rebase");
        let staged2 = core.stage_writes(1).expect("stage gen 1 write");
        core.mark_submitted(staged2[0].request_id)
            .expect("mark gen 1 submitted");
        drop(
            core.complete_write(staged2[0].request_id, 8_192)
                .expect("complete gen 1 write"),
        );

        // Repeated forward rebase (gen 2).
        core.rebase(WorkerRebaseCursor {
            next_ticket: 20,
            next_file_offset: Some(81_920),
            generation: 2,
        })
        .expect("gen 2 rebase");
        assert_eq!(core.next_ticket, Some(20));
        assert_eq!(core.next_file_offset, Some(81_920));
        assert_eq!(core.last_rebase_generation, Some(2));
    }

    #[test]
    fn worker_core_rebase_rejects_none_reset_and_unaligned_offset() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();

        core.enqueue(make_group(0..1, 0, 1, 4_096, &drops))
            .expect("enqueue initial group");
        let staged = core.stage_writes(1).expect("stage initial write");
        core.mark_submitted(staged[0].request_id)
            .expect("mark initial submitted");
        drop(
            core.complete_write(staged[0].request_id, 4_096)
                .expect("complete initial write"),
        );
        assert!(core.is_idle());

        core.rebase(WorkerRebaseCursor {
            next_ticket: 10,
            next_file_offset: Some(40_960),
            generation: 1,
        })
        .expect("gen 1 rebase");

        // Resetting an initialized offset back to None must be rejected and preserve state.
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 15,
                next_file_offset: None,
                generation: 2,
            }),
            Err(WorkerError::InvalidRebaseCursor)
        );
        assert_eq!(core.next_ticket, Some(10));
        assert_eq!(core.next_file_offset, Some(40_960));
        assert_eq!(core.last_rebase_generation, Some(1));

        // Unaligned offsets must be rejected and preserve state.
        for bad_offset in [40_961, 41_472] {
            assert_eq!(
                core.rebase(WorkerRebaseCursor {
                    next_ticket: 15,
                    next_file_offset: Some(bad_offset),
                    generation: 2,
                }),
                Err(WorkerError::InvalidRebaseCursor)
            );
            assert_eq!(core.next_ticket, Some(10));
            assert_eq!(core.next_file_offset, Some(40_960));
            assert_eq!(core.last_rebase_generation, Some(1));
        }

        // Generation 2 was not consumed by rejected rebases, so a valid aligned forward rebase
        // succeeds.
        core.rebase(WorkerRebaseCursor {
            next_ticket: 15,
            next_file_offset: Some(61_440),
            generation: 2,
        })
        .expect("gen 2 aligned forward rebase after rejections");
        assert_eq!(core.next_ticket, Some(15));
        assert_eq!(core.next_file_offset, Some(61_440));
        assert_eq!(core.last_rebase_generation, Some(2));
    }

    #[cfg(feature = "bench")]
    #[test]
    fn try_realign_frontiers_rejects_while_finish_sync_teardown_is_in_progress() {
        let progress = WalSyncProgress::default();
        {
            let mut state = progress.state.lock();
            state.written_frontier = 4;
            state.durable_frontier = 4;
            state.sync_written_frontier_start = 2;
            state.sync_written_frontier_end = 4;
            state.sync_window_open = true;
        }
        assert!(!progress.sync_active.load(Ordering::Acquire));

        let err = progress
            .try_realign_frontiers(10)
            .expect_err("teardown-in-progress sync window must reject rebase");
        assert!(err.contains("still finishing"), "unexpected error: {err}");
        {
            let state = progress.state.lock();
            assert_eq!(state.sync_written_frontier_start, 2);
            assert_eq!(state.sync_written_frontier_end, 4);
        }

        {
            let mut state = progress.state.lock();
            state.sync_window_open = false;
        }
        progress
            .try_realign_frontiers(10)
            .expect("closed sync window should allow rebase");
        let state = progress.state.lock();
        assert_eq!(state.written_frontier, 10);
        assert_eq!(state.durable_frontier, 10);
        assert_eq!(state.sync_written_frontier_start, 10);
        assert_eq!(state.sync_written_frontier_end, 10);
    }

    #[test]
    fn worker_core_rebase_rejects_non_quiescent_backwards_and_poisoned() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 0, 1, 4_096, &drops))
            .expect("enqueue active group");
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 5,
                next_file_offset: Some(20_480),
                generation: 1,
            }),
            Err(WorkerError::NotQuiescent)
        );
        assert_eq!(core.next_ticket, Some(1));
        assert_eq!(core.next_file_offset, Some(4_096));
        assert_eq!(core.last_rebase_generation, None);

        let staged = core.stage_writes(1).expect("stage write");
        core.mark_submitted(staged[0].request_id)
            .expect("mark submitted");
        drop(
            core.complete_write(staged[0].request_id, 4_096)
                .expect("complete write"),
        );
        assert!(core.is_idle());

        // Generation 0 is invalid.
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 5,
                next_file_offset: Some(20_480),
                generation: 0,
            }),
            Err(WorkerError::StaleRebaseGeneration)
        );
        assert_eq!(core.next_ticket, Some(1));
        assert_eq!(core.next_file_offset, Some(4_096));
        assert_eq!(core.last_rebase_generation, None);

        // Backwards ticket or offset preserves previous state.
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 0,
                next_file_offset: Some(8_192),
                generation: 1,
            }),
            Err(WorkerError::InvalidRebaseCursor)
        );
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 5,
                next_file_offset: Some(0),
                generation: 1,
            }),
            Err(WorkerError::InvalidRebaseCursor)
        );
        assert_eq!(core.next_ticket, Some(1));
        assert_eq!(core.next_file_offset, Some(4_096));
        assert_eq!(core.last_rebase_generation, None);

        core.rebase(WorkerRebaseCursor {
            next_ticket: 5,
            next_file_offset: Some(20_480),
            generation: 2,
        })
        .expect("valid gen 2 rebase");

        // Duplicate or older generation must fail without mutating cursors.
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 9,
                next_file_offset: Some(36_864),
                generation: 2,
            }),
            Err(WorkerError::StaleRebaseGeneration)
        );
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 9,
                next_file_offset: Some(36_864),
                generation: 1,
            }),
            Err(WorkerError::StaleRebaseGeneration)
        );
        assert_eq!(core.next_ticket, Some(5));
        assert_eq!(core.next_file_offset, Some(20_480));
        assert_eq!(core.last_rebase_generation, Some(2));

        core.poison_at(5);
        assert_eq!(
            core.rebase(WorkerRebaseCursor {
                next_ticket: 9,
                next_file_offset: Some(36_864),
                generation: 3,
            }),
            Err(WorkerError::Poisoned)
        );
        assert_eq!(core.next_ticket, Some(5));
        assert_eq!(core.next_file_offset, Some(20_480));
        assert_eq!(core.last_rebase_generation, Some(2));
    }

    #[test]
    fn io_worker_rebase_updates_cursor_and_diagnostic_frontier() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("worker-rebase.wal");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)?;
        file.set_len(65_536)?;

        let buffer_pool = Arc::new(super::ArrayQueue::<DirectBuf>::new(4));
        let worker = match IoWorker::spawn(Arc::new(file), buffer_pool, None) {
            Ok(worker) => worker,
            Err(error) if io_uring_unavailable(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let client = worker.client();

        let mut buf0 = DirectBuf::new(4_096);
        buf0.as_mut_slice().fill(0x11);
        buf0.set_len(4_096);
        client.submit_group(
            WriteGroup::new(0..1, vec![WriteBuffer::new(buf0, 0, 4_096)])
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
        )?;
        let comp0 = worker.completions().recv_timeout(Duration::from_secs(5))?;
        assert_eq!(comp0.tickets, 0..1);
        assert_eq!(comp0.error, None);

        let ack1 = client.rebase_cursor(WorkerRebaseCursor {
            next_ticket: 5,
            next_file_offset: Some(20_480),
            generation: 1,
        })?;
        assert_eq!(ack1, 1);
        #[cfg(feature = "bench")]
        {
            let progress = worker.sync_progress();
            let state = progress.state.lock();
            assert_eq!(state.written_frontier, 5);
            assert_eq!(state.durable_frontier, 5);
        }

        // Stale generation must be rejected.
        let stale_err = client
            .rebase_cursor(WorkerRebaseCursor {
                next_ticket: 6,
                next_file_offset: Some(24_576),
                generation: 1,
            })
            .expect_err("stale generation must be rejected");
        assert!(
            stale_err.to_string().contains("StaleRebaseGeneration"),
            "unexpected stale error: {stale_err:#}"
        );

        let mut buf5 = DirectBuf::new(4_096);
        buf5.as_mut_slice().fill(0x55);
        buf5.set_len(4_096);
        client.submit_group(
            WriteGroup::new(5..6, vec![WriteBuffer::new(buf5, 20_480, 4_096)])
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
        )?;
        let comp5 = worker.completions().recv_timeout(Duration::from_secs(5))?;
        assert_eq!(comp5.tickets, 5..6);
        assert_eq!(comp5.error, None);

        let mut verify = vec![0_u8; 4_096];
        let verify_file = std::fs::OpenOptions::new().read(true).open(&path)?;
        std::os::unix::fs::FileExt::read_exact_at(&verify_file, &mut verify, 20_480)?;
        assert!(verify.iter().all(|&b| b == 0x55));

        worker.close()?;
        Ok(())
    }

    #[test]
    fn io_worker_rebase_rejects_unconsumed_completion_and_preserves_cursor() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("worker-rebase-unconsumed.wal");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)?;
        file.set_len(65_536)?;

        let worker = match IoWorker::spawn(
            Arc::new(file),
            Arc::new(super::ArrayQueue::<DirectBuf>::new(4)),
            None,
        ) {
            Ok(worker) => worker,
            Err(error) if io_uring_unavailable(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let client = worker.client();

        let mut buf0 = DirectBuf::new(4_096);
        buf0.as_mut_slice().fill(0x33);
        buf0.set_len(4_096);
        client.submit_group(
            WriteGroup::new(0..1, vec![WriteBuffer::new(buf0, 0, 4_096)])
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
        )?;

        // Wait until the worker finishes writing and enqueues the completion, without consuming it.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while worker.completions().is_empty() {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for queued completion"
            );
            std::thread::yield_now();
        }
        while worker.slots.active_groups.load(Ordering::Acquire) > 0 {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for active_groups == 0"
            );
            std::thread::yield_now();
        }

        let err = client
            .rebase_cursor(WorkerRebaseCursor {
                next_ticket: 5,
                next_file_offset: Some(20_480),
                generation: 1,
            })
            .expect_err("unconsumed completion must reject rebase");
        assert!(
            err.to_string().contains("completion queue is not empty"),
            "unexpected error: {err:#}"
        );

        // Consume the completion, then verify generation 1 rebase now succeeds (cursor/gen was
        // preserved).
        let comp0 = worker.completions().recv_timeout(Duration::from_secs(5))?;
        assert_eq!(comp0.tickets, 0..1);
        assert_eq!(comp0.error, None);

        let ack = client.rebase_cursor(WorkerRebaseCursor {
            next_ticket: 5,
            next_file_offset: Some(20_480),
            generation: 1,
        })?;
        assert_eq!(ack, 1);

        worker.close()?;
        Ok(())
    }

    #[test]
    fn cursor_direct_worker_rebase_updates_cursor_and_realigns_frontier() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("worker-rebase-cursor-direct.wal");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)?;
        file.set_len(65_536)?;

        let (coordinator, _progress_tokens) = cursor_completion_coordinator()?;
        let (completion_tx, completion_rx) = bounded(16);
        let worker = match IoWorker::spawn_cursor_direct_completions(
            Arc::new(file),
            Arc::new(super::ArrayQueue::<DirectBuf>::new(4)),
            None,
            false,
            completion_tx,
            coordinator.worker_completion_handle(),
        ) {
            Ok(worker) => worker,
            Err(error) if io_uring_unavailable(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let client = worker.client();

        let mut buf0 = DirectBuf::new(4_096);
        buf0.as_mut_slice().fill(0x44);
        buf0.set_len(4_096);
        client.submit_group(
            WriteGroup::new(0..1, vec![WriteBuffer::new(buf0, 0, 4_096)])
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
        )?;

        // Wait for direct completion to be queued without consuming it; rebase must reject.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while completion_rx.is_empty() {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for direct completion"
            );
            std::thread::yield_now();
        }
        while worker.slots.active_groups.load(Ordering::Acquire) > 0 {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for active_groups == 0"
            );
            std::thread::yield_now();
        }
        let unconsumed_err = client
            .rebase_cursor(WorkerRebaseCursor {
                next_ticket: 5,
                next_file_offset: Some(20_480),
                generation: 1,
            })
            .expect_err("unconsumed direct completion must reject rebase");
        assert!(
            unconsumed_err
                .to_string()
                .contains("completion queue is not empty"),
            "unexpected error: {unconsumed_err:#}"
        );

        let comp0 = completion_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(comp0.result.tickets, 0..1);
        assert_eq!(comp0.result.error, None);

        // Rebase gen 1 after consuming completion.
        let ack1 = client.rebase_cursor(WorkerRebaseCursor {
            next_ticket: 5,
            next_file_offset: Some(20_480),
            generation: 1,
        })?;
        assert_eq!(ack1, 1);
        #[cfg(feature = "bench")]
        {
            let progress = worker.sync_progress();
            let state = progress.state.lock();
            assert_eq!(state.written_frontier, 5);
            assert_eq!(state.durable_frontier, 5);
        }

        let mut buf5 = DirectBuf::new(4_096);
        buf5.as_mut_slice().fill(0x66);
        buf5.set_len(4_096);
        client.submit_group(
            WriteGroup::new(5..6, vec![WriteBuffer::new(buf5, 20_480, 4_096)])
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
        )?;
        let comp5 = completion_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(comp5.result.tickets, 5..6);
        assert_eq!(comp5.result.error, None);

        // Repeated rebase (gen 2) and stale gen 2 rejection.
        let ack2 = client.rebase_cursor(WorkerRebaseCursor {
            next_ticket: 9,
            next_file_offset: Some(36_864),
            generation: 2,
        })?;
        assert_eq!(ack2, 2);
        assert!(
            client
                .rebase_cursor(WorkerRebaseCursor {
                    next_ticket: 10,
                    next_file_offset: Some(40_960),
                    generation: 2,
                })
                .is_err()
        );

        let mut verify = vec![0_u8; 4_096];
        let verify_file = std::fs::OpenOptions::new().read(true).open(&path)?;
        std::os::unix::fs::FileExt::read_exact_at(&verify_file, &mut verify, 20_480)?;
        assert!(verify.iter().all(|&b| b == 0x66));

        worker.close()?;
        Ok(())
    }

    #[test]
    fn io_worker_close_and_poison_take_priority_over_rebase() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("worker-rebase-close.wal");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)?;
        file.set_len(32_768)?;

        let buffer_pool = Arc::new(super::ArrayQueue::<DirectBuf>::new(4));
        let worker = match IoWorker::spawn(Arc::new(file), buffer_pool, None) {
            Ok(worker) => worker,
            Err(error) if io_uring_unavailable(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let client = worker.client();
        worker.close()?;

        let err = client
            .rebase_cursor(WorkerRebaseCursor {
                next_ticket: 3,
                next_file_offset: Some(12_288),
                generation: 1,
            })
            .expect_err("closed worker must reject rebase");
        assert!(
            err.to_string().contains("closed") || err.to_string().contains("stopped"),
            "unexpected close error: {err:#}"
        );

        let dir2 = tempfile::tempdir()?;
        let path2 = dir2.path().join("worker-rebase-poison.wal");
        {
            let init_file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path2)?;
            init_file.set_len(32_768)?;
        }
        let file2 = std::fs::OpenOptions::new().read(true).open(&path2)?;

        // Trigger a worker error via a read-only file handle (EBADF) so the worker exits/poisons.
        let worker2 =
            match IoWorker::spawn(Arc::new(file2), Arc::new(super::ArrayQueue::new(4)), None) {
                Ok(worker) => worker,
                Err(error) if io_uring_unavailable(&error) => return Ok(()),
                Err(error) => return Err(error),
            };
        let client2 = worker2.client();
        let mut bad_buf = DirectBuf::new(4_096);
        bad_buf.as_mut_slice().fill(0x22);
        bad_buf.set_len(4_096);
        client2.submit_group(
            WriteGroup::new(0..1, vec![WriteBuffer::new(bad_buf, 0, 4_096)])
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
        )?;
        let comp = worker2.completions().recv_timeout(Duration::from_secs(5))?;
        assert!(comp.error.is_some());

        let err2 = client2
            .rebase_cursor(WorkerRebaseCursor {
                next_ticket: 5,
                next_file_offset: Some(20_480),
                generation: 1,
            })
            .expect_err("poisoned/stopped worker must reject rebase");
        assert!(
            err2.to_string().contains("stopped")
                || err2.to_string().contains("closed")
                || err2.to_string().contains("quiescent")
                || err2.to_string().contains("Poisoned"),
            "unexpected poison error: {err2:#}"
        );

        let _ = worker2.close();
        Ok(())
    }

    #[test]
    fn io_worker_rebase_and_close_concurrency_never_acks_after_close() -> anyhow::Result<()> {
        for iter in 0..8_u64 {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("worker-rebase-race.wal");
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT)
                .open(&path)?;
            file.set_len(32_768)?;

            let worker = match IoWorker::spawn(
                Arc::new(file),
                Arc::new(super::ArrayQueue::<DirectBuf>::new(4)),
                None,
            ) {
                Ok(worker) => worker,
                Err(error) if io_uring_unavailable(&error) => return Ok(()),
                Err(error) => return Err(error),
            };
            let client = worker.client();
            let client_post = worker.client();
            let gen_id = iter + 1;

            let rebase_handle = thread::spawn(move || {
                client.rebase_cursor(WorkerRebaseCursor {
                    next_ticket: 4 + iter,
                    next_file_offset: Some((4 + iter) * 4_096),
                    generation: gen_id,
                })
            });
            worker.close()?;
            if let Ok(ack) = rebase_handle.join().expect("rebase thread panicked") {
                assert_eq!(ack, gen_id);
            }
            // Any rebase after close() completed must fail.
            let post_close = client_post.rebase_cursor(WorkerRebaseCursor {
                next_ticket: 100 + iter,
                next_file_offset: Some((100 + iter) * 4_096),
                generation: gen_id + 1,
            });
            assert!(post_close.is_err());
        }
        Ok(())
    }

    #[test]
    fn sqe_tag_isolation_and_overflow() {
        let data = WorkerSqeTag::data(RequestId(42));
        let frontier = WorkerSqeTag::frontier_write(99);
        let fsync = WorkerSqeTag::fsync(100);

        let data_raw = data.encode().expect("data tag encodes");
        let frontier_raw = frontier.encode().expect("frontier tag encodes");
        let fsync_raw = fsync.encode().expect("fsync tag encodes");

        assert_ne!(data_raw, frontier_raw);
        assert_ne!(frontier_raw, fsync_raw);
        assert_eq!(WorkerSqeTag::decode(data_raw), Ok(data));
        assert_eq!(WorkerSqeTag::decode(frontier_raw), Ok(frontier));
        assert_eq!(WorkerSqeTag::decode(fsync_raw), Ok(fsync));

        // Reserved kind 3 must fail decode.
        assert_eq!(
            WorkerSqeTag::decode(3_u64 << SQE_KIND_SHIFT),
            Err(WorkerError::InvalidSqeTag)
        );
        // Token overflow beyond 62 bits must fail encode.
        assert_eq!(
            WorkerSqeTag::frontier_write(SQE_TOKEN_MASK + 1).encode(),
            Err(WorkerError::InvalidSqeTag)
        );

        // FrontierWrite validation: reject length != DIRECT_IO_ALIGNMENT, length > cap, and
        // unaligned offset.
        let mut core = WorkerCore::<DirectBuf>::new();
        let mut oversized_len = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        oversized_len.set_len(DIRECT_IO_ALIGNMENT * 2);
        assert_eq!(
            core.enqueue_durability_frontier_write(1, 4096, oversized_len),
            Err(WorkerError::InvalidWriteRange)
        );
        let mut short_len = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        short_len.set_len(512);
        assert_eq!(
            core.enqueue_durability_frontier_write(2, 4096, short_len),
            Err(WorkerError::InvalidWriteRange)
        );
        let mut unaligned_offset = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        unaligned_offset.set_len(DIRECT_IO_ALIGNMENT);
        assert_eq!(
            core.enqueue_durability_frontier_write(3, 4097, unaligned_offset),
            Err(WorkerError::InvalidWriteRange)
        );
    }

    #[test]
    fn unified_fifo_partial_submission_and_durability_priority() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 0, 1, 4096, &drops))
            .expect("enqueue data group");
        let frontier_buf = DropProbe::new_filled(4096, 0xAB, Arc::clone(&drops));
        core.enqueue_durability_frontier_write(7, 4096, frontier_buf)
            .expect("enqueue frontier write");

        // With capacity 1, durability op is prioritized ahead of DATA so DATA cannot starve it.
        let staged1 = core.stage_sqes(1).expect("stage 1 sqe");
        assert_eq!(staged1.len(), 1);
        let StagedSqe::Durability(sub) = staged1[0] else {
            panic!("expected durability SQE to be prioritized first");
        };
        assert_eq!(sub.kind, WorkerSqeKind::FrontierWrite);
        assert_eq!(sub.token, 7);

        // Now stage DATA too, then do partial submit of prefix 1 (only FrontierWrite submitted).
        let staged2 = core.stage_sqes(2).expect("stage remaining data sqe");
        assert_eq!(staged2.len(), 1);
        let StagedSqe::Data(data_sub) = staged2[0] else {
            panic!("expected DATA SQE second");
        };

        let mut ring_staged = VecDeque::from([
            WorkerSqeTag::frontier_write(7),
            WorkerSqeTag::data(data_sub.request_id),
        ]);
        let sync_progress = WalSyncProgress::default();
        let mut counts = [1_usize, 1_usize].into_iter();
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || {
            Ok(counts.next().expect("partial submit count"))
        })
        .expect("partial FIFO submission succeeds");

        assert!(ring_staged.is_empty());
        assert_eq!(core.outstanding_sqe_count(), 2);

        let completed_frontier = core
            .complete_durability_op(WorkerSqeTag::frontier_write(7), 4096)
            .expect("complete frontier");
        assert_eq!(completed_frontier.result, 4096);
        drop(completed_frontier);

        let _ = take_group_result(
            core.complete_write(data_sub.request_id, 4096)
                .expect("complete data"),
        );
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn unified_ambiguous_submission_protects_both_data_and_frontier() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue(make_group(0..1, 0, 1, 4096, &drops))
            .expect("enqueue data group");
        core.enqueue_durability_frontier_write(
            11,
            4096,
            DropProbe::new_filled(4096, 0xCD, Arc::clone(&drops)),
        )
        .expect("enqueue frontier write");

        let staged = core.stage_sqes(4).expect("stage both SQEs");
        assert_eq!(staged.len(), 2);
        let tags: Vec<WorkerSqeTag> = staged
            .iter()
            .map(|entry| match entry {
                StagedSqe::Durability(d) => WorkerSqeTag {
                    kind: d.kind,
                    token: d.token,
                },
                StagedSqe::Data(w) => WorkerSqeTag::data(w.request_id),
            })
            .collect();

        let events = core
            .mark_staged_tags_ambiguous(&tags)
            .expect("mark both ambiguous");
        assert!(events.is_empty());
        assert_eq!(core.outstanding_sqe_count(), 2);
        assert!(!core.is_idle());
        // Neither buffer has been dropped yet.
        assert_eq!(drops.load(Ordering::SeqCst), 0);

        // Complete both so LSan sees zero leaks.
        let completed_f = core
            .complete_durability_op(WorkerSqeTag::frontier_write(11), 4096)
            .expect("complete ambiguous frontier");
        drop(completed_f);
        let StagedSqe::Data(data_sub) = staged[1] else {
            panic!("expected second staged SQE to be Data");
        };
        let _ = take_group_result(
            core.complete_write(data_sub.request_id, -libc::EIO)
                .expect("complete ambiguous data"),
        );
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn unified_cqe_dispatch_routes_data_frontier_and_fsync() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        let buffer_pool = ArrayQueue::new(4);
        let slots = Arc::new(GroupSlots::new());
        let mut group_permits = ahash::AHashMap::new();
        let (tx, rx) = crossbeam_channel::unbounded();
        let completion_tx = WorkerCompletionSender::Relay(tx);
        let sync_progress = WalSyncProgress::default();

        let group_id = core
            .enqueue(make_group(0..1, 0, 1, 4096, &drops))
            .expect("enqueue data");
        slots.active_groups.fetch_add(1, Ordering::AcqRel);
        group_permits.insert(
            group_id,
            GroupPermit {
                slots: Arc::clone(&slots),
            },
        );
        core.enqueue_durability_frontier_write(
            21,
            4096,
            DropProbe::new_filled(4096, 0xEF, Arc::clone(&drops)),
        )
        .expect("enqueue frontier");

        let staged = core.stage_sqes(4).expect("stage both");
        let mut ring_staged: VecDeque<WorkerSqeTag> = staged
            .iter()
            .map(|entry| match entry {
                StagedSqe::Durability(d) => WorkerSqeTag {
                    kind: d.kind,
                    token: d.token,
                },
                StagedSqe::Data(w) => WorkerSqeTag::data(w.request_id),
            })
            .collect();
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || Ok(2))?;

        let io_event = sync_progress.begin_io_event();
        // Wrong kind or wrong token must fail via process_completions.
        assert!(
            process_completions(
                vec![(WorkerSqeTag::fsync(21).encode().unwrap(), 0)],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                None,
            )
            .is_err()
        );
        assert!(
            process_completions(
                vec![(WorkerSqeTag::frontier_write(22).encode().unwrap(), 4096)],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                None,
            )
            .is_err()
        );

        // Route FrontierWrite + Data CQEs through process_completions.
        let StagedSqe::Data(data_sub) = staged[1] else {
            panic!("expected second staged SQE to be Data");
        };
        process_completions(
            vec![
                (WorkerSqeTag::frontier_write(21).encode().unwrap(), 4096),
                (
                    WorkerSqeTag::data(data_sub.request_id).encode().unwrap(),
                    4096,
                ),
            ],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            None,
        )?;
        let group_result = rx.try_recv().context("receive DATA group completion")?;
        assert!(group_result.error.is_none());
        assert_eq!(group_result.write_count, 1);
        assert_eq!(group_result.write_bytes, 4096);
        assert_eq!(drops.load(Ordering::SeqCst), 2);

        // Duplicate CQE must fail via process_completions.
        assert!(
            process_completions(
                vec![(WorkerSqeTag::frontier_write(21).encode().unwrap(), 4096)],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                None,
            )
            .is_err()
        );

        // Enqueue and route Fsync CQE through process_completions.
        core.enqueue_durability_fsync(22).expect("enqueue fsync");
        let staged_fsync = core.stage_sqes(4).expect("stage fsync");
        assert_eq!(staged_fsync.len(), 1);
        core.mark_tag_submitted(WorkerSqeTag::fsync(22))
            .expect("submit fsync");
        process_completions(
            vec![(WorkerSqeTag::fsync(22).encode().unwrap(), 0)],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            None,
        )?;
        assert!(core.is_idle());

        // Short FrontierWrite and negative Fsync CQEs must fail fast in process_completions.
        core.enqueue_durability_frontier_write(
            23,
            8192,
            DropProbe::new_filled(4096, 0xAB, Arc::clone(&drops)),
        )
        .expect("enqueue short frontier");
        let _ = core.stage_sqes(4).expect("stage short frontier");
        core.mark_tag_submitted(WorkerSqeTag::frontier_write(23))
            .expect("submit short frontier");
        assert!(
            process_completions(
                vec![(WorkerSqeTag::frontier_write(23).encode().unwrap(), 2048)],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                None,
            )
            .is_err()
        );

        core.enqueue_durability_fsync(24)
            .expect("enqueue failing fsync");
        let _ = core.stage_sqes(4).expect("stage failing fsync");
        core.mark_tag_submitted(WorkerSqeTag::fsync(24))
            .expect("submit failing fsync");
        assert!(
            process_completions(
                vec![(WorkerSqeTag::fsync(24).encode().unwrap(), -libc::EIO)],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                None,
            )
            .is_err()
        );
        assert!(core.is_idle());
        Ok(())
    }

    #[test]
    fn real_io_uring_frontier_write_and_datasync_roundtrip() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("u2-1-ring.wal");
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)?;
        file.set_len(16_384)?;

        let mut ring = match io_uring::IoUring::new(16) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(());
                }
                return Err(error);
            }
        };
        ring.submitter()
            .register_files(&[file.as_raw_fd()])
            .context("register WAL fd")?;

        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue_durability_frontier_write(
            31,
            4096,
            DropProbe::new_filled(4096, 0x5A, Arc::clone(&drops)),
        )
        .map_err(|e| anyhow!("enqueue frontier: {e:?}"))?;
        let mut staged = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage frontier: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        let (tag, sqe) = super::build_staged_sqe(
            staged.pop().expect("staged frontier"),
            None,
            super::WalSqeDurabilityMode::BufferedFsync,
        )?;
        // SAFETY: `core` owns the aligned buffer until `complete_durability_op` or `core` drop.
        unsafe {
            ring.submission()
                .push(&sqe)
                .map_err(|_| anyhow!("push frontier sqe"))?;
        }
        let mut ring_staged = VecDeque::from([tag]);
        let sync_progress = WalSyncProgress::default();
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || {
            ring.submit()
        })?;
        ring.submit_and_wait(1)?;
        let cqes = drain_completions(&mut ring);
        assert_eq!(cqes.len(), 1);
        assert_eq!(WorkerSqeTag::decode(cqes[0].0).unwrap(), tag);
        let completed_write = core
            .complete_durability_op(tag, cqes[0].1)
            .map_err(|e| anyhow!("complete frontier write: {e:?}"))?;
        assert_eq!(completed_write.result, 4096);
        drop(completed_write);

        // Now submit Fsync (DATASYNC) through the same unified path.
        core.enqueue_durability_fsync(32)
            .map_err(|e| anyhow!("enqueue fsync: {e:?}"))?;
        let mut staged = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage fsync: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        let (fsync_tag, fsync_sqe) = super::build_staged_sqe(
            staged.pop().expect("staged fsync"),
            None,
            super::WalSqeDurabilityMode::BufferedFsync,
        )?;
        // SAFETY: `WAL_FD_INDEX` is registered on `ring` and remains valid for the test's lifetime.
        unsafe {
            ring.submission()
                .push(&fsync_sqe)
                .map_err(|_| anyhow!("push fsync sqe"))?;
        }
        ring_staged.push_back(fsync_tag);
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || {
            ring.submit()
        })?;
        ring.submit_and_wait(1)?;
        let cqes = drain_completions(&mut ring);
        assert_eq!(cqes.len(), 1);
        assert_eq!(WorkerSqeTag::decode(cqes[0].0).unwrap(), fsync_tag);
        let completed_fsync = core
            .complete_durability_op(fsync_tag, cqes[0].1)
            .map_err(|e| anyhow!("complete fsync: {e:?}"))?;
        assert_eq!(completed_fsync.result, 0);
        assert!(core.is_idle());

        let on_disk = std::fs::read(&path)?;
        assert!(on_disk[4096..8192].iter().all(|&b| b == 0x5A));
        Ok(())
    }

    #[test]
    fn close_rejects_kernel_owned_durability_and_cancels_ready_op() {
        // 1. Ready FrontierWrite cancels and retires its buffer cleanly.
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        core.enqueue_durability_frontier_write(1, 4096, DropProbe::new(4096, Arc::clone(&drops)))
            .expect("enqueue ready frontier");
        let events = core.close().expect("close with ready frontier succeeds");
        assert_eq!(events.len(), 2);
        assert!(matches!(events[0], WorkerEvent::BufferRetired(_)));
        assert!(matches!(
            events[1],
            WorkerEvent::DurabilityCancelled {
                kind: super::DurabilitySqeKind::FrontierWrite,
                token: 1
            }
        ));
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 0);
        drop(events);
        assert_eq!(drops.load(Ordering::Acquire), 1);

        // 2. Ready Fsync cancels cleanly with no buffer retirement.
        core.enqueue_durability_fsync(2)
            .expect("enqueue ready fsync");
        let events = core.close().expect("close with ready fsync succeeds");
        assert_eq!(events.len(), 1);
        assert!(matches!(
            events[0],
            WorkerEvent::DurabilityCancelled {
                kind: super::DurabilitySqeKind::Fsync,
                token: 2
            }
        ));
        assert!(core.is_idle());

        // 3. Staged FrontierWrite rejects close and preserves buffer.
        let drops_staged = Arc::new(AtomicUsize::new(0));
        let mut core_staged = WorkerCore::new();
        core_staged
            .enqueue_durability_frontier_write(
                3,
                4096,
                DropProbe::new(4096, Arc::clone(&drops_staged)),
            )
            .expect("enqueue staged frontier");
        let staged = core_staged.stage_sqes(4).expect("stage frontier");
        assert_eq!(staged.len(), 1);
        assert!(matches!(
            core_staged.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        assert_eq!(drops_staged.load(Ordering::Acquire), 0);
        let tag = WorkerSqeTag::frontier_write(3);
        core_staged
            .mark_tag_submitted(tag)
            .expect("submit staged frontier");
        assert!(matches!(
            core_staged.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        let completed = core_staged
            .complete_durability_op(tag, 4096)
            .expect("complete submitted frontier");
        drop(completed);
        assert_eq!(drops_staged.load(Ordering::Acquire), 1);
        assert!(core_staged.close().is_ok());

        // 4. Staged and Submitted Fsync reject close until completion.
        let mut core_fsync = WorkerCore::<DropProbe>::new();
        core_fsync
            .enqueue_durability_fsync(4)
            .expect("enqueue fsync");
        let staged_fsync = core_fsync.stage_sqes(4).expect("stage fsync");
        assert_eq!(staged_fsync.len(), 1);
        assert!(matches!(
            core_fsync.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        let fsync_tag = WorkerSqeTag::fsync(4);
        core_fsync
            .mark_tag_submitted(fsync_tag)
            .expect("submit fsync");
        assert!(matches!(
            core_fsync.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        core_fsync
            .complete_durability_op(fsync_tag, 0)
            .expect("complete fsync");
        assert!(core_fsync.is_idle());
        assert!(core_fsync.close().is_ok());

        // 5. Ambiguous FrontierWrite rejects close and retains buffer until CQE arrives.
        let drops_ambig = Arc::new(AtomicUsize::new(0));
        let mut core_ambig = WorkerCore::new();
        core_ambig
            .enqueue_durability_frontier_write(
                5,
                4096,
                DropProbe::new(4096, Arc::clone(&drops_ambig)),
            )
            .expect("enqueue ambiguous frontier");
        let _ = core_ambig.stage_sqes(4).expect("stage ambiguous frontier");
        let ambig_tag = WorkerSqeTag::frontier_write(5);
        let events = core_ambig
            .mark_staged_tags_ambiguous(&[ambig_tag])
            .expect("mark ambiguous");
        assert!(events.is_empty());
        assert!(matches!(
            core_ambig.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        assert_eq!(drops_ambig.load(Ordering::Acquire), 0);
        let completed_ambig = core_ambig
            .complete_durability_op(ambig_tag, 4096)
            .expect("complete ambiguous frontier");
        assert_eq!(drops_ambig.load(Ordering::Acquire), 0);
        drop(completed_ambig);
        assert_eq!(drops_ambig.load(Ordering::Acquire), 1);
        assert!(core_ambig.is_idle());
        assert!(core_ambig.close().is_ok());
    }

    #[test]
    fn real_io_uring_o_direct_mixed_data_frontier_and_datasync_dispatch() -> Result<()> {
        let base =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-opt/u2-1-direct-tests");
        std::fs::create_dir_all(&base).context("create direct test base directory")?;
        let directory = tempfile::tempdir_in(base).context("create direct test tempdir")?;
        let path = directory.path().join("u2-1-direct.wal");
        File::create(&path)?
            .set_len(16_384)
            .context("pre-size direct WAL file")?;
        let file = File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
            .context("open O_DIRECT WAL file")?;

        let mut ring = match io_uring::IoUring::new(16) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(());
                }
                return Err(error);
            }
        };
        ring.submitter()
            .register_files(&[file.as_raw_fd()])
            .context("register O_DIRECT WAL fd")?;

        let mut core = WorkerCore::<DirectBuf>::new();
        let buffer_pool = ArrayQueue::<DirectBuf>::new(4);
        let slots = Arc::new(GroupSlots::new());
        let mut group_permits = ahash::AHashMap::new();
        let (tx, rx) = crossbeam_channel::unbounded();
        let completion_tx = WorkerCompletionSender::Relay(tx);
        let sync_progress = WalSyncProgress::default();

        let mut data_buf = DirectBuf::new(super::BUFFER_POOL_BUF_SIZE);
        data_buf.as_mut_slice()[..DIRECT_IO_ALIGNMENT].fill(0xA1);
        data_buf.set_len(DIRECT_IO_ALIGNMENT);
        let mut frontier_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        frontier_buf.as_mut_slice().fill(0x5A);
        frontier_buf.set_len(DIRECT_IO_ALIGNMENT);

        let group_id = core
            .enqueue(
                WriteGroup::new(
                    0..1,
                    vec![WriteBuffer::new(data_buf, 0, DIRECT_IO_ALIGNMENT)],
                )
                .map_err(|e| anyhow!("build DATA group: {e:?}"))?,
            )
            .map_err(|e| anyhow!("enqueue DATA group: {e:?}"))?;
        slots.active_groups.fetch_add(1, Ordering::AcqRel);
        group_permits.insert(
            group_id,
            GroupPermit {
                slots: Arc::clone(&slots),
            },
        );
        core.enqueue_durability_frontier_write(41, DIRECT_IO_ALIGNMENT as u64, frontier_buf)
            .map_err(|e| anyhow!("enqueue FRONTIER write: {e:?}"))?;

        let staged = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage mixed SQEs: {e:?}"))?;
        assert_eq!(staged.len(), 2);
        let mut ring_staged = VecDeque::new();
        let mut frontier_user_data = None;
        let mut data_user_data = None;
        for item in staged {
            let (tag, sqe) =
                super::build_staged_sqe(item, None, super::WalSqeDurabilityMode::BufferedFsync)?;
            let user_data = tag.encode().expect("encode tag");
            match tag.kind {
                WorkerSqeKind::FrontierWrite => frontier_user_data = Some(user_data),
                WorkerSqeKind::Data => data_user_data = Some(user_data),
                WorkerSqeKind::Fsync => unreachable!("unexpected fsync SQE"),
            }
            // SAFETY: `core` owns both DirectBufs until `process_completions` drains their CQEs.
            unsafe {
                ring.submission()
                    .push(&sqe)
                    .map_err(|_| anyhow!("push mixed SQE"))?;
            }
            ring_staged.push_back(tag);
        }
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || {
            ring.submit()
        })?;

        let mut cqes = Vec::new();
        while cqes.len() < 2 {
            ring.submit_and_wait(1)?;
            cqes.extend(drain_completions(&mut ring));
        }
        assert_eq!(cqes.len(), 2);
        let frontier_user_data = frontier_user_data.expect("frontier SQE staged");
        let data_user_data = data_user_data.expect("data SQE staged");
        assert_eq!(
            cqes.iter()
                .find(|(user_data, _)| *user_data == frontier_user_data)
                .map(|(_, res)| *res),
            Some(DIRECT_IO_ALIGNMENT as i32)
        );
        assert_eq!(
            cqes.iter()
                .find(|(user_data, _)| *user_data == data_user_data)
                .map(|(_, res)| *res),
            Some(DIRECT_IO_ALIGNMENT as i32)
        );
        let io_event = sync_progress.begin_io_event();
        process_completions(
            cqes,
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            None,
        )?;

        let group_result = rx.try_recv().context("receive DATA group completion")?;
        assert!(group_result.error.is_none());
        assert_eq!(group_result.write_count, 1);
        assert_eq!(group_result.write_bytes, DIRECT_IO_ALIGNMENT as u64);
        assert_eq!(buffer_pool.len(), 1);
        assert!(core.is_idle());

        // Submit Fsync (DATASYNC) on the same registered O_DIRECT fd and dispatch via
        // process_completions.
        core.enqueue_durability_fsync(42)
            .map_err(|e| anyhow!("enqueue fsync: {e:?}"))?;
        let mut staged_fsync = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage fsync: {e:?}"))?;
        assert_eq!(staged_fsync.len(), 1);
        let (fsync_tag, fsync_sqe) = super::build_staged_sqe(
            staged_fsync.pop().expect("staged fsync"),
            None,
            super::WalSqeDurabilityMode::BufferedFsync,
        )?;
        assert_eq!(fsync_tag.kind, WorkerSqeKind::Fsync);
        // SAFETY: `WAL_FD_INDEX` is registered on `ring` and remains valid for the test's lifetime.
        unsafe {
            ring.submission()
                .push(&fsync_sqe)
                .map_err(|_| anyhow!("push fsync SQE"))?;
        }
        ring_staged.push_back(fsync_tag);
        flush_staged_writes(&mut ring_staged, &mut core, &sync_progress, || {
            ring.submit()
        })?;
        ring.submit_and_wait(1)?;
        let fsync_cqes = drain_completions(&mut ring);
        assert_eq!(fsync_cqes.len(), 1);
        assert_eq!(
            fsync_cqes[0].0,
            fsync_tag.encode().expect("encode fsync tag")
        );
        assert_eq!(fsync_cqes[0].1, 0);
        let fsync_io_event = sync_progress.begin_io_event();
        process_completions(
            fsync_cqes,
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &fsync_io_event,
            None,
        )?;
        assert!(core.is_idle());
        assert!(core.close().is_ok());

        let on_disk = std::fs::read(&path)?;
        assert!(on_disk[0..DIRECT_IO_ALIGNMENT].iter().all(|&b| b == 0xA1));
        assert!(
            on_disk[DIRECT_IO_ALIGNMENT..2 * DIRECT_IO_ALIGNMENT]
                .iter()
                .all(|&b| b == 0x5A)
        );
        Ok(())
    }

    struct EintrRetryHandler {
        observed: Vec<(super::DurabilitySqeKind, u64, i32, usize)>,
    }

    impl super::DurabilityCqeHandler<DropProbe> for EintrRetryHandler {
        fn on_durability_terminal(
            &mut self,
            terminal: super::DurabilityTerminal<DropProbe>,
        ) -> Result<super::DurabilityNextOp<DropProbe>> {
            let super::DurabilityTerminal::Completed(completed) = terminal else {
                anyhow::bail!("unexpected cancellation in EintrRetryHandler");
            };
            self.observed.push((
                completed.kind,
                completed.token,
                completed.result,
                completed.write_len,
            ));
            match (completed.kind, completed.result) {
                (super::DurabilitySqeKind::FrontierWrite, r) if r == -libc::EINTR => {
                    let buffer = completed
                        .buffer
                        .context("EINTR frontier retry requires owned buffer")?;
                    Ok(super::DurabilityNextOp::EnqueueFrontierWrite {
                        token: completed.token + 1,
                        file_offset: 4096,
                        buffer,
                    })
                }
                (super::DurabilitySqeKind::FrontierWrite, 4096) => {
                    Ok(super::DurabilityNextOp::EnqueueFsync {
                        token: completed.token + 1,
                    })
                }
                (super::DurabilitySqeKind::Fsync, r) if r == -libc::EINTR => {
                    Ok(super::DurabilityNextOp::EnqueueFsync {
                        token: completed.token + 1,
                    })
                }
                (super::DurabilitySqeKind::Fsync, 0) => Ok(super::DurabilityNextOp::None),
                other => anyhow::bail!("unexpected durability CQE in handler: {other:?}"),
            }
        }

        fn on_durability_enqueue_failed(&mut self, _kind: super::DurabilitySqeKind, _token: u64) {
            panic!("unexpected enqueue failure in EintrRetryHandler");
        }
    }

    #[test]
    fn linked_frontier_waits_for_both_cqes_and_validates_results() -> Result<()> {
        for (head, tail, reverse, failed) in [
            (4096, 0, false, false),
            (4096, 0, true, false),
            (4095, 0, true, true),
            (-libc::EIO, -libc::ECANCELED, false, true),
            (4096, -libc::ECANCELED, true, true),
            (4096, -libc::EIO, false, true),
            (-libc::EINTR, -libc::ECANCELED, true, false),
            (4096, -libc::EINTR, false, false),
        ] {
            let drops = Arc::new(AtomicUsize::new(0));
            let mut core = WorkerCore::new();
            let buffer_pool = ArrayQueue::new(1);
            let slots = Arc::new(GroupSlots::new());
            let mut group_permits = ahash::AHashMap::new();
            let (tx, _rx) = crossbeam_channel::unbounded();
            let completion_tx = WorkerCompletionSender::Relay(tx);
            let sync_progress = WalSyncProgress::default();
            let io_event = sync_progress.begin_io_event();
            let mut handler = EintrRetryHandler {
                observed: Vec::new(),
            };

            core.enable_linked_frontier();
            core.enqueue_durability_frontier_write(
                1,
                4096,
                DropProbe::new_filled(4096, 0x33, Arc::clone(&drops)),
            )
            .map_err(|e| anyhow!("enqueue frontier: {e:?}"))?;
            let mut staged = Vec::new();
            core.stage_sqes_into(4, &mut staged)
                .map_err(|e| anyhow!("stage frontier 1: {e:?}"))?;
            core.mark_tag_submitted(WorkerSqeTag::frontier_write(1))
                .map_err(|e| anyhow!("submit frontier 1: {e:?}"))?;

            assert_eq!(staged.len(), 2);
            core.mark_tag_submitted(WorkerSqeTag::fsync(1)).unwrap();
            let mut events = [
                (WorkerSqeTag::frontier_write(1).encode().unwrap(), head),
                (WorkerSqeTag::fsync(1).encode().unwrap(), tail),
            ];
            if reverse {
                events.reverse();
            }
            process_completions(
                vec![events[0]],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                Some(&mut handler),
            )?;
            assert!(handler.observed.is_empty());
            assert!(!core.can_accept_durability_op());
            assert_eq!(drops.load(Ordering::Acquire), 0);
            let result = process_completions(
                vec![events[1]],
                &mut core,
                &buffer_pool,
                &mut group_permits,
                &completion_tx,
                &slots,
                &io_event,
                Some(&mut handler),
            );
            assert_eq!(result.is_err(), failed);
            assert_eq!(
                handler.observed[0],
                (super::DurabilitySqeKind::FrontierWrite, 1, head, 4096)
            );
            if head == 4096 {
                assert_eq!(
                    handler.observed[1],
                    (super::DurabilitySqeKind::Fsync, 2, tail, 0)
                );
            } else {
                assert_eq!(handler.observed.len(), 1);
            }
            assert_eq!(
                drops.load(Ordering::Acquire),
                usize::from(head != -libc::EINTR)
            );
            assert_eq!(
                core.has_active_durability_op(),
                head == -libc::EINTR || tail == -libc::EINTR
            );
        }
        Ok(())
    }

    #[test]
    fn linked_frontier_requires_adjacent_slots_and_unsplit_submit() {
        for limit in [1, 2] {
            let mut core = WorkerCore::new();
            core.enable_linked_frontier();
            core.enqueue_durability_frontier_write(
                1,
                4096,
                DropProbe::new_filled(4096, 0x33, Arc::new(AtomicUsize::new(0))),
            )
            .unwrap();
            let mut staged = Vec::new();
            core.stage_sqes_into(limit, &mut staged).unwrap();
            assert_eq!(staged.len(), limit);
            assert_eq!(core.linked_pair.is_some(), limit == 2);
            let mut tags = [WorkerSqeTag::frontier_write(1), WorkerSqeTag::fsync(1)]
                .into_iter()
                .take(limit)
                .collect();
            assert!(core.check_linked_prefix(&tags, 0).is_ok());
            assert_eq!(core.check_linked_prefix(&tags, 1).is_err(), limit == 2);
            assert!(core.check_linked_prefix(&tags, limit).is_ok());
            if limit == 2 {
                let mut calls = 0;
                let result = super::flush_staged_writes(
                    &mut tags,
                    &mut core,
                    &WalSyncProgress::default(),
                    || {
                        calls += 1;
                        Ok(1)
                    },
                );
                assert!(result.unwrap_err().to_string().contains("split a linked"));
                assert_eq!(calls, 1);
                assert_eq!(tags.len(), 2);
                core.mark_staged_tags_ambiguous(tags.make_contiguous())
                    .unwrap();
            }
        }
    }

    #[test]
    fn process_completions_hands_raw_eintr_cqe_and_buffer_to_handler() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        let buffer_pool = ArrayQueue::new(1);
        let slots = Arc::new(GroupSlots::new());
        let mut group_permits = ahash::AHashMap::new();
        let (tx, _rx) = crossbeam_channel::unbounded();
        let completion_tx = WorkerCompletionSender::Relay(tx);
        let sync_progress = WalSyncProgress::default();
        let io_event = sync_progress.begin_io_event();
        let mut handler = EintrRetryHandler {
            observed: Vec::new(),
        };

        core.enqueue_durability_frontier_write(
            1,
            4096,
            DropProbe::new_filled(4096, 0x33, Arc::clone(&drops)),
        )
        .map_err(|e| anyhow!("enqueue frontier: {e:?}"))?;
        let mut staged = Vec::new();
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage frontier 1: {e:?}"))?;
        core.mark_tag_submitted(WorkerSqeTag::frontier_write(1))
            .map_err(|e| anyhow!("submit frontier 1: {e:?}"))?;

        // -EINTR on FrontierWrite must hand raw CQE + buffer to handler and enqueue token 2.
        process_completions(
            vec![(
                WorkerSqeTag::frontier_write(1).encode().unwrap(),
                -libc::EINTR,
            )],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            Some(&mut handler),
        )?;
        assert_eq!(drops.load(Ordering::Acquire), 0);
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage frontier 2: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        core.mark_tag_submitted(WorkerSqeTag::frontier_write(2))
            .map_err(|e| anyhow!("submit frontier 2: {e:?}"))?;

        // Full FrontierWrite advances to Fsync (token 3), retiring the buffer.
        process_completions(
            vec![(WorkerSqeTag::frontier_write(2).encode().unwrap(), 4096)],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            Some(&mut handler),
        )?;
        assert_eq!(drops.load(Ordering::Acquire), 1);

        // -EINTR on Fsync (token 3) retries with token 4; 0 completes cleanly.
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage fsync 3: {e:?}"))?;
        core.mark_tag_submitted(WorkerSqeTag::fsync(3))
            .map_err(|e| anyhow!("submit fsync 3: {e:?}"))?;
        process_completions(
            vec![(WorkerSqeTag::fsync(3).encode().unwrap(), -libc::EINTR)],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            Some(&mut handler),
        )?;
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage fsync 4: {e:?}"))?;
        core.mark_tag_submitted(WorkerSqeTag::fsync(4))
            .map_err(|e| anyhow!("submit fsync 4: {e:?}"))?;
        process_completions(
            vec![(WorkerSqeTag::fsync(4).encode().unwrap(), 0)],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            Some(&mut handler),
        )?;

        assert!(core.is_idle());
        assert_eq!(
            handler.observed,
            vec![
                (
                    super::DurabilitySqeKind::FrontierWrite,
                    1,
                    -libc::EINTR,
                    4096
                ),
                (super::DurabilitySqeKind::FrontierWrite, 2, 4096, 4096),
                (super::DurabilitySqeKind::Fsync, 3, -libc::EINTR, 0),
                (super::DurabilitySqeKind::Fsync, 4, 0, 0),
            ]
        );
        Ok(())
    }

    #[test]
    fn process_completions_follow_up_enqueue_failure_notifies_handler() -> Result<()> {
        struct BadFollowUpHandler {
            failed: Option<(super::DurabilitySqeKind, u64)>,
        }

        impl super::DurabilityCqeHandler<DropProbe> for BadFollowUpHandler {
            fn on_durability_terminal(
                &mut self,
                terminal: super::DurabilityTerminal<DropProbe>,
            ) -> Result<super::DurabilityNextOp<DropProbe>> {
                let super::DurabilityTerminal::Completed(completed) = terminal else {
                    anyhow::bail!("unexpected cancellation");
                };
                // Return a FrontierWrite with an unaligned offset so WorkerCore rejects it.
                let buffer = completed.buffer.context("expected buffer")?;
                Ok(super::DurabilityNextOp::EnqueueFrontierWrite {
                    token: completed.token + 1,
                    file_offset: 4097,
                    buffer,
                })
            }

            fn on_durability_enqueue_failed(&mut self, kind: super::DurabilitySqeKind, token: u64) {
                self.failed = Some((kind, token));
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::new();
        let buffer_pool = ArrayQueue::new(1);
        let slots = Arc::new(GroupSlots::new());
        let mut group_permits = ahash::AHashMap::new();
        let (tx, _rx) = crossbeam_channel::unbounded();
        let completion_tx = WorkerCompletionSender::Relay(tx);
        let sync_progress = WalSyncProgress::default();
        let io_event = sync_progress.begin_io_event();
        let mut handler = BadFollowUpHandler { failed: None };

        core.enqueue_durability_frontier_write(
            1,
            4096,
            DropProbe::new_filled(4096, 0x77, Arc::clone(&drops)),
        )
        .map_err(|e| anyhow!("enqueue frontier: {e:?}"))?;
        let mut staged = Vec::new();
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage frontier: {e:?}"))?;
        core.mark_tag_submitted(WorkerSqeTag::frontier_write(1))
            .map_err(|e| anyhow!("submit frontier: {e:?}"))?;

        let err = process_completions(
            vec![(
                WorkerSqeTag::frontier_write(1).encode().unwrap(),
                -libc::EINTR,
            )],
            &mut core,
            &buffer_pool,
            &mut group_permits,
            &completion_tx,
            &slots,
            &io_event,
            Some(&mut handler),
        )
        .expect_err("unaligned follow-up enqueue must fail");
        assert!(err.to_string().contains("follow-up"));
        assert_eq!(
            handler.failed,
            Some((super::DurabilitySqeKind::FrontierWrite, 2))
        );
        assert!(core.is_idle());
        assert_eq!(drops.load(Ordering::Acquire), 1);
        Ok(())
    }

    #[test]
    fn enqueue_group_without_wake_signals_worker_before_slot_capacity_wait() -> Result<()> {
        let slots = Arc::new(GroupSlots::with_limit(1));
        let wake = Arc::new(WorkerWake::new()?);
        let sync_progress = Arc::new(WalSyncProgress::default());
        let (tx, rx) = crossbeam_channel::unbounded();
        let client: super::IoWorkerClient<DropProbe> = super::IoWorkerClient {
            commands: tx,
            slots: Arc::clone(&slots),
            wake: Arc::clone(&wake),
            sync_progress,
            marker: std::marker::PhantomData,
        };

        let drops = Arc::new(AtomicUsize::new(0));
        let drops_for_group = Arc::clone(&drops);
        let make_group = move |ticket: u64, fill: u8| -> WriteGroup<DropProbe> {
            let mut writes = WriteGroupBuffers::with_capacity(1);
            writes.push(WriteBuffer::new(
                DropProbe::new_filled(4096, fill, Arc::clone(&drops_for_group)),
                ticket * 4096,
                4096,
            ));
            WriteGroup::new(ticket..(ticket + 1), writes).expect("build single-write group")
        };

        // Mark worker as waiting on ring/eventfd progress; the mock worker will
        // not drain `rx` until `wake.fd` becomes readable.
        wake.waiting_for_progress.store(true, Ordering::SeqCst);
        let worker_wake = Arc::clone(&wake);
        let worker_handle = std::thread::spawn(move || -> Result<Vec<u64>> {
            let mut received = Vec::new();
            let mut pollfd = libc::pollfd {
                fd: worker_wake.fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // Wait up to 2s for the eventfd wakeup triggered by slot-capacity wait.
            // SAFETY: `pollfd` points to a valid `libc::pollfd` for `worker_wake.fd` with length 1.
            let ready = unsafe { libc::poll(&mut pollfd, 1, 2_000) };
            anyhow::ensure!(
                ready == 1 && (pollfd.revents & libc::POLLIN) != 0,
                "timed out waiting for worker eventfd signal during slot-capacity wait"
            );
            worker_wake
                .waiting_for_progress
                .store(false, Ordering::SeqCst);
            worker_wake.drain()?;

            // Drain group 0 first (releasing its GroupPermit so group 1 can enqueue),
            // then drain group 1.
            for _ in 0..2 {
                match rx.recv_timeout(Duration::from_secs(2))? {
                    WorkerCommand::Group { id, group, permit } => {
                        received.push(id.0);
                        drop(group);
                        drop(permit);
                    }
                    other => anyhow::bail!(
                        "unexpected worker command: {:?}",
                        std::mem::discriminant(&other)
                    ),
                }
            }

            Ok(received)
        });

        // First enqueue fills the single slot without waking the worker.
        let id0 = client.enqueue_group_without_wake(make_group(0, 0x11))?;
        assert!(!wake.pending.load(Ordering::Acquire));

        // Second enqueue hits `active_groups >= limit (1)` and must signal the
        // worker before waiting on `slots.available`, avoiding deadlock.
        let id1 = client.enqueue_group_without_wake(make_group(1, 0x22))?;
        client.signal_worker_if_waiting();

        let received = worker_handle
            .join()
            .map_err(|_| anyhow!("mock worker panicked"))??;
        assert_eq!(received, vec![id0, id1]);
        assert_eq!(drops.load(Ordering::Acquire), 2);
        Ok(())
    }

    #[test]
    fn wait_for_worker_progress_wakes_on_deadline() {
        let (fake_cq, _peer) = UnixStream::pair().expect("fake CQ socket");
        let wake = WorkerWake::new().expect("eventfd");
        let started = std::time::Instant::now();
        let deadline = started + Duration::from_millis(10);

        let command_ready =
            wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, Some(deadline), || false)
                .expect("wait_for_worker_progress returns on deadline");
        assert!(!command_ready);
        assert!(started.elapsed() >= Duration::from_millis(5));
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(!wake.waiting_for_progress.load(Ordering::SeqCst));
    }

    #[test]
    fn worker_graceful_shutdown_drains_ready_durability_op_instead_of_cancelling() -> Result<()> {
        struct GracefulShutdownHandler {
            completed: Vec<(super::DurabilitySqeKind, u64, i32)>,
            cancelled: usize,
            idle: bool,
        }

        impl super::DurabilityCqeHandler<DirectBuf> for GracefulShutdownHandler {
            fn on_durability_terminal(
                &mut self,
                terminal: super::DurabilityTerminal<DirectBuf>,
            ) -> Result<super::DurabilityNextOp<DirectBuf>> {
                match terminal {
                    super::DurabilityTerminal::Completed(completed) => {
                        self.completed
                            .push((completed.kind, completed.token, completed.result));
                        match completed.kind {
                            super::DurabilitySqeKind::FrontierWrite => {
                                assert_eq!(completed.result, DIRECT_IO_ALIGNMENT as i32);
                                Ok(super::DurabilityNextOp::EnqueueFsync {
                                    token: completed.token + 1,
                                })
                            }
                            super::DurabilitySqeKind::Fsync => {
                                assert_eq!(completed.result, 0);
                                self.idle = true;
                                Ok(super::DurabilityNextOp::None)
                            }
                        }
                    }
                    super::DurabilityTerminal::Cancelled { .. } => {
                        self.cancelled += 1;
                        self.idle = true;
                        Ok(super::DurabilityNextOp::None)
                    }
                }
            }

            fn on_durability_enqueue_failed(
                &mut self,
                _kind: super::DurabilitySqeKind,
                _token: u64,
            ) {
                panic!("unexpected enqueue failure");
            }

            fn durability_is_idle(&self) -> bool {
                self.idle
            }
        }

        let base =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-opt/u2-2b-shutdown-tests");
        std::fs::create_dir_all(&base).context("create shutdown test base directory")?;
        let directory = tempfile::tempdir_in(base).context("create shutdown test tempdir")?;
        let path = directory.path().join("u2-2b-shutdown.wal");
        File::create(&path)?
            .set_len(16_384)
            .context("pre-size WAL file")?;
        let file = File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
            .context("open O_DIRECT WAL file")?;

        let mut ring = match io_uring::IoUring::new(16) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(());
                }
                return Err(error);
            }
        };
        ring.submitter()
            .register_files(&[file.as_raw_fd()])
            .context("register WAL fd")?;

        let mut core = WorkerCore::<DirectBuf>::new();
        let mut frontier_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        frontier_buf.as_mut_slice().fill(0x5C);
        frontier_buf.set_len(DIRECT_IO_ALIGNMENT);
        core.enqueue_durability_frontier_write(1, 4096, frontier_buf)
            .map_err(|e| anyhow!("enqueue Ready FrontierWrite: {e:?}"))?;

        let buffer_pool = ArrayQueue::new(1);
        let (cmd_tx, cmd_rx) = crossbeam_channel::unbounded();
        let (comp_tx, _comp_rx) = crossbeam_channel::unbounded();
        let completions = WorkerCompletionSender::Relay(comp_tx);
        let slots = GroupSlots::new();
        let wake = WorkerWake::new()?;
        let sync_progress = WalSyncProgress::default();
        let mut group_permits = ahash::AHashMap::new();
        let mut ring_staged = VecDeque::new();
        let (shutdown_tx, shutdown_rx) = bounded(1);
        cmd_tx
            .send(WorkerCommand::Shutdown(shutdown_tx))
            .map_err(|_| anyhow!("send shutdown"))?;

        let mut shutdown_reply = None;
        let mut stopping = false;
        let mut handler = GracefulShutdownHandler {
            completed: Vec::new(),
            cancelled: 0,
            idle: false,
        };

        super::run_worker_loop(
            &mut ring,
            &buffer_pool,
            &cmd_rx,
            &completions,
            &slots,
            &wake,
            &sync_progress,
            None,
            &mut core,
            &mut group_permits,
            &mut ring_staged,
            &mut shutdown_reply,
            &mut stopping,
            Some(&mut handler),
        )?;

        assert_eq!(handler.cancelled, 0);
        assert!(handler.idle);
        assert_eq!(
            handler.completed,
            vec![
                (
                    super::DurabilitySqeKind::FrontierWrite,
                    1,
                    DIRECT_IO_ALIGNMENT as i32
                ),
                (super::DurabilitySqeKind::Fsync, 2, 0),
            ]
        );
        assert!(shutdown_rx.try_recv()?.is_ok());
        assert!(core.is_idle());
        Ok(())
    }

    struct DrainCapObservation {
        /// `(durability_kind, data_sqes_in_same_batch)` for the first batch
        /// containing `FrontierWrite`.
        frontier_stage_batch: Option<(super::WorkerSqeKind, usize)>,
        /// Total DATA SQEs staged across all batches.
        total_data_sqes_staged: usize,
        /// Number of batches containing DATA SQEs staged after `FrontierWrite`.
        data_batches_after_frontier: usize,
    }

    fn run_drain_cap_case(
        cap: Option<usize>,
        queued_groups: usize,
    ) -> Result<Option<DrainCapObservation>> {
        struct DrainCapHandler {
            cap: Option<usize>,
            frontier_staged: bool,
            frontier_completed: bool,
            fsync_completed: bool,
            frontier_stage_batch: Option<(super::WorkerSqeKind, usize)>,
            total_data_sqes_staged: usize,
            data_batches_after_frontier: usize,
        }

        impl super::DurabilityCqeHandler<DirectBuf> for DrainCapHandler {
            fn durability_ready_data_drain_cap(&self) -> Option<usize> {
                self.cap
            }

            fn on_test_sqes_staged(&mut self, staged: &[super::StagedSqe]) {
                let data_count = staged
                    .iter()
                    .filter(|sqe| matches!(sqe, super::StagedSqe::Data(_)))
                    .count();
                self.total_data_sqes_staged += data_count;
                let mut saw_frontier = false;
                for sqe in staged {
                    if let super::StagedSqe::Durability(op) = sqe
                        && op.kind == super::WorkerSqeKind::FrontierWrite
                    {
                        saw_frontier = true;
                        assert_eq!(
                            self.frontier_stage_batch, None,
                            "expected FrontierWrite to be staged exactly once"
                        );
                        self.frontier_stage_batch = Some((op.kind, data_count));
                    }
                }
                if saw_frontier {
                    self.frontier_staged = true;
                } else if self.frontier_staged && data_count > 0 {
                    self.data_batches_after_frontier += 1;
                }
            }

            fn poll_durability(
                &mut self,
                _now: std::time::Instant,
            ) -> Result<super::DurabilityNextOp<DirectBuf>> {
                Ok(super::DurabilityNextOp::None)
            }

            fn on_durability_terminal(
                &mut self,
                terminal: super::DurabilityTerminal<DirectBuf>,
            ) -> Result<super::DurabilityNextOp<DirectBuf>> {
                match terminal {
                    super::DurabilityTerminal::Completed(completed) => match completed.kind {
                        super::DurabilitySqeKind::FrontierWrite => {
                            assert_eq!(completed.result, DIRECT_IO_ALIGNMENT as i32);
                            self.frontier_completed = true;
                            Ok(super::DurabilityNextOp::EnqueueFsync {
                                token: completed.token + 1,
                            })
                        }
                        super::DurabilitySqeKind::Fsync => {
                            assert_eq!(completed.result, 0);
                            self.fsync_completed = true;
                            Ok(super::DurabilityNextOp::None)
                        }
                    },
                    super::DurabilityTerminal::Cancelled { .. } => {
                        panic!("unexpected durability cancellation")
                    }
                }
            }

            fn on_durability_enqueue_failed(
                &mut self,
                _kind: super::DurabilitySqeKind,
                _token: u64,
            ) {
                panic!("unexpected enqueue failure");
            }

            fn durability_is_idle(&self) -> bool {
                self.fsync_completed
            }
        }

        let base =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-opt/drain-cap-unit-tests");
        std::fs::create_dir_all(&base).context("create drain cap test base directory")?;
        let directory = tempfile::tempdir_in(base).context("create drain cap test tempdir")?;
        let path = directory.path().join("drain-cap.wal");
        File::create(&path)?
            .set_len(128 * 1024)
            .context("pre-size WAL file")?;
        let file = File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
            .context("open O_DIRECT WAL file")?;

        let mut ring = match io_uring::IoUring::new(32) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(None);
                }
                return Err(error);
            }
        };
        ring.submitter()
            .register_files(&[file.as_raw_fd()])
            .context("register WAL fd")?;
        let mut core = WorkerCore::<DirectBuf>::with_limits(false, 64);
        core.set_max_active_durability_ops(2);
        let mut frontier_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        frontier_buf.as_mut_slice().fill(0xA5);
        frontier_buf.set_len(DIRECT_IO_ALIGNMENT);
        core.enqueue_durability_frontier_write(1, 0, frontier_buf)
            .map_err(|e| anyhow!("enqueue Ready FrontierWrite: {e:?}"))?;

        let buffer_pool = ArrayQueue::new(queued_groups.max(1));
        let (cmd_tx, cmd_rx) = crossbeam_channel::unbounded();
        let (comp_tx, comp_rx) = crossbeam_channel::unbounded();
        let completions = WorkerCompletionSender::Relay(comp_tx);
        let slots = Arc::new(GroupSlots::with_limit(64));
        let wake = WorkerWake::new()?;
        let sync_progress = WalSyncProgress::default();
        let mut group_permits = ahash::AHashMap::new();
        let mut ring_staged = VecDeque::new();

        for idx in 0..queued_groups {
            let mut data_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
            data_buf.as_mut_slice().fill((idx as u8).wrapping_add(1));
            data_buf.set_len(DIRECT_IO_ALIGNMENT);
            let file_offset = ((idx + 1) * DIRECT_IO_ALIGNMENT) as u64;
            let mut writes = WriteGroupBuffers::with_capacity(1);
            writes.push(WriteBuffer::new(data_buf, file_offset, DIRECT_IO_ALIGNMENT));
            let ticket = idx as u64;
            let group = WriteGroup::new(ticket..ticket + 1, writes)
                .map_err(|e| anyhow!("build test WriteGroup: {e:?}"))?;
            slots.active_groups.fetch_add(1, Ordering::AcqRel);
            let permit = GroupPermit {
                slots: Arc::clone(&slots),
            };
            cmd_tx
                .send(WorkerCommand::Group {
                    id: GroupId(idx as u64),
                    group,
                    permit,
                })
                .map_err(|_| anyhow!("send data group"))?;
        }
        let (shutdown_tx, shutdown_rx) = bounded(1);
        cmd_tx
            .send(WorkerCommand::Shutdown(shutdown_tx))
            .map_err(|_| anyhow!("send shutdown"))?;

        let mut shutdown_reply = None;
        let mut stopping = false;
        let mut handler = DrainCapHandler {
            cap,
            frontier_staged: false,
            frontier_completed: false,
            fsync_completed: false,
            frontier_stage_batch: None,
            total_data_sqes_staged: 0,
            data_batches_after_frontier: 0,
        };

        super::run_worker_loop(
            &mut ring,
            &buffer_pool,
            &cmd_rx,
            &completions,
            &slots,
            &wake,
            &sync_progress,
            None,
            &mut core,
            &mut group_permits,
            &mut ring_staged,
            &mut shutdown_reply,
            &mut stopping,
            Some(&mut handler),
        )?;

        assert!(handler.frontier_completed);
        assert!(handler.fsync_completed);
        assert!(shutdown_rx.try_recv()?.is_ok());
        let completed_groups: Vec<_> = comp_rx.try_iter().collect();
        assert_eq!(completed_groups.len(), queued_groups);
        for item in completed_groups {
            assert!(
                item.error.is_none(),
                "unexpected group error: {:?}",
                item.error
            );
        }
        assert!(core.is_idle());
        Ok(Some(DrainCapObservation {
            frontier_stage_batch: handler.frontier_stage_batch,
            total_data_sqes_staged: handler.total_data_sqes_staged,
            data_batches_after_frontier: handler.data_batches_after_frontier,
        }))
    }

    #[test]
    fn durability_ready_data_drain_cap_none_drains_all_queued_data_with_frontier() -> Result<()> {
        let Some(obs) = run_drain_cap_case(None, 10)? else {
            return Ok(());
        };
        assert_eq!(
            obs.frontier_stage_batch,
            Some((super::WorkerSqeKind::FrontierWrite, 10))
        );
        assert_eq!(obs.total_data_sqes_staged, 10);
        assert_eq!(obs.data_batches_after_frontier, 0);
        Ok(())
    }

    #[test]
    fn durability_ready_data_drain_cap_zero_submits_durability_before_draining_queued_data()
    -> Result<()> {
        let Some(obs) = run_drain_cap_case(Some(0), 10)? else {
            return Ok(());
        };
        assert_eq!(
            obs.frontier_stage_batch,
            Some((super::WorkerSqeKind::FrontierWrite, 0))
        );
        assert_eq!(obs.total_data_sqes_staged, 10);
        assert!(
            obs.data_batches_after_frontier >= 1,
            "expected queued DATA groups to drain once FrontierWrite was Submitted"
        );
        Ok(())
    }

    #[test]
    fn durability_ready_data_drain_cap_eight_limits_drained_data_groups_when_durability_ready()
    -> Result<()> {
        let Some(obs) = run_drain_cap_case(Some(8), 10)? else {
            return Ok(());
        };
        assert_eq!(
            obs.frontier_stage_batch,
            Some((super::WorkerSqeKind::FrontierWrite, 8))
        );
        assert_eq!(obs.total_data_sqes_staged, 10);
        assert!(
            obs.data_batches_after_frontier >= 1,
            "expected remaining 2 DATA groups to drain after FrontierWrite was Submitted"
        );
        Ok(())
    }

    #[test]
    fn durability_ready_data_drain_cap_preserves_preexisting_ring_staged_order() -> Result<()> {
        struct PreStagedHandler {
            seen_batches: Vec<(usize, usize)>,
            frontier_completed: bool,
            fsync_completed: bool,
        }

        impl super::DurabilityCqeHandler<DirectBuf> for PreStagedHandler {
            fn durability_ready_data_drain_cap(&self) -> Option<usize> {
                Some(0)
            }

            fn on_test_sqes_staged(&mut self, staged: &[super::StagedSqe]) {
                let dur = staged
                    .iter()
                    .filter(|s| matches!(s, super::StagedSqe::Durability(_)))
                    .count();
                let data = staged
                    .iter()
                    .filter(|s| matches!(s, super::StagedSqe::Data(_)))
                    .count();
                if dur > 0 || data > 0 {
                    self.seen_batches.push((dur, data));
                }
            }

            fn poll_durability(
                &mut self,
                _now: std::time::Instant,
            ) -> Result<super::DurabilityNextOp<DirectBuf>> {
                Ok(super::DurabilityNextOp::None)
            }

            fn on_durability_terminal(
                &mut self,
                terminal: super::DurabilityTerminal<DirectBuf>,
            ) -> Result<super::DurabilityNextOp<DirectBuf>> {
                match terminal {
                    super::DurabilityTerminal::Completed(completed) => match completed.kind {
                        super::DurabilitySqeKind::FrontierWrite => {
                            assert_eq!(completed.result, DIRECT_IO_ALIGNMENT as i32);
                            self.frontier_completed = true;
                            Ok(super::DurabilityNextOp::EnqueueFsync {
                                token: completed.token + 1,
                            })
                        }
                        super::DurabilitySqeKind::Fsync => {
                            assert_eq!(completed.result, 0);
                            self.fsync_completed = true;
                            Ok(super::DurabilityNextOp::None)
                        }
                    },
                    super::DurabilityTerminal::Cancelled { .. } => {
                        panic!("unexpected durability cancellation")
                    }
                }
            }

            fn on_durability_enqueue_failed(
                &mut self,
                _kind: super::DurabilitySqeKind,
                _token: u64,
            ) {
                panic!("unexpected enqueue failure");
            }

            fn durability_is_idle(&self) -> bool {
                self.fsync_completed
            }
        }

        let base =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wal-opt/drain-cap-unit-tests");
        std::fs::create_dir_all(&base).context("create drain cap test base directory")?;
        let directory = tempfile::tempdir_in(base).context("create drain cap test tempdir")?;
        let path = directory.path().join("drain-cap-prestaged.wal");
        File::create(&path)?
            .set_len(64 * 1024)
            .context("pre-size WAL file")?;
        let file = File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(&path)
            .context("open O_DIRECT WAL file")?;

        let mut ring = match io_uring::IoUring::new(32) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(());
                }
                return Err(error);
            }
        };
        ring.submitter()
            .register_files(&[file.as_raw_fd()])
            .context("register WAL fd")?;

        let mut core = WorkerCore::<DirectBuf>::with_limits(false, 16);
        core.set_max_active_durability_ops(2);

        // Pre-stage one DATA SQE into `core` and the io_uring SQ so `ring_staged` is non-empty
        // before the Ready `FrontierWrite` arrives.
        let mut pre_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        pre_buf.as_mut_slice().fill(0x11);
        pre_buf.set_len(DIRECT_IO_ALIGNMENT);
        let mut pre_writes = WriteGroupBuffers::with_capacity(1);
        pre_writes.push(WriteBuffer::new(
            pre_buf,
            DIRECT_IO_ALIGNMENT as u64,
            DIRECT_IO_ALIGNMENT,
        ));
        let pre_group = WriteGroup::new(0..1, pre_writes)
            .map_err(|e| anyhow!("build pre-staged WriteGroup: {e:?}"))?;
        let pre_id = core
            .enqueue(pre_group)
            .map_err(|e| anyhow!("enqueue pre-staged group: {e:?}"))?;
        assert_eq!(pre_id, GroupId(0));
        let mut pre_staged = Vec::new();
        core.stage_sqes_into(1, &mut pre_staged)
            .map_err(|e| anyhow!("stage pre-existing DATA SQE: {e:?}"))?;
        assert_eq!(pre_staged.len(), 1);
        let (pre_tag, pre_sqe) = super::build_staged_sqe(
            pre_staged.pop().expect("one pre-staged SQE"),
            None,
            super::WalSqeDurabilityMode::BufferedFsync,
        )?;
        // SAFETY: `core` owns `pre_buf` until its CQE is consumed, and `ring` is local to
        // this test thread with no SQPOLL mode.
        unsafe {
            ring.submission()
                .push(&pre_sqe)
                .map_err(|_| anyhow!("push pre-staged SQE"))?;
        }
        let mut ring_staged = VecDeque::new();
        ring_staged.push_back(pre_tag);

        let mut frontier_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        frontier_buf.as_mut_slice().fill(0xA5);
        frontier_buf.set_len(DIRECT_IO_ALIGNMENT);
        core.enqueue_durability_frontier_write(1, 0, frontier_buf)
            .map_err(|e| anyhow!("enqueue Ready FrontierWrite: {e:?}"))?;

        let buffer_pool = ArrayQueue::new(4);
        let (cmd_tx, cmd_rx) = crossbeam_channel::unbounded();
        let (comp_tx, comp_rx) = crossbeam_channel::unbounded();
        let completions = WorkerCompletionSender::Relay(comp_tx);
        let slots = Arc::new(GroupSlots::with_limit(16));
        let wake = WorkerWake::new()?;
        let sync_progress = WalSyncProgress::default();
        let mut group_permits = ahash::AHashMap::new();
        slots.active_groups.fetch_add(1, Ordering::AcqRel);
        group_permits.insert(
            pre_id,
            GroupPermit {
                slots: Arc::clone(&slots),
            },
        );

        let mut late_buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        late_buf.as_mut_slice().fill(0x22);
        late_buf.set_len(DIRECT_IO_ALIGNMENT);
        let mut late_writes = WriteGroupBuffers::with_capacity(1);
        late_writes.push(WriteBuffer::new(
            late_buf,
            (2 * DIRECT_IO_ALIGNMENT) as u64,
            DIRECT_IO_ALIGNMENT,
        ));
        let late_group = WriteGroup::new(1..2, late_writes)
            .map_err(|e| anyhow!("build late WriteGroup: {e:?}"))?;
        slots.active_groups.fetch_add(1, Ordering::AcqRel);
        cmd_tx
            .send(WorkerCommand::Group {
                id: GroupId(1),
                group: late_group,
                permit: GroupPermit {
                    slots: Arc::clone(&slots),
                },
            })
            .map_err(|_| anyhow!("send late group"))?;
        let (shutdown_tx, shutdown_rx) = bounded(1);
        cmd_tx
            .send(WorkerCommand::Shutdown(shutdown_tx))
            .map_err(|_| anyhow!("send shutdown"))?;

        let mut shutdown_reply = None;
        let mut stopping = false;
        let mut handler = PreStagedHandler {
            seen_batches: Vec::new(),
            frontier_completed: false,
            fsync_completed: false,
        };

        super::run_worker_loop(
            &mut ring,
            &buffer_pool,
            &cmd_rx,
            &completions,
            &slots,
            &wake,
            &sync_progress,
            None,
            &mut core,
            &mut group_permits,
            &mut ring_staged,
            &mut shutdown_reply,
            &mut stopping,
            Some(&mut handler),
        )?;

        assert!(handler.frontier_completed);
        assert!(handler.fsync_completed);
        assert!(shutdown_rx.try_recv()?.is_ok());
        assert_eq!(comp_rx.try_iter().count(), 2);
        // The pre-staged DATA SQE was flushed before the Ready FrontierWrite was staged,
        // and the Ready FrontierWrite was staged with 0 newly drained DATA groups.
        assert_eq!(handler.seen_batches.first().copied(), Some((1, 0)));
        assert!(core.is_idle());
        Ok(())
    }

    #[test]
    fn group_permit_drop_wakes_capacity_waiter_without_missed_wakeup() -> Result<()> {
        let slots = Arc::new(GroupSlots::with_limit(1));
        let wake = Arc::new(WorkerWake::new()?);
        let sync_progress = Arc::new(WalSyncProgress::default());
        let (tx, rx) = crossbeam_channel::unbounded();
        let client: super::IoWorkerClient<DropProbe> = super::IoWorkerClient {
            commands: tx,
            slots: Arc::clone(&slots),
            wake: Arc::clone(&wake),
            sync_progress,
            marker: std::marker::PhantomData,
        };

        let drops = Arc::new(AtomicUsize::new(0));
        let drops_for_group = Arc::clone(&drops);
        let make_group = move |ticket: u64, fill: u8| -> WriteGroup<DropProbe> {
            let mut writes = WriteGroupBuffers::with_capacity(1);
            writes.push(WriteBuffer::new(
                DropProbe::new_filled(4096, fill, Arc::clone(&drops_for_group)),
                ticket * 4096,
                4096,
            ));
            WriteGroup::new(ticket..(ticket + 1), writes).expect("build single-write group")
        };

        let id0 = client.enqueue_group_without_wake(make_group(0, 0x11))?;
        assert_eq!(slots.active_groups.load(Ordering::Acquire), 1);

        let waiter_slots = Arc::clone(&slots);
        let (done_tx, done_rx) = bounded(1);
        let waiter = std::thread::spawn(move || -> Result<u64> {
            let id1 = client.enqueue_group_without_wake(make_group(1, 0x22))?;
            done_tx
                .send(id1)
                .map_err(|_| anyhow!("waiter completion receiver dropped"))?;
            Ok(id1)
        });

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while waiter_slots.capacity_waiters.load(Ordering::Acquire) == 0 {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for capacity_waiters > 0"
            );
            std::thread::yield_now();
        }

        // Dropping the first group's permit must wake the blocked waiter even
        // though `GroupPermit::drop` only locks `slots.state` when
        // `capacity_waiters > 0`.
        match rx.recv_timeout(Duration::from_secs(1))? {
            WorkerCommand::Group { id, group, permit } => {
                assert_eq!(id.0, id0);
                drop(group);
                drop(permit);
            }
            other => anyhow::bail!(
                "unexpected worker command: {:?}",
                std::mem::discriminant(&other)
            ),
        }

        let id1 = done_rx.recv_timeout(Duration::from_secs(2))?;
        waiter
            .join()
            .map_err(|_| anyhow!("waiter thread panicked"))??;
        assert_eq!(slots.capacity_waiters.load(Ordering::Acquire), 0);

        match rx.recv_timeout(Duration::from_secs(1))? {
            WorkerCommand::Group { id, group, permit } => {
                assert_eq!(id.0, id1);
                drop(group);
                drop(permit);
            }
            other => anyhow::bail!(
                "unexpected worker command: {:?}",
                std::mem::discriminant(&other)
            ),
        }
        assert_eq!(slots.active_groups.load(Ordering::Acquire), 0);
        assert_eq!(drops.load(Ordering::Acquire), 2);
        Ok(())
    }

    #[cfg(all(feature = "bench", target_os = "linux"))]
    #[test]
    fn bench_io_worker_affinity_preserves_inherited_mask_when_worker_pinned() -> Result<()> {
        use super::{configure_bench_io_worker_affinity_from_values, current_cpu_affinity};

        let handle = std::thread::spawn(|| -> Result<()> {
            let original_mask = current_cpu_affinity()?;
            let first_cpu = (0..libc::CPU_SETSIZE as usize)
                // SAFETY: `cpu` is bounded by `CPU_SETSIZE` and `original_mask` is initialized.
                .find(|cpu| unsafe { libc::CPU_ISSET(*cpu, &original_mask) })
                .context("expected at least one CPU in affinity mask")?;
            let cpu_str = first_cpu.to_string();

            let (iowq_value, inherited_mask) =
                configure_bench_io_worker_affinity_from_values(Some(&cpu_str), None)?
                    .context("expected io-wq affinity config when worker is pinned")?;
            assert_eq!(iowq_value, "all");

            let current_mask = current_cpu_affinity()?;
            let current_cpus = (0..libc::CPU_SETSIZE as usize)
                // SAFETY: `cpu` is bounded by `CPU_SETSIZE` and `current_mask` is initialized.
                .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &current_mask) })
                .collect::<Vec<_>>();
            assert_eq!(current_cpus, vec![first_cpu]);

            for cpu in 0..libc::CPU_SETSIZE as usize {
                // SAFETY: `cpu` is bounded by `CPU_SETSIZE` and both masks are initialized.
                let was_allowed = unsafe { libc::CPU_ISSET(cpu, &original_mask) };
                // SAFETY: `cpu` is bounded by `CPU_SETSIZE` and both masks are initialized.
                let is_preserved = unsafe { libc::CPU_ISSET(cpu, &inherited_mask) };
                assert_eq!(was_allowed, is_preserved);
            }
            Ok(())
        });

        handle
            .join()
            .map_err(|_| anyhow!("affinity test thread panicked"))??;
        Ok(())
    }

    #[cfg(all(feature = "bench", target_os = "linux"))]
    #[test]
    fn bench_io_worker_affinity_rejects_invalid_or_disallowed_cpu() {
        use super::configure_bench_io_worker_affinity_from_values;

        assert!(configure_bench_io_worker_affinity_from_values(Some("not-a-cpu"), None).is_err());
        let too_large = (libc::CPU_SETSIZE as usize).to_string();
        assert!(configure_bench_io_worker_affinity_from_values(Some(&too_large), None).is_err());
        assert!(
            configure_bench_io_worker_affinity_from_values(None, None)
                .expect("none/none should succeed")
                .is_none()
        );
    }

    #[cfg(feature = "bench")]
    #[test]
    fn worker_loop_continues_bounded_prepare_until_caught_up_without_new_cqes_or_commands()
    -> Result<()> {
        use std::sync::atomic::AtomicBool;

        struct BoundedPrepareLoopHandler {
            prepare_calls: Arc<AtomicUsize>,
            done_tx: Option<crossbeam_channel::Sender<()>>,
            exit_now: Arc<AtomicBool>,
        }

        impl super::DurabilityCqeHandler<DropProbe> for BoundedPrepareLoopHandler {
            fn on_durability_terminal(
                &mut self,
                _terminal: super::DurabilityTerminal<DropProbe>,
            ) -> Result<super::DurabilityNextOp<DropProbe>> {
                Ok(super::DurabilityNextOp::None)
            }

            fn on_durability_enqueue_failed(
                &mut self,
                _kind: super::DurabilitySqeKind,
                _token: u64,
            ) {
                panic!("unexpected enqueue failure");
            }

            fn poll_prepare_next_cycle(&mut self) -> Result<bool> {
                if self.exit_now.load(Ordering::Acquire) {
                    anyhow::bail!("test exit");
                }
                let call = self.prepare_calls.fetch_add(1, Ordering::AcqRel) + 1;
                if call <= 3 {
                    Ok(true)
                } else {
                    if let Some(tx) = self.done_tx.take() {
                        let _ = tx.send(());
                    }
                    Ok(false)
                }
            }

            fn durability_is_idle(&self) -> bool {
                false
            }
        }

        let mut ring = match io_uring::IoUring::new(16) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(());
                }
                return Err(error);
            }
        };

        let mut core = WorkerCore::<DropProbe>::new();
        core.enqueue_durability_fsync(1)
            .map_err(|e| anyhow!("enqueue Ready Fsync: {e:?}"))?;
        let staged = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage Fsync SQE: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        core.mark_tag_submitted(WorkerSqeTag::fsync(1))
            .map_err(|e| anyhow!("mark Fsync submitted: {e:?}"))?;
        assert!(core.has_active_durability_op());
        assert_eq!(core.outstanding_sqe_count(), 1);

        let prepare_calls = Arc::new(AtomicUsize::new(0));
        let exit_now = Arc::new(AtomicBool::new(false));
        let (done_tx, done_rx) = bounded(1);
        let mut handler = BoundedPrepareLoopHandler {
            prepare_calls: Arc::clone(&prepare_calls),
            done_tx: Some(done_tx),
            exit_now: Arc::clone(&exit_now),
        };

        let buffer_pool = ArrayQueue::new(1);
        let (_cmd_tx, cmd_rx) = crossbeam_channel::unbounded();
        let (comp_tx, _comp_rx) = crossbeam_channel::unbounded();
        let completions = WorkerCompletionSender::Relay(comp_tx);
        let slots = GroupSlots::new();
        let wake = Arc::new(WorkerWake::new()?);
        let wake_for_thread = Arc::clone(&wake);
        let sync_progress = WalSyncProgress::default();
        let mut group_permits = ahash::AHashMap::new();
        let mut ring_staged = VecDeque::new();
        let mut shutdown_reply = None;
        let mut stopping = false;

        let handle = std::thread::spawn(move || {
            super::run_worker_loop(
                &mut ring,
                &buffer_pool,
                &cmd_rx,
                &completions,
                &slots,
                &wake_for_thread,
                &sync_progress,
                None,
                &mut core,
                &mut group_permits,
                &mut ring_staged,
                &mut shutdown_reply,
                &mut stopping,
                Some(&mut handler),
            )
        });

        done_rx
            .recv_timeout(Duration::from_secs(2))
            .context("timed out waiting for bounded prepare loop to catch up")?;
        std::thread::sleep(Duration::from_millis(15));
        assert_eq!(prepare_calls.load(Ordering::Acquire), 4);

        exit_now.store(true, Ordering::Release);
        wake.signal()?;
        let result = handle
            .join()
            .map_err(|_| anyhow!("bounded prepare loop thread panicked"))?;
        let error = result.expect_err("expected sentinel test exit error");
        assert!(
            error.to_string().contains("test exit"),
            "unexpected worker loop error: {error:#}"
        );
        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn u3c_2_partial_submit_two_fsync_tokens_and_close() -> Result<()> {
        let mut core = WorkerCore::<DirectBuf>::new();
        core.set_max_active_durability_ops(2);
        for token in [1, 2] {
            core.enqueue_durability_fsync(token).unwrap();
        }
        let mut staged = std::collections::VecDeque::new();
        for sqe in core.stage_sqes(2).unwrap() {
            let StagedSqe::Durability(op) = sqe else {
                panic!("expected durability SQE")
            };
            assert_eq!(op.kind, WorkerSqeKind::Fsync);
            staged.push_back(WorkerSqeTag::fsync(op.token));
        }
        assert_eq!(staged.len(), 2);
        for n in 1..=2 {
            super::mark_submitted_prefix(1, &mut staged, &mut core, None, None)?;
            assert_eq!(core.outstanding_sqes, n);
            assert_eq!(core.staged_sqes, 2 - n);
        }
        assert!(matches!(
            core.close(),
            Err(WorkerError::RequestNotOutstanding)
        ));
        for token in [2, 1] {
            let tag = WorkerSqeTag::fsync(token);
            assert_eq!(core.complete_durability_op(tag, 0).unwrap().token, token);
            assert!(matches!(
                core.complete_durability_op(tag, 0),
                Err(WorkerError::UnknownDurabilityOp)
            ));
        }
        assert!(core.is_idle());
        assert!(core.close().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn durability_op_table_rejects_token_mismatch_and_drains_cleanly() -> Result<()> {
        let mut core = WorkerCore::<DirectBuf>::new();
        let mut buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        buf.set_len(DIRECT_IO_ALIGNMENT);
        core.enqueue_durability_frontier_write(10, 4096, buf)
            .map_err(|e| anyhow!("enqueue frontier: {e:?}"))?;

        // W=1 enforces at most 1 active durability op.
        let second_err = core
            .enqueue_durability_fsync(11)
            .expect_err("W=1 must reject second active durability op");
        assert_eq!(second_err, WorkerError::DurabilityOpAlreadyActive);

        // Stage and submit token 10.
        let staged = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage_sqes: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        core.mark_tag_submitted(WorkerSqeTag::frontier_write(10))
            .map_err(|e| anyhow!("mark_tag_submitted: {e:?}"))?;

        // Wrong token / wrong kind must be rejected without mutating state.
        assert_eq!(
            core.complete_durability_op(WorkerSqeTag::frontier_write(99), 4096)
                .err(),
            Some(WorkerError::UnknownDurabilityOp)
        );
        assert_eq!(
            core.complete_durability_op(WorkerSqeTag::fsync(10), 0)
                .err(),
            Some(WorkerError::UnknownDurabilityOp)
        );

        let completed = core
            .complete_durability_op(WorkerSqeTag::frontier_write(10), 4096)
            .map_err(|e| anyhow!("complete_durability_op: {e:?}"))?;
        assert_eq!(completed.kind, super::DurabilitySqeKind::FrontierWrite);
        assert_eq!(completed.token, 10);
        assert!(core.is_idle());

        // Enqueue Ready Fsync and close cleanly -> retires with DurabilityCancelled.
        core.enqueue_durability_fsync(11)
            .map_err(|e| anyhow!("enqueue fsync: {e:?}"))?;
        let events = core.close().map_err(|e| anyhow!("close: {e:?}"))?;
        assert!(matches!(
            events.as_slice(),
            [WorkerEvent::DurabilityCancelled {
                kind: super::DurabilitySqeKind::Fsync,
                token: 11
            }]
        ));
        assert!(core.is_idle());
        Ok(())
    }

    #[test]
    fn build_staged_sqe_applies_rwf_dsync_only_in_direct_dsync_mode() -> Result<()> {
        fn sqe_rw_flags(entry: &io_uring::squeue::Entry) -> u32 {
            assert_eq!(std::mem::size_of::<io_uring::squeue::Entry>(), 64);
            // SAFETY: `io_uring::squeue::Entry` is a 64-byte POD kernel SQE struct
            // with no padding invariants when copied into `[u8; 64]`.
            let bytes: [u8; 64] = unsafe { std::mem::transmute_copy(entry) };
            u32::from_ne_bytes(bytes[28..32].try_into().expect("rw_flags slice"))
        }

        let mut buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        buf.set_len(DIRECT_IO_ALIGNMENT);
        let ptr = buf.as_ptr();

        let data = StagedSqe::Data(super::WriteSubmission {
            request_id: super::RequestId(1),
            group_id: super::GroupId(1),
            buffer_id: super::BufferId(0),
            file_offset: 4096,
            buffer_ptr: ptr,
            write_len: DIRECT_IO_ALIGNMENT,
            iovecs_ptr: None,
            iovecs_len: 0,
            #[cfg(feature = "bench")]
            writev_diag: super::DataSqeStageDiagnostics {
                frames_in_sqe: 1,
                ready_frames_before: 1,
                contiguous_ready_frames: 1,
                stop_reason: super::DataSqeStopReason::WritevDisabled,
                data_sqe_inflight: 0,
            },
        });
        let (_, buffered_data_sqe) =
            super::build_staged_sqe(data, None, super::WalSqeDurabilityMode::BufferedFsync)?;
        assert_eq!(sqe_rw_flags(&buffered_data_sqe), 0);

        let data_dsync = StagedSqe::Data(super::WriteSubmission {
            request_id: super::RequestId(2),
            group_id: super::GroupId(2),
            buffer_id: super::BufferId(0),
            file_offset: 8192,
            buffer_ptr: ptr,
            write_len: DIRECT_IO_ALIGNMENT,
            iovecs_ptr: None,
            iovecs_len: 0,
            #[cfg(feature = "bench")]
            writev_diag: super::DataSqeStageDiagnostics {
                frames_in_sqe: 1,
                ready_frames_before: 1,
                contiguous_ready_frames: 1,
                stop_reason: super::DataSqeStopReason::WritevDisabled,
                data_sqe_inflight: 0,
            },
        });
        let (_, direct_data_sqe) =
            super::build_staged_sqe(data_dsync, None, super::WalSqeDurabilityMode::DirectDsync)?;
        assert_eq!(sqe_rw_flags(&direct_data_sqe), libc::RWF_DSYNC as u32);

        let frontier = StagedSqe::Durability(super::DurabilitySqeSubmission {
            kind: WorkerSqeKind::FrontierWrite,
            token: 3,
            file_offset: 12288,
            buffer_ptr: ptr,
            write_len: DIRECT_IO_ALIGNMENT,
        });
        let (_, buffered_frontier_sqe) =
            super::build_staged_sqe(frontier, None, super::WalSqeDurabilityMode::BufferedFsync)?;
        assert_eq!(sqe_rw_flags(&buffered_frontier_sqe), 0);

        let frontier_dsync = StagedSqe::Durability(super::DurabilitySqeSubmission {
            kind: WorkerSqeKind::FrontierWrite,
            token: 4,
            file_offset: 16384,
            buffer_ptr: ptr,
            write_len: DIRECT_IO_ALIGNMENT,
        });
        let (_, direct_frontier_sqe) = super::build_staged_sqe(
            frontier_dsync,
            None,
            super::WalSqeDurabilityMode::DirectDsync,
        )?;
        assert_eq!(sqe_rw_flags(&direct_frontier_sqe), libc::RWF_DSYNC as u32);

        let fsync = StagedSqe::Durability(super::DurabilitySqeSubmission {
            kind: WorkerSqeKind::Fsync,
            token: 5,
            file_offset: 0,
            buffer_ptr: std::ptr::null(),
            write_len: 0,
        });
        let (_, fsync_sqe) =
            super::build_staged_sqe(fsync, None, super::WalSqeDurabilityMode::DirectDsync)?;
        assert_eq!(sqe_rw_flags(&fsync_sqe), 1); // FsyncFlags::DATASYNC
        Ok(())
    }

    #[test]
    fn probe_io_uring_rwf_dsync_succeeds_on_direct_file() -> Result<()> {
        use std::io::{Read, Seek, SeekFrom, Write};

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("probe_dsync.wal");
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        let expected = vec![0x5A_u8; DIRECT_IO_ALIGNMENT];
        file.write_all(&expected)?;
        file.sync_all()?;

        if let Err(err) = super::probe_io_uring_rwf_dsync(&file) {
            if err.to_string().contains("Function not implemented")
                || err.to_string().contains("Operation not permitted")
            {
                eprintln!("skipping probe_io_uring_rwf_dsync test (io_uring unavailable): {err:#}");
                return Ok(());
            }
            return Err(err);
        }

        file.seek(SeekFrom::Start(0))?;
        let mut actual = vec![0_u8; DIRECT_IO_ALIGNMENT];
        file.read_exact(&mut actual)?;
        assert_eq!(actual, expected, "RWF_DSYNC probe must not alter WAL file");

        let leftovers: Vec<_> = std::fs::read_dir(dir.path())?
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(".toykv-rwf-dsync-probe-")
            })
            .collect();
        assert!(leftovers.is_empty(), "probe temp file was not cleaned up");
        Ok(())
    }

    #[test]
    fn dsync_multi_sqe_write_group_partial_completion_and_short_write() -> Result<()> {
        let mut core = WorkerCore::<DirectBuf>::new();

        // Group 1: two 4 KiB buffers -> partial completion must NOT retire the group
        // until both SQEs complete with full byte counts.
        let mut b0 = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        b0.set_len(DIRECT_IO_ALIGNMENT);
        let mut b1 = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        b1.set_len(DIRECT_IO_ALIGNMENT);
        let group1 = WriteGroup::new(
            0..2,
            vec![
                WriteBuffer::new(b0, 4096, DIRECT_IO_ALIGNMENT),
                WriteBuffer::new(b1, 8192, DIRECT_IO_ALIGNMENT),
            ],
        )
        .expect("valid group1");
        let g1_id = core
            .enqueue(group1)
            .map_err(|e| anyhow!("enqueue group1: {e:?}"))?;
        let staged1 = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage group1: {e:?}"))?;
        assert_eq!(staged1.len(), 2);
        let mut tags1 = Vec::new();
        for item in staged1 {
            let (tag, _) =
                super::build_staged_sqe(item, None, super::WalSqeDurabilityMode::DirectDsync)?;
            core.mark_tag_submitted(tag)
                .map_err(|e| anyhow!("mark_tag_submitted group1: {e:?}"))?;
            tags1.push(tag);
        }

        // Complete SQE 0 only -> buffer 0 retired, group 1 still incomplete.
        let events0 = core
            .complete_write(super::RequestId(tags1[0].token), DIRECT_IO_ALIGNMENT as i32)
            .map_err(|e| anyhow!("complete group1 sqe0: {e:?}"))?;
        assert!(
            events0
                .iter()
                .any(|e| matches!(e, WorkerEvent::BufferRetired(_))),
            "SQE 0 buffer must be retired immediately on CQE"
        );
        assert!(
            !events0
                .iter()
                .any(|e| matches!(e, WorkerEvent::GroupFinished(_))),
            "group 1 must NOT finish before SQE 1 completes"
        );

        // Complete SQE 1 -> group 1 becomes durable with full write_count and write_bytes.
        let events1 = core
            .complete_write(super::RequestId(tags1[1].token), DIRECT_IO_ALIGNMENT as i32)
            .map_err(|e| anyhow!("complete group1 sqe1: {e:?}"))?;
        let finished1 = events1
            .iter()
            .find_map(|e| match e {
                WorkerEvent::GroupFinished(res) => Some(res),
                _ => None,
            })
            .context("expected GroupFinished for group1")?;
        assert_eq!(finished1.group_id, g1_id.0);
        assert_eq!(finished1.tickets, 0..2);
        assert!(finished1.error.is_none());
        assert_eq!(finished1.write_count, 2);
        assert_eq!(finished1.write_bytes, (DIRECT_IO_ALIGNMENT * 2) as u64);

        // Group 2: two 4 KiB buffers where SQE 0 short-writes (2048 < 4096) and SQE 1
        // succeeds -> GroupFinished must report an error so tickets are never marked durable.
        let mut b2 = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        b2.set_len(DIRECT_IO_ALIGNMENT);
        let mut b3 = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        b3.set_len(DIRECT_IO_ALIGNMENT);
        let group2 = WriteGroup::new(
            2..4,
            vec![
                WriteBuffer::new(b2, 12288, DIRECT_IO_ALIGNMENT),
                WriteBuffer::new(b3, 16384, DIRECT_IO_ALIGNMENT),
            ],
        )
        .expect("valid group2");
        core.enqueue(group2)
            .map_err(|e| anyhow!("enqueue group2: {e:?}"))?;
        let staged2 = core
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage group2: {e:?}"))?;
        assert_eq!(staged2.len(), 2);
        let mut tags2 = Vec::new();
        for item in staged2 {
            let (tag, _) =
                super::build_staged_sqe(item, None, super::WalSqeDurabilityMode::DirectDsync)?;
            core.mark_tag_submitted(tag)
                .map_err(|e| anyhow!("mark_tag_submitted group2: {e:?}"))?;
            tags2.push(tag);
        }
        let events2_part = core
            .complete_write(
                super::RequestId(tags2[0].token),
                (DIRECT_IO_ALIGNMENT / 2) as i32,
            )
            .map_err(|e| anyhow!("complete group2 short write: {e:?}"))?;
        assert!(
            !events2_part
                .iter()
                .any(|e| matches!(e, WorkerEvent::GroupFinished(_)))
        );
        let events2 = core
            .complete_write(super::RequestId(tags2[1].token), DIRECT_IO_ALIGNMENT as i32)
            .map_err(|e| anyhow!("complete group2 sqe1: {e:?}"))?;
        let finished2 = events2
            .iter()
            .find_map(|e| match e {
                WorkerEvent::GroupFinished(res) => Some(res),
                _ => None,
            })
            .context("expected GroupFinished error for group2")?;
        assert!(
            finished2.error.is_some(),
            "short write must fail the WriteGroup"
        );
        Ok(())
    }

    #[test]
    fn writev_coalesces_contiguous_ready_groups_with_dsync_and_respects_gaps_and_cap() -> Result<()>
    {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.set_data_writev_max_iovecs(3);

        // Two contiguous groups (2 + 2 = 4 buffers), plus one non-contiguous group after a gap.
        core.enqueue(make_group(0..1, 4096, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        core.enqueue(make_group(1..2, 12_288, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g1: {e:?}"))?;
        core.enqueue(make_group(2..3, 24_576, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g2: {e:?}"))?;

        let staged = core.stage_sqes(4).map_err(|e| anyhow!("stage: {e:?}"))?;
        // g0 (2) + first write of g1 (1) = 3 (cap), remaining 1 of g1 = 1 SQE, g2 after gap = 1 SQE
        // -> 3 SQEs.
        assert_eq!(staged.len(), 3);
        let sqe_writes: Vec<usize> = staged
            .iter()
            .map(|item| match item {
                StagedSqe::Data(sub) => sub.write_len,
                StagedSqe::Durability(_) => unreachable!(),
            })
            .collect();
        assert_eq!(sqe_writes, vec![12_288, 4096, 4096]);

        let mut tags = Vec::new();
        for (idx, item) in staged.into_iter().enumerate() {
            let (tag, sqe) =
                super::build_staged_sqe(item, None, super::WalSqeDurabilityMode::DirectDsync)?;
            // SAFETY: `io_uring::squeue::Entry` is a 64-byte `#[repr(C)]` SQE wrapper
            // with no padding invariants when copied into `[u8; 64]`.
            let bytes: [u8; 64] = unsafe { std::mem::transmute_copy(&sqe) };
            let rw_flags = u32::from_ne_bytes(bytes[28..32].try_into().expect("rw_flags"));
            assert_eq!(rw_flags, libc::RWF_DSYNC as u32);
            if idx == 0 {
                // IORING_OP_WRITEV == 2
                assert_eq!(bytes[0], 2);
            }
            core.mark_tag_submitted(tag)
                .map_err(|e| anyhow!("submit {idx}: {e:?}"))?;
            tags.push(tag);
        }

        // Complete out-of-order: g2 (staged[1]) first, then g1's second write (staged[2]),
        // then the coalesced writev SQE (staged[0]).
        let ev1 = core
            .complete_write(super::RequestId(tags[1].token), 4096)
            .map_err(|e| anyhow!("complete g2: {e:?}"))?;
        assert!(ev1.iter().any(|e| matches!(e, WorkerEvent::GroupFinished(r) if r.tickets == (2..3) && r.error.is_none())));

        let ev2 = core
            .complete_write(super::RequestId(tags[2].token), 4096)
            .map_err(|e| anyhow!("complete g1 tail: {e:?}"))?;
        assert!(
            !ev2.iter()
                .any(|e| matches!(e, WorkerEvent::GroupFinished(_)))
        );

        let ev0 = core
            .complete_write(super::RequestId(tags[0].token), 12_288)
            .map_err(|e| anyhow!("complete writev: {e:?}"))?;
        let finished_tickets: Vec<std::ops::Range<u64>> = ev0
            .iter()
            .filter_map(|e| match e {
                WorkerEvent::GroupFinished(r) if r.error.is_none() => Some(r.tickets.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(finished_tickets, vec![0..1, 1..2]);
        drop(ev2);
        drop(ev1);
        drop(ev0);
        assert_eq!(drops.load(Ordering::Acquire), 5);
        Ok(())
    }

    #[test]
    fn writev_short_write_and_ambiguous_fail_closed_across_all_member_groups() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.set_data_writev_max_iovecs(4);
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g1: {e:?}"))?;

        let staged = core.stage_sqes(4).map_err(|e| anyhow!("stage: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        let (tag, _) = super::build_staged_sqe(
            staged.into_iter().next().unwrap(),
            None,
            super::WalSqeDurabilityMode::DirectDsync,
        )?;
        core.mark_tag_submitted(tag)
            .map_err(|e| anyhow!("submit: {e:?}"))?;

        let events = core
            .complete_write(super::RequestId(tag.token), 4096)
            .map_err(|e| anyhow!("short writev: {e:?}"))?;
        let failed: Vec<(std::ops::Range<u64>, bool)> = events
            .iter()
            .filter_map(|e| match e {
                WorkerEvent::GroupFinished(r) => Some((r.tickets.clone(), r.error.is_some())),
                _ => None,
            })
            .collect();
        assert_eq!(failed, vec![(0..1, true), (1..2, true)]);
        drop(events);
        assert_eq!(drops.load(Ordering::Acquire), 2);

        // Verify ambiguous handling on coalesced SQE keeps state safe.
        let mut core_ambig = WorkerCore::with_ordering(true);
        core_ambig.set_data_writev_max_iovecs(4);
        core_ambig
            .enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue ambig g0: {e:?}"))?;
        core_ambig
            .enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue ambig g1: {e:?}"))?;
        let staged_ambig = core_ambig
            .stage_sqes(4)
            .map_err(|e| anyhow!("stage ambig: {e:?}"))?;
        assert_eq!(staged_ambig.len(), 1);
        let (tag_ambig, _) = super::build_staged_sqe(
            staged_ambig.into_iter().next().unwrap(),
            None,
            super::WalSqeDurabilityMode::DirectDsync,
        )?;
        let _ = core_ambig
            .mark_staged_tags_ambiguous(&[tag_ambig])
            .map_err(|e| anyhow!("mark ambiguous: {e:?}"))?;
        drop(core_ambig);
        Ok(())
    }

    #[test]
    fn writev_coalescing_handles_eio_partial_submit_and_ambiguous_drain() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.set_data_writev_max_iovecs(4);
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g1: {e:?}"))?;
        // Non-contiguous third group becomes a separate SQE.
        core.enqueue(make_group(2..3, 32768, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g2: {e:?}"))?;

        let staged = core.stage_sqes(4).map_err(|e| anyhow!("stage: {e:?}"))?;
        assert_eq!(staged.len(), 2);
        let tags: Vec<super::WorkerSqeTag> = staged
            .into_iter()
            .map(|sqe| {
                super::build_staged_sqe(sqe, None, super::WalSqeDurabilityMode::DirectDsync)
                    .map(|(tag, _)| tag)
            })
            .collect::<Result<Vec<_>>>()?;

        // Negative errno (-EIO) on the coalesced SQE poisons and fails both member groups.
        core.mark_tag_submitted(tags[0])
            .map_err(|e| anyhow!("submit coalesced: {e:?}"))?;
        let eio_events = core
            .complete_write(super::RequestId(tags[0].token), -libc::EIO)
            .map_err(|e| anyhow!("eio writev: {e:?}"))?;
        let failed: Vec<(std::ops::Range<u64>, bool)> = eio_events
            .iter()
            .filter_map(|e| match e {
                WorkerEvent::GroupFinished(r) => Some((r.tickets.clone(), r.error.is_some())),
                _ => None,
            })
            .collect();
        assert_eq!(failed, vec![(0..1, true), (1..2, true)]);
        drop(eio_events);
        assert_eq!(drops.load(Ordering::Acquire), 2);
        assert_eq!(core.poison_ticket, Some(0));

        // Second SQE was still staged when submit failed: mark ambiguous and drain its CQE.
        let ambig_events = core
            .mark_staged_tags_ambiguous(&tags[1..])
            .map_err(|e| anyhow!("mark ambiguous: {e:?}"))?;
        drop(ambig_events);
        assert_eq!(core.outstanding_sqe_count(), 1);
        let drain_events = core
            .complete_write(super::RequestId(tags[1].token), -libc::ECANCELED)
            .map_err(|e| anyhow!("drain ambiguous: {e:?}"))?;
        drop(drain_events);
        assert_eq!(core.outstanding_sqe_count(), 0);
        assert_eq!(drops.load(Ordering::Acquire), 3);

        // Partial submit / ambiguous drain directly on a coalesced writev SQE.
        let drops2 = Arc::new(AtomicUsize::new(0));
        let mut core2 = WorkerCore::with_ordering(true);
        core2.set_data_writev_max_iovecs(4);
        core2
            .enqueue(make_group(0..1, 4096, 1, 4096, &drops2))
            .map_err(|e| anyhow!("enqueue2 g0: {e:?}"))?;
        core2
            .enqueue(make_group(1..2, 8192, 1, 4096, &drops2))
            .map_err(|e| anyhow!("enqueue2 g1: {e:?}"))?;
        let staged2 = core2.stage_sqes(4).map_err(|e| anyhow!("stage2: {e:?}"))?;
        assert_eq!(staged2.len(), 1);
        let (tag2, _) = super::build_staged_sqe(
            staged2.into_iter().next().unwrap(),
            None,
            super::WalSqeDurabilityMode::DirectDsync,
        )?;
        let ambig2 = core2
            .mark_staged_tags_ambiguous(&[tag2])
            .map_err(|e| anyhow!("mark2 ambiguous: {e:?}"))?;
        drop(ambig2);
        assert_eq!(core2.outstanding_sqe_count(), 1);
        // Buffers stay pinned until the drained CQE arrives.
        assert_eq!(drops2.load(Ordering::Acquire), 0);
        let drain2 = core2
            .complete_write(super::RequestId(tag2.token), 8192)
            .map_err(|e| anyhow!("drain2 coalesced: {e:?}"))?;
        drop(drain2);
        assert_eq!(core2.outstanding_sqe_count(), 0);
        assert_eq!(drops2.load(Ordering::Acquire), 2);
        Ok(())
    }

    #[test]
    fn stage_data_writes_cross_group_coalesce_uses_ready_by_offset_and_cleans_up_on_poison()
    -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.set_data_writev_max_iovecs(4);

        // Enqueue out-of-order ticket ranges with contiguous offsets plus a later
        // group that will be cancelled on poison.
        core.enqueue(make_group(2..3, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g2: {e:?}"))?;
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        core.enqueue(make_group(3..5, 12288, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g3: {e:?}"))?;
        core.enqueue(make_group(10..11, 32768, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g10: {e:?}"))?;

        assert_eq!(core.ready_by_offset.len(), 4);
        assert!(core.ready_by_offset.contains_key(&4096));
        assert!(core.ready_by_offset.contains_key(&8192));
        assert!(core.ready_by_offset.contains_key(&12288));
        assert!(core.ready_by_offset.contains_key(&32768));

        // Stage at most 1 SQE: lead is g2 (8192), which coalesces with g3's two
        // contiguous writes (12288, 16384), leaving g0 (4096) and g10 (32768) ready.
        let staged = core.stage_sqes(1).map_err(|e| anyhow!("stage 1: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        match &staged[0] {
            super::StagedSqe::Data(sub) => {
                assert_eq!(sub.file_offset, 8192);
                assert_eq!(sub.write_len, 12288);
                assert_eq!(sub.iovecs_len, 3);
            }
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        }
        assert_eq!(core.ready_by_offset.len(), 2);
        assert!(core.ready_by_offset.contains_key(&4096));
        assert!(core.ready_by_offset.contains_key(&32768));

        let (tag, _) = super::build_staged_sqe(
            staged.into_iter().next().unwrap(),
            None,
            super::WalSqeDurabilityMode::DirectDsync,
        )?;
        core.mark_tag_submitted(tag)
            .map_err(|e| anyhow!("submit: {e:?}"))?;

        // Failing g2..g5 at ticket 2 poisons g10 (32768) and cancels its ready write,
        // while keeping g0 (4096) indexed and ready.
        let events = core
            .complete_write(super::RequestId(tag.token), -libc::EIO)
            .map_err(|e| anyhow!("complete error: {e:?}"))?;
        drop(events);

        assert_eq!(core.poison_ticket, Some(2));
        assert_eq!(core.ready_by_offset.len(), 1);
        assert!(core.ready_by_offset.contains_key(&4096));
        assert!(!core.ready_by_offset.contains_key(&32768));
        Ok(())
    }

    #[test]
    fn coalesced_sqe_pool_recycles_buffers_across_completions() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        core.set_data_writev_max_iovecs(4);

        for round in 0..2u64 {
            let base_ticket = round * 2;
            let base_offset = 4096 * (round * 2 + 1);
            core.enqueue(make_group(
                base_ticket..base_ticket + 1,
                base_offset,
                1,
                4096,
                &drops,
            ))
            .map_err(|e| anyhow!("enqueue a: {e:?}"))?;
            core.enqueue(make_group(
                base_ticket + 1..base_ticket + 2,
                base_offset + 4096,
                1,
                4096,
                &drops,
            ))
            .map_err(|e| anyhow!("enqueue b: {e:?}"))?;

            let staged = core.stage_sqes(4).map_err(|e| anyhow!("stage: {e:?}"))?;
            assert_eq!(staged.len(), 1);
            // Pool entry was popped (or absent on round 0) while SQE is inflight.
            assert!(core.coalesced_sqe_pool.is_empty());

            let (tag, _) = super::build_staged_sqe(
                staged.into_iter().next().unwrap(),
                None,
                super::WalSqeDurabilityMode::DirectDsync,
            )?;
            core.mark_tag_submitted(tag)
                .map_err(|e| anyhow!("submit: {e:?}"))?;
            let events = core
                .complete_write(super::RequestId(tag.token), 8192)
                .map_err(|e| anyhow!("complete: {e:?}"))?;
            drop(events);
            assert_eq!(core.coalesced_sqe_pool.len(), 1);
        }

        Ok(())
    }

    #[test]
    fn drain_completions_into_clears_and_reuses_buffer() -> Result<()> {
        let mut ring = match io_uring::IoUring::new(8) {
            Ok(ring) => ring,
            Err(error) => {
                let error = anyhow::Error::from(error);
                if io_uring_unavailable(&error) {
                    return Ok(());
                }
                return Err(error);
            }
        };

        let mut buf = Vec::with_capacity(8);
        buf.push((999, -1));
        let initial_ptr = buf.as_ptr();
        let initial_cap = buf.capacity();

        let nop = io_uring::opcode::Nop::new().build().user_data(0xDEAD_BEEF);
        // SAFETY: `Nop` does not reference any userspace buffers, and `ring`
        // is exclusively owned by this test.
        unsafe {
            ring.submission()
                .push(&nop)
                .map_err(|_| anyhow!("push nop SQE"))?;
        }
        ring.submit_and_wait(1)?;

        super::drain_completions_into(&mut ring, &mut buf);
        assert_eq!(buf, vec![(0xDEAD_BEEF, 0)]);
        assert_eq!(buf.as_ptr(), initial_ptr);
        assert_eq!(buf.capacity(), initial_cap);
        Ok(())
    }

    #[test]
    fn ready_by_offset_is_skipped_when_writev_disabled() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_ordering(true);
        assert_eq!(core.data_writev_max_iovecs, 1);

        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g1: {e:?}"))?;
        assert!(core.ready_by_offset.is_empty());

        let staged = core.stage_sqes(2).map_err(|e| anyhow!("stage: {e:?}"))?;
        assert_eq!(staged.len(), 2);
        assert!(core.ready_by_offset.is_empty());
        Ok(())
    }

    #[test]
    fn worker_supports_512_inflight_groups_and_caps_staged_sqes_at_ring_size() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let slots = GroupSlots::with_limit(512);
        assert_eq!(slots.limit(), 512);

        let mut core = WorkerCore::with_limits(true, 512);
        for ticket in 0..300_u64 {
            core.enqueue(make_group(
                ticket..(ticket + 1),
                4096 + ticket * 4096,
                1,
                4096,
                &drops,
            ))
            .map_err(|e| anyhow!("enqueue g{ticket}: {e:?}"))?;
        }
        assert_eq!(core.group_count(), 300);

        let staged = core
            .stage_sqes(300)
            .map_err(|e| anyhow!("stage 300: {e:?}"))?;
        assert_eq!(staged.len(), super::MAX_OUTSTANDING_SQES);
        assert_eq!(core.staged_sqes, super::MAX_OUTSTANDING_SQES);
        Ok(())
    }

    #[test]
    fn worker_supports_1024_inflight_groups_and_caps_staged_sqes_at_ring_size() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let slots = GroupSlots::with_limit(1024);
        assert_eq!(slots.limit(), 1024);

        let mut core = WorkerCore::with_limits(true, 1024);
        for ticket in 0..600_u64 {
            core.enqueue(make_group(
                ticket..(ticket + 1),
                4096 + ticket * 4096,
                1,
                4096,
                &drops,
            ))
            .map_err(|e| anyhow!("enqueue g{ticket}: {e:?}"))?;
        }
        assert_eq!(core.group_count(), 600);

        let staged = core
            .stage_sqes(600)
            .map_err(|e| anyhow!("stage 600: {e:?}"))?;
        assert_eq!(staged.len(), super::MAX_OUTSTANDING_SQES);
        assert_eq!(core.staged_sqes, super::MAX_OUTSTANDING_SQES);
        Ok(())
    }

    #[cfg(feature = "bench")]
    #[test]
    fn writev_stage_diagnostics_classify_reasons_contiguity_and_inflight() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));

        // 1) WritevDisabled
        let mut core_off = WorkerCore::with_limits(true, 16);
        core_off
            .enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue off: {e:?}"))?;
        let off_staged = core_off
            .stage_writes(1)
            .map_err(|e| anyhow!("stage off: {e:?}"))?;
        assert_eq!(
            off_staged[0].writev_diag,
            super::DataSqeStageDiagnostics {
                frames_in_sqe: 1,
                ready_frames_before: 1,
                contiguous_ready_frames: 1,
                stop_reason: super::DataSqeStopReason::WritevDisabled,
                data_sqe_inflight: 0,
            }
        );

        // 2) QueueEmpty (2 contiguous frames drained together, inflight=0)
        let mut core_empty = WorkerCore::with_limits(true, 16);
        core_empty.set_data_writev_max_iovecs(4);
        core_empty
            .enqueue(make_group(0..1, 4096, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue empty: {e:?}"))?;
        let empty_staged = core_empty
            .stage_writes(1)
            .map_err(|e| anyhow!("stage empty: {e:?}"))?;
        assert_eq!(
            empty_staged[0].writev_diag,
            super::DataSqeStageDiagnostics {
                frames_in_sqe: 2,
                ready_frames_before: 2,
                contiguous_ready_frames: 2,
                stop_reason: super::DataSqeStopReason::QueueEmpty,
                data_sqe_inflight: 0,
            }
        );

        // 3) OffsetGap (Case A: 3 ready frames total, 2 contiguous + 1 gapped)
        let mut core_gap = WorkerCore::with_limits(true, 16);
        core_gap.set_data_writev_max_iovecs(4);
        core_gap
            .enqueue(make_group(0..1, 4096, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue gap0: {e:?}"))?;
        core_gap
            .enqueue(make_group(1..2, 16384, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue gap1: {e:?}"))?;
        let gap_staged = core_gap
            .stage_writes(1)
            .map_err(|e| anyhow!("stage gap: {e:?}"))?;
        assert_eq!(
            gap_staged[0].writev_diag,
            super::DataSqeStageDiagnostics {
                frames_in_sqe: 2,
                ready_frames_before: 3,
                contiguous_ready_frames: 2,
                stop_reason: super::DataSqeStopReason::OffsetGap,
                data_sqe_inflight: 0,
            }
        );
        // Mark first SQE submitted so next stage observes data_sqe_inflight == 1.
        core_gap
            .mark_submitted(gap_staged[0].request_id)
            .map_err(|e| anyhow!("mark submitted: {e:?}"))?;
        let gap_staged2 = core_gap
            .stage_writes(1)
            .map_err(|e| anyhow!("stage gap2: {e:?}"))?;
        assert_eq!(gap_staged2[0].writev_diag.data_sqe_inflight, 1);
        assert_eq!(
            gap_staged2[0].writev_diag.stop_reason,
            super::DataSqeStopReason::QueueEmpty
        );

        // 4) MaxIovecs with contiguous_ready_frames (5) > max_iovecs (2)
        let mut core_cap = WorkerCore::with_limits(true, 16);
        core_cap.set_data_writev_max_iovecs(2);
        core_cap
            .enqueue(make_group(0..1, 4096, 3, 4096, &drops))
            .map_err(|e| anyhow!("enqueue cap0: {e:?}"))?;
        core_cap
            .enqueue(make_group(1..2, 16384, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue cap1: {e:?}"))?;
        let cap_staged = core_cap
            .stage_writes(1)
            .map_err(|e| anyhow!("stage cap: {e:?}"))?;
        assert_eq!(
            cap_staged[0].writev_diag,
            super::DataSqeStageDiagnostics {
                frames_in_sqe: 2,
                ready_frames_before: 5,
                contiguous_ready_frames: 5,
                stop_reason: super::DataSqeStopReason::MaxIovecs,
                data_sqe_inflight: 0,
            }
        );

        // 5) Poisoned contiguous successor stops coalescing with StopReason::Poisoned
        let mut core_poison = WorkerCore::with_limits(true, 16);
        core_poison.set_data_writev_max_iovecs(4);
        core_poison
            .enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue p0: {e:?}"))?;
        core_poison
            .enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue p1: {e:?}"))?;
        core_poison.poison_ticket = Some(1);
        core_poison.ready_by_offset.remove(&8192);
        let poison_staged = core_poison
            .stage_writes(1)
            .map_err(|e| anyhow!("stage poison: {e:?}"))?;
        assert_eq!(
            poison_staged[0].writev_diag,
            super::DataSqeStageDiagnostics {
                frames_in_sqe: 1,
                ready_frames_before: 2,
                contiguous_ready_frames: 1,
                stop_reason: super::DataSqeStopReason::Poisoned,
                data_sqe_inflight: 0,
            }
        );
        Ok(())
    }

    #[test]
    fn writev_coalesce_defers_only_when_inflight_below_target_and_admitted_pending() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let policy = super::DataWritevCoalescePolicy {
            target_frames: 4,
            max_wait: Duration::from_micros(10),
        };
        let t0 = std::time::Instant::now();
        let mut core = WorkerCore::with_limits(true, 32);
        core.set_data_writev_max_iovecs(16);
        let mut state = super::WritevCoalesceState::default();
        let mut staged = Vec::new();
        #[cfg(feature = "bench")]
        let mut events = Vec::new();

        let stage_step = |core: &mut WorkerCore<DropProbe>,
                          state: &mut super::WritevCoalesceState,
                          staged: &mut Vec<super::StagedSqe>,
                          has_admitted_not_ready: bool,
                          stopping: bool,
                          now: std::time::Instant,
                          #[cfg(feature = "bench")] events: &mut Vec<
            super::DataWritevCoalesceEvent,
        >| {
            core.stage_sqes_into_with_coalescing(
                16,
                staged,
                policy,
                state,
                has_admitted_not_ready,
                stopping,
                Some(now),
                #[cfg(feature = "bench")]
                &mut |ev| events.push(ev),
            )
            .map_err(|e| anyhow!("stage_sqes_into_with_coalescing: {e:?}"))
        };

        // 1) inflight == 0 submits immediately without deferring.
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t0,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);
        let first_rid = match staged[0] {
            super::StagedSqe::Data(sub) => sub.request_id,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        };
        core.mark_submitted(first_rid)
            .map_err(|e| anyhow!("mark_submitted g0: {e:?}"))?;

        // 2) inflight == 1, ready == 1 < target(4), admitted_not_ready == true -> defer.
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g1: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t0,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert!(staged.is_empty());
        let expected_deadline = t0 + Duration::from_micros(10);
        assert_eq!(state.deadline(), Some(expected_deadline));

        // 3) New frame arrives at t0+4us (ready == 2 < 4) -> deadline MUST NOT reset.
        core.enqueue(make_group(2..3, 12288, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g2: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t0 + Duration::from_micros(4),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert!(staged.is_empty());
        assert_eq!(state.deadline(), Some(expected_deadline));

        // Durability SQEs still stage immediately while DATA frames are deferred.
        core.enqueue_durability_fsync(99)
            .map_err(|e| anyhow!("enqueue fsync: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t0 + Duration::from_micros(5),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert!(matches!(staged[0], super::StagedSqe::Durability(_)));
        assert_eq!(state.deadline(), Some(expected_deadline));
        core.mark_tag_submitted(super::WorkerSqeTag::fsync(99))
            .map_err(|e| anyhow!("mark fsync submitted: {e:?}"))?;
        core.complete_durability_op(super::WorkerSqeTag::fsync(99), 0)
            .map_err(|e| anyhow!("complete fsync: {e:?}"))?;

        // 4) Reaching ready == 4 at t0+6us releases TargetMet and coalesces writev(4).
        core.enqueue(make_group(3..4, 16384, 2, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g3: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t0 + Duration::from_micros(6),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);
        let sub = match staged[0] {
            super::StagedSqe::Data(sub) => sub,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected coalesced Data SQE"),
        };
        assert_eq!(sub.iovecs_len, 4);
        core.mark_submitted(sub.request_id)
            .map_err(|e| anyhow!("mark_submitted coalesced: {e:?}"))?;

        // 5) Separate episode expires at deadline (t0+20us) -> DeadlineExpired.
        let t1 = t0 + Duration::from_micros(10);
        core.enqueue(make_group(4..5, 24576, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g4: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t1,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert!(staged.is_empty());
        assert_eq!(state.deadline(), Some(t1 + Duration::from_micros(10)));
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t1 + Duration::from_micros(10),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);
        let sub2 = match staged[0] {
            super::StagedSqe::Data(sub) => sub,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        };
        core.mark_submitted(sub2.request_id)
            .map_err(|e| anyhow!("mark_submitted g4: {e:?}"))?;

        // 6) admitted_not_ready == false releases immediately (NoAdmittedPending).
        let t2 = t1 + Duration::from_micros(20);
        core.enqueue(make_group(5..6, 28672, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g5: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t2,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert!(staged.is_empty());
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            false,
            false,
            t2 + Duration::from_micros(1),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);
        let sub3 = match staged[0] {
            super::StagedSqe::Data(sub) => sub,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        };
        core.mark_submitted(sub3.request_id)
            .map_err(|e| anyhow!("mark_submitted g5: {e:?}"))?;

        // 7) stopping == true releases immediately (FlushOrStop).
        let t3 = t2 + Duration::from_micros(10);
        core.enqueue(make_group(6..7, 32768, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g6: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t3,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert!(staged.is_empty());
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            true,
            t3 + Duration::from_micros(1),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);
        let sub4 = match staged[0] {
            super::StagedSqe::Data(sub) => sub,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        };
        core.mark_submitted(sub4.request_id)
            .map_err(|e| anyhow!("mark_submitted g6: {e:?}"))?;

        // 8) Dropping inflight to 0 via CQEs releases immediately (InflightZero).
        let t4 = t3 + Duration::from_micros(10);
        core.enqueue(make_group(7..8, 36864, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g7: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t4,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert!(staged.is_empty());
        for (rid, bytes) in [
            (first_rid, 4096),
            (sub.request_id, 4096 * 4),
            (sub2.request_id, 4096),
            (sub3.request_id, 4096),
            (sub4.request_id, 4096),
        ] {
            core.complete_write(rid, bytes)
                .map_err(|e| anyhow!("complete_write: {e:?}"))?;
        }
        assert_eq!(core.inflight_data_sqe_count(), 0);
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t4 + Duration::from_micros(1),
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);
        let sub5 = match staged[0] {
            super::StagedSqe::Data(sub) => sub,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        };
        core.mark_submitted(sub5.request_id)
            .map_err(|e| anyhow!("mark_submitted g7: {e:?}"))?;

        // 9) Leftover tail after a full MaxIovecs(16) SQE defers cleanly without delaying the
        //    16-frame SQE.
        let t5 = t4 + Duration::from_micros(10);
        core.enqueue(make_group(8..9, 40960, 18, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g8: {e:?}"))?;
        stage_step(
            &mut core,
            &mut state,
            &mut staged,
            true,
            false,
            t5,
            #[cfg(feature = "bench")]
            &mut events,
        )?;
        assert_eq!(staged.len(), 1);
        let full_sub = match staged[0] {
            super::StagedSqe::Data(sub) => sub,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected full Data SQE"),
        };
        assert_eq!(full_sub.iovecs_len, 16);
        assert_eq!(core.ready_write_count, 2);
        assert_eq!(state.deadline(), Some(t5 + Duration::from_micros(10)));

        #[cfg(feature = "bench")]
        {
            use super::{DataWritevCoalesceEvent as Ev, DataWritevCoalesceReleaseReason as R};
            assert_eq!(
                events,
                vec![
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                    Ev::DecisionEligible,
                    Ev::DecisionEligible, // during fsync staging poll while DATA stays deferred
                    Ev::Released {
                        reason: R::TargetMet,
                        wait_ns: 6_000,
                    },
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                    Ev::DecisionEligible,
                    Ev::Released {
                        reason: R::DeadlineExpired,
                        wait_ns: 10_000,
                    },
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                    Ev::Released {
                        reason: R::NoAdmittedPending,
                        wait_ns: 1_000,
                    },
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                    Ev::Released {
                        reason: R::FlushOrStop,
                        wait_ns: 1_000,
                    },
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                    Ev::Released {
                        reason: R::InflightZero,
                        wait_ns: 1_000,
                    },
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                ]
            );
        }
        Ok(())
    }

    #[test]
    fn writev_coalesce_poison_cqe_error_clears_deadline_when_queue_empties() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let policy = super::DataWritevCoalescePolicy {
            target_frames: 4,
            max_wait: Duration::from_micros(10),
        };
        let t0 = std::time::Instant::now();
        let mut core = WorkerCore::with_limits(true, 32);
        core.set_data_writev_max_iovecs(16);
        let mut state = super::WritevCoalesceState::default();
        let mut staged = Vec::new();
        #[cfg(feature = "bench")]
        let mut events = Vec::new();

        // 1) Enqueue and submit group 0 so inflight == 1.
        core.enqueue(make_group(0..1, 4096, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g0: {e:?}"))?;
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            false,
            Some(t0),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage g0: {e:?}"))?;
        let first_rid = match staged[0] {
            super::StagedSqe::Data(sub) => sub.request_id,
            super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
        };
        core.mark_submitted(first_rid)
            .map_err(|e| anyhow!("mark_submitted g0: {e:?}"))?;

        // 2) Enqueue group 1 (ready == 1 < 4) while inflight == 1 -> defers and sets deadline.
        core.enqueue(make_group(1..2, 8192, 1, 4096, &drops))
            .map_err(|e| anyhow!("enqueue g1: {e:?}"))?;
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            false,
            Some(t0),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage g1: {e:?}"))?;
        assert!(staged.is_empty());
        assert_eq!(state.deadline(), Some(t0 + Duration::from_micros(10)));

        // 3) DATA CQE error poisons and cancels ready group 1, emptying group_order.
        let _ = core
            .complete_write(first_rid, -libc::EIO)
            .map_err(|e| anyhow!("complete_write error: {e:?}"))?;
        assert_eq!(core.ready_write_count, 0);
        assert!(core.is_idle());
        assert!(core.group_order.is_empty());

        // 4) Next stage pass must clear the stale coalesce deadline before entering the loop.
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            true,
            Some(t0 + Duration::from_micros(2)),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage after poison: {e:?}"))?;
        assert!(staged.is_empty());
        assert_eq!(state.deadline(), None);
        assert!(core.is_idle());

        #[cfg(feature = "bench")]
        {
            use super::{DataWritevCoalesceEvent as Ev, DataWritevCoalesceReleaseReason as R};
            assert_eq!(
                events,
                vec![
                    Ev::DecisionEligible,
                    Ev::DeferredStart,
                    Ev::Released {
                        reason: R::FlushOrStop,
                        wait_ns: 2_000,
                    },
                ]
            );
        }
        Ok(())
    }

    #[test]
    fn writev_coalesce_full_sqe_slots_omits_wake_deadline_and_preserves_original_deadline()
    -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let policy = super::DataWritevCoalescePolicy {
            target_frames: 4,
            max_wait: Duration::from_micros(10),
        };
        let t0 = std::time::Instant::now();
        let mut core = WorkerCore::with_limits(true, super::MAX_OUTSTANDING_SQES + 4);
        core.set_data_writev_max_iovecs(16);
        let mut state = super::WritevCoalesceState::default();
        let mut staged = Vec::new();
        #[cfg(feature = "bench")]
        let mut events = Vec::new();

        // Fill MAX_OUTSTANDING_SQES - 1 DATA SQEs with gapped offsets so each stays 1 SQE.
        for i in 0..(super::MAX_OUTSTANDING_SQES - 1) {
            let ticket = i as u64;
            let offset = (i as u64) * 8192 + 4096;
            core.enqueue(make_group(ticket..(ticket + 1), offset, 1, 4096, &drops))
                .map_err(|e| anyhow!("enqueue fill {i}: {e:?}"))?;
            // Submit with coalescing disabled for fill setup.
            core.stage_sqes_into(1, &mut staged)
                .map_err(|e| anyhow!("stage fill {i}: {e:?}"))?;
            let rid = match staged[0] {
                super::StagedSqe::Data(sub) => sub.request_id,
                super::StagedSqe::Durability(_) => anyhow::bail!("expected Data SQE"),
            };
            core.mark_submitted(rid)
                .map_err(|e| anyhow!("mark_submitted fill {i}: {e:?}"))?;
        }
        assert_eq!(
            core.outstanding_sqe_count(),
            super::MAX_OUTSTANDING_SQES - 1
        );

        // Enqueue 1 ready frame (ready == 1 < 4) while inflight > 0 -> defer with deadline = t0 +
        // 10us.
        let tail_ticket = (super::MAX_OUTSTANDING_SQES - 1) as u64;
        let tail_offset = tail_ticket * 8192 + 4096;
        core.enqueue(make_group(
            tail_ticket..(tail_ticket + 1),
            tail_offset,
            1,
            4096,
            &drops,
        ))
        .map_err(|e| anyhow!("enqueue tail: {e:?}"))?;
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            false,
            Some(t0),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage tail defer: {e:?}"))?;
        assert!(staged.is_empty());
        let expected_deadline = t0 + Duration::from_micros(10);
        assert_eq!(state.deadline(), Some(expected_deadline));

        // Durability Fsync consumes the last SQE slot.
        core.enqueue_durability_fsync(42)
            .map_err(|e| anyhow!("enqueue fsync: {e:?}"))?;
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            false,
            Some(t0 + Duration::from_micros(2)),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage fsync: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        assert!(matches!(staged[0], super::StagedSqe::Durability(_)));
        core.mark_tag_submitted(super::WorkerSqeTag::fsync(42))
            .map_err(|e| anyhow!("mark fsync submitted: {e:?}"))?;
        assert_eq!(core.outstanding_sqe_count(), super::MAX_OUTSTANDING_SQES);

        // Past deadline with 0 free slots: wake deadline excludes coalesce_deadline,
        // and original deadline is preserved without staging or resetting.
        let dur_deadline = t0 + Duration::from_millis(5);
        assert_eq!(
            super::merge_writev_coalesce_wake_deadline(
                None,
                state.deadline(),
                core.outstanding_sqe_count()
            ),
            None
        );
        assert_eq!(
            super::merge_writev_coalesce_wake_deadline(
                Some(dur_deadline),
                state.deadline(),
                core.outstanding_sqe_count()
            ),
            Some(dur_deadline)
        );
        let expired_now = t0 + Duration::from_micros(20);
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            false,
            Some(expired_now),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage while full: {e:?}"))?;
        assert!(staged.is_empty());
        assert_eq!(state.deadline(), Some(expected_deadline));

        // Completing Fsync frees 1 slot -> wake deadline includes coalesce_deadline again,
        // and staging immediately releases on the preserved expired deadline.
        core.complete_durability_op(super::WorkerSqeTag::fsync(42), 0)
            .map_err(|e| anyhow!("complete fsync: {e:?}"))?;
        assert_eq!(
            super::merge_writev_coalesce_wake_deadline(
                None,
                state.deadline(),
                core.outstanding_sqe_count()
            ),
            Some(expected_deadline)
        );
        core.stage_sqes_into_with_coalescing(
            16,
            &mut staged,
            policy,
            &mut state,
            true,
            false,
            Some(expired_now),
            #[cfg(feature = "bench")]
            &mut |ev| events.push(ev),
        )
        .map_err(|e| anyhow!("stage after slot freed: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        assert_eq!(state.deadline(), None);

        #[cfg(feature = "bench")]
        {
            use super::{DataWritevCoalesceEvent as Ev, DataWritevCoalesceReleaseReason as R};
            assert_eq!(
                events.last(),
                Some(&Ev::Released {
                    reason: R::DeadlineExpired,
                    wait_ns: 20_000,
                })
            );
        }
        Ok(())
    }

    #[test]
    fn complete_write_into_reuses_event_and_completed_group_scratch() -> Result<()> {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut core = WorkerCore::with_limits(true, 16);
        core.set_data_writev_max_iovecs(4);

        let mut events_scratch = Vec::with_capacity(8);
        let init_events_cap = events_scratch.capacity();

        // Warm up with a 3-group coalesced writev CQE so both scratch buffers hold capacity >= 3.
        for t in 0..3_u64 {
            core.enqueue(make_group(t..(t + 1), 4096 + t * 4096, 1, 4096, &drops))
                .map_err(|e| anyhow!("enqueue g{t}: {e:?}"))?;
        }
        let mut staged = Vec::new();
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage warmup: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        let super::StagedSqe::Data(sub) = &staged[0] else {
            anyhow::bail!("expected coalesced DATA SQE");
        };
        assert_eq!(sub.iovecs_len, 3);
        let req0 = sub.request_id;
        core.mark_submitted(req0)
            .map_err(|e| anyhow!("mark warmup: {e:?}"))?;
        core.complete_write_into(req0, 3 * 4096, &mut events_scratch)
            .map_err(|e| anyhow!("complete warmup: {e:?}"))?;
        let finished: Vec<u64> = events_scratch
            .iter()
            .filter_map(|ev| match ev {
                super::WorkerEvent::GroupFinished(r) => Some(r.tickets.start),
                _ => None,
            })
            .collect();
        let retired = events_scratch
            .iter()
            .filter(|ev| matches!(ev, super::WorkerEvent::BufferRetired(_)))
            .count();
        assert_eq!(retired, 3);
        assert_eq!(finished, vec![0, 1, 2]);
        let completed_cap = core.completed_groups_scratch.capacity();
        assert!(completed_cap >= 3);
        events_scratch.clear();

        // Complete a second multi-group writev CQE and verify FIFO order + zero capacity growth.
        for t in 3..6_u64 {
            core.enqueue(make_group(t..(t + 1), 4096 + t * 4096, 1, 4096, &drops))
                .map_err(|e| anyhow!("enqueue g{t}: {e:?}"))?;
        }
        core.stage_sqes_into(4, &mut staged)
            .map_err(|e| anyhow!("stage second: {e:?}"))?;
        assert_eq!(staged.len(), 1);
        let super::StagedSqe::Data(sub2) = &staged[0] else {
            anyhow::bail!("expected second coalesced DATA SQE");
        };
        let req1 = sub2.request_id;
        core.mark_submitted(req1)
            .map_err(|e| anyhow!("mark second: {e:?}"))?;
        core.complete_write_into(req1, 3 * 4096, &mut events_scratch)
            .map_err(|e| anyhow!("complete second: {e:?}"))?;
        let finished2: Vec<u64> = events_scratch
            .iter()
            .filter_map(|ev| match ev {
                super::WorkerEvent::GroupFinished(r) => Some(r.tickets.start),
                _ => None,
            })
            .collect();
        assert_eq!(finished2, vec![3, 4, 5]);
        assert_eq!(events_scratch.capacity(), init_events_cap);
        assert_eq!(core.completed_groups_scratch.capacity(), completed_cap);
        assert!(core.group_order.is_empty());
        assert_eq!(core.group_count(), 0);
        Ok(())
    }

    #[test]
    fn shared_sqe_user_data_round_trips_and_checks_bounds() -> Result<()> {
        for slot in [0_u8, 1, 7, 63] {
            for tag in [
                super::WorkerSqeTag::data(super::RequestId(0)),
                super::WorkerSqeTag::frontier_write(42),
                super::WorkerSqeTag::fsync(super::SHARED_SQE_TOKEN_MASK),
            ] {
                let raw = super::encode_shared_sqe_user_data(slot, tag)
                    .map_err(|e| anyhow!("encode failed: {e:?}"))?;
                let (decoded_slot, decoded_tag) = super::decode_shared_sqe_user_data(raw)
                    .map_err(|e| anyhow!("decode failed: {e:?}"))?;
                assert_eq!(decoded_slot, slot);
                assert_eq!(decoded_tag, tag);
            }
        }
        assert!(
            super::encode_shared_sqe_user_data(64, super::WorkerSqeTag::data(super::RequestId(1)),)
                .is_err()
        );
        assert!(
            super::encode_shared_sqe_user_data(
                0,
                super::WorkerSqeTag::fsync(super::SHARED_SQE_TOKEN_MASK + 1),
            )
            .is_err()
        );
        Ok(())
    }

    struct SharedTestDurabilityHandler {
        finished_tx: crossbeam_channel::Sender<GroupWriteResult>,
        fail_poll: Arc<std::sync::atomic::AtomicBool>,
    }

    impl super::DurabilityCqeHandler<DirectBuf> for SharedTestDurabilityHandler {
        fn on_durability_terminal(
            &mut self,
            _terminal: super::DurabilityTerminal<DirectBuf>,
        ) -> Result<super::DurabilityNextOp<DirectBuf>> {
            Ok(super::DurabilityNextOp::None)
        }

        fn on_durability_enqueue_failed(&mut self, _kind: super::DurabilitySqeKind, _token: u64) {
            panic!("unexpected durability enqueue failure in shared worker test");
        }

        fn on_data_group_finished(&mut self, result: &GroupWriteResult) -> Result<()> {
            let _ = self.finished_tx.send(result.clone());
            Ok(())
        }

        fn poll_durability(
            &mut self,
            _now: std::time::Instant,
        ) -> Result<super::DurabilityNextOp<DirectBuf>> {
            if self.fail_poll.load(Ordering::Acquire) {
                return Err(anyhow!("injected fatal shared worker error"));
            }
            Ok(super::DurabilityNextOp::None)
        }

        fn durability_is_idle(&self) -> bool {
            true
        }
    }

    fn make_shared_test_group(ticket: u64, offset: u64, fill: u8) -> Result<WriteGroup<DirectBuf>> {
        let mut buf = DirectBuf::new(DIRECT_IO_ALIGNMENT);
        buf.as_mut_slice().fill(fill);
        buf.set_len(DIRECT_IO_ALIGNMENT);
        WriteGroup::new(
            ticket..ticket + 1,
            vec![WriteBuffer::new(buf, offset, DIRECT_IO_ALIGNMENT)],
        )
        .map_err(|err| anyhow!("build WriteGroup failed: {err:?}"))
    }

    struct SharedTestLane {
        worker: IoWorker<DirectBuf>,
        coordinator: crate::wal::v8::parallel::WalV8ParallelCoordinator,
        finished_rx: crossbeam_channel::Receiver<GroupWriteResult>,
        fail_poll: Arc<std::sync::atomic::AtomicBool>,
        path: std::path::PathBuf,
    }

    fn spawn_two_shared_test_lanes() -> Result<Option<(tempfile::TempDir, [SharedTestLane; 2])>> {
        let dir = tempfile::tempdir()?;
        let mut specs = Vec::with_capacity(2);
        let mut meta = Vec::with_capacity(2);
        for idx in 0..2 {
            let path = dir.path().join(format!("shared-lane-{idx}.wal"));
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)?;
            file.set_len(65_536)?;
            let (coordinator, _progress_tokens) = cursor_completion_coordinator()?;
            let (finished_tx, finished_rx) = crossbeam_channel::unbounded();
            let fail_poll = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fail_for_handler = Arc::clone(&fail_poll);
            specs.push(super::SharedEmbeddedLaneSpec {
                wal_file: Arc::new(file),
                buffer_pool: Arc::new(super::ArrayQueue::new(4)),
                async_write_min_bytes: None,
                allow_out_of_order_groups: false,
                completion_handle: coordinator.worker_completion_handle(),
                group_limit: 4,
                make_handler: Box::new(move |_progress| {
                    Box::new(SharedTestDurabilityHandler {
                        finished_tx,
                        fail_poll: fail_for_handler,
                    })
                }),
            });
            meta.push((coordinator, finished_rx, fail_poll, path));
        }

        let workers = match IoWorker::spawn_shared_embedded_durability_group(specs) {
            Ok(workers) => workers,
            Err(error) if io_uring_unavailable(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut iter = workers.into_iter().zip(meta);
        let (worker0, (coord0, finished_rx0, fail_poll0, path0)) = iter
            .next()
            .ok_or_else(|| anyhow!("missing shared test lane 0"))?;
        let (worker1, (coord1, finished_rx1, fail_poll1, path1)) = iter
            .next()
            .ok_or_else(|| anyhow!("missing shared test lane 1"))?;
        Ok(Some((
            dir,
            [
                SharedTestLane {
                    worker: worker0,
                    coordinator: coord0,
                    finished_rx: finished_rx0,
                    fail_poll: fail_poll0,
                    path: path0,
                },
                SharedTestLane {
                    worker: worker1,
                    coordinator: coord1,
                    finished_rx: finished_rx1,
                    fail_poll: fail_poll1,
                    path: path1,
                },
            ],
        )))
    }

    #[test]
    fn shared_worker_wakeup_race_never_misses_eventfd_or_command_wake() -> Result<()> {
        let (fake_cq, _peer) = UnixStream::pair()?;
        let wake = Arc::new(WorkerWake::new()?);
        let (tx0, rx0) = crossbeam_channel::unbounded::<WorkerCommand<DirectBuf>>();
        let (tx1, rx1) = crossbeam_channel::unbounded::<WorkerCommand<DirectBuf>>();

        for iter in 0..200_usize {
            let target_tx = if iter.is_multiple_of(2) { &tx0 } else { &tx1 };
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            if iter % 4 < 2 {
                // Arrive right before `wait_for_worker_progress` publishes `waiting_for_progress`.
                target_tx
                    .send(WorkerCommand::Wake)
                    .map_err(|_| anyhow!("failed to enqueue wake command"))?;
                wake.signal_if_waiting()?;
                let woke =
                    wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, Some(deadline), || {
                        !rx0.is_empty() || !rx1.is_empty()
                    })?;
                assert!(woke, "iteration {iter} should observe queued command");
            } else {
                // Arrive right after `waiting_for_progress` is published (eventfd wake path).
                let wake_for_thread = Arc::clone(&wake);
                let tx_for_thread = target_tx.clone();
                let producer = std::thread::spawn(move || {
                    let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
                    while !wake_for_thread.waiting_for_progress.load(Ordering::SeqCst) {
                        assert!(
                            std::time::Instant::now() < wait_deadline,
                            "timed out waiting for waiting_for_progress"
                        );
                        std::hint::spin_loop();
                    }
                    tx_for_thread
                        .send(WorkerCommand::Wake)
                        .expect("queue wake command");
                    wake_for_thread
                        .signal_if_waiting()
                        .expect("signal shared eventfd");
                });
                let woke =
                    wait_for_worker_progress(fake_cq.as_raw_fd(), &wake, Some(deadline), || {
                        !rx0.is_empty() || !rx1.is_empty()
                    })?;
                producer
                    .join()
                    .map_err(|_| anyhow!("wakeup producer thread panicked"))?;
                assert!(woke, "iteration {iter} should wake from eventfd");
            }
            assert!(
                std::time::Instant::now() < deadline,
                "iteration {iter} hit 5s deadline without waking"
            );
            let mut drained = 0_usize;
            while rx0.try_recv().is_ok() {
                drained += 1;
            }
            while rx1.try_recv().is_ok() {
                drained += 1;
            }
            assert_eq!(drained, 1, "iteration {iter} should observe queued wake");
        }
        Ok(())
    }

    #[test]
    fn shared_worker_partial_shutdown_keeps_sibling_active() -> Result<()> {
        let Some((_dir, [lane0, lane1])) = spawn_two_shared_test_lanes()? else {
            return Ok(());
        };
        let tid0 = lane0.worker.worker_thread_id_for_test();
        let tid1 = lane1.worker.worker_thread_id_for_test();
        assert!(tid0.is_some());
        assert_eq!(tid0, tid1);

        lane0
            .worker
            .client()
            .submit_group(make_shared_test_group(0, 0, 0x10)?)?;
        lane1
            .worker
            .client()
            .submit_group(make_shared_test_group(0, 0, 0xA1)?)?;

        let done0 = lane0.finished_rx.recv_timeout(Duration::from_secs(5))?;
        let done1 = lane1.finished_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(done0.tickets, 0..1);
        assert_eq!(done0.error, None);
        assert_eq!(done1.tickets, 0..1);
        assert_eq!(done1.error, None);

        lane0.worker.close()?;

        lane1.worker.client().submit_group(make_shared_test_group(
            1,
            DIRECT_IO_ALIGNMENT as u64,
            0xB2,
        )?)?;
        let done1_after = lane1.finished_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(done1_after.tickets, 1..2);
        assert_eq!(done1_after.error, None);

        lane1.worker.close()?;

        let bytes = std::fs::read(&lane1.path)?;
        assert!(bytes[..DIRECT_IO_ALIGNMENT].iter().all(|&b| b == 0xA1));
        assert!(
            bytes[DIRECT_IO_ALIGNMENT..DIRECT_IO_ALIGNMENT * 2]
                .iter()
                .all(|&b| b == 0xB2)
        );
        Ok(())
    }

    #[test]
    fn shared_worker_rebase_quiescent_and_non_quiescent() -> Result<()> {
        let Some((_dir, [lane0, lane1])) = spawn_two_shared_test_lanes()? else {
            return Ok(());
        };
        let ack0 = lane0.worker.client().rebase_cursor(WorkerRebaseCursor {
            next_ticket: 5,
            next_file_offset: Some(20_480),
            generation: 1,
        })?;
        assert_eq!(ack0, 1);

        lane0
            .worker
            .client()
            .submit_group(make_shared_test_group(5, 20_480, 0x33)?)?;
        let done0 = lane0.finished_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(done0.tickets, 5..6);
        assert_eq!(done0.error, None);

        let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while lane0.worker.slots.active_groups.load(Ordering::Acquire) > 0 {
            anyhow::ensure!(
                std::time::Instant::now() < wait_deadline,
                "timed out waiting for lane0 active_groups == 0"
            );
            std::thread::yield_now();
        }

        // Wait until the shared worker is freshly parked in `ppoll`, then queue a group
        // and a rebase back-to-back so the worker drains both in the same iteration.
        lane0.worker.wake_handle()();
        let park_deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !lane0
            .worker
            .wake
            .waiting_for_progress
            .load(Ordering::SeqCst)
        {
            anyhow::ensure!(
                std::time::Instant::now() < park_deadline,
                "timed out waiting for shared worker to park"
            );
            std::thread::sleep(Duration::from_micros(50));
        }

        let permit = lane0.worker.client().acquire_group_permit_for_test()?;
        let group_id = {
            let mut state = lane0.worker.slots.state.lock();
            let id = state.next_group_id;
            state.next_group_id += 1;
            id
        };
        let (reply_tx, reply_rx) = bounded(1);
        lane0
            .worker
            .commands
            .send(WorkerCommand::Group {
                id: super::GroupId(group_id),
                group: make_shared_test_group(6, 24_576, 0x44)?,
                permit,
            })
            .map_err(|_| anyhow!("failed to enqueue non-quiescent test group"))?;
        lane0
            .worker
            .commands
            .send(WorkerCommand::Rebase {
                cursor: WorkerRebaseCursor {
                    next_ticket: 10,
                    next_file_offset: Some(40_960),
                    generation: 2,
                },
                reply: reply_tx,
            })
            .map_err(|_| anyhow!("failed to enqueue non-quiescent test rebase"))?;
        lane0.worker.wake.signal_if_waiting()?;

        let rebase_err = reply_rx
            .recv_timeout(Duration::from_secs(5))?
            .expect_err("non-quiescent lane0 rebase must fail");
        assert!(
            rebase_err.contains("not quiescent for rebase"),
            "unexpected rebase error: {rebase_err}"
        );

        let done0_second = lane0.finished_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(done0_second.tickets, 6..7);
        assert_eq!(done0_second.error, None);

        // Sibling lane 1 must remain completely healthy.
        lane1
            .worker
            .client()
            .submit_group(make_shared_test_group(0, 0, 0x55)?)?;
        let done1_first = lane1.finished_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(done1_first.tickets, 0..1);
        assert_eq!(done1_first.error, None);

        let ack1 = lane1.worker.client().rebase_cursor(WorkerRebaseCursor {
            next_ticket: 5,
            next_file_offset: Some(20_480),
            generation: 1,
        })?;
        assert_eq!(ack1, 1);

        lane1
            .worker
            .client()
            .submit_group(make_shared_test_group(5, 20_480, 0x66)?)?;
        let done1_second = lane1.finished_rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(done1_second.tickets, 5..6);
        assert_eq!(done1_second.error, None);

        lane0.worker.close()?;
        lane1.worker.close()?;
        Ok(())
    }

    #[test]
    fn shared_worker_fatal_error_unblocks_sibling_lane() -> Result<()> {
        let Some((_dir, [lane0, lane1])) = spawn_two_shared_test_lanes()? else {
            return Ok(());
        };
        lane0.fail_poll.store(true, Ordering::Release);
        lane0.worker.wake_handle()();

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !lane1.coordinator.is_poisoned() {
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "timed out waiting for sibling coordinator poison after fatal shared worker error"
            );
            std::thread::sleep(Duration::from_millis(2));
        }

        let submit_err = lane1
            .worker
            .client()
            .submit_group(make_shared_test_group(0, 0, 0x77)?)
            .expect_err("sibling lane submit_group must fail after worker fatal error");
        assert!(
            submit_err.to_string().contains("closed"),
            "unexpected sibling submit error: {submit_err:#}"
        );

        let (done_tx, done_rx) = bounded(1);
        let worker0 = lane0.worker;
        let worker1 = lane1.worker;
        let closer = std::thread::spawn(move || {
            let r0 = worker0.close();
            let r1 = worker1.close();
            let _ = done_tx.send((r0, r1));
        });
        let (r0, r1) = done_rx
            .recv_timeout(Duration::from_secs(2))
            .map_err(|_| anyhow!("closing shared lanes hung after fatal error"))?;
        closer
            .join()
            .map_err(|_| anyhow!("shared lane closer thread panicked"))?;
        assert!(
            r0.is_err() || r1.is_err(),
            "at least one shared lane close must report the fatal worker error"
        );
        Ok(())
    }
}
