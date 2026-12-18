use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use aionui_api_types::{TeamChildTurnPayload, TeamRunStatus};

use crate::events::{TEAM_CHILD_TURN_CANCELLED_EVENT, TEAM_CHILD_TURN_COMPLETED_EVENT, TEAM_CHILD_TURN_STARTED_EVENT};
use crate::mailbox::Mailbox;
use crate::ports::{
    AgentTurnExecutionError, AgentTurnExecutionPort, AgentTurnRequest, AgentTurnSource, AgentTurnStarted,
    AgentTurnStartedCallback,
};
use crate::scheduler::TeammateManager;
use crate::session::{PrepareBatchResult, TeamSession, WakeInput};
use crate::team_run::target_role_for;
use crate::types::TeammateStatus;
use crate::work_coordinator::{BatchFailureResult, CommitResult, StartCommitResult, WorkBatch};
use crate::work_source::WorkSource;

pub struct EventLoopRegistry {
    notifiers: DashMap<String, Arc<Notify>>,
    handles: DashMap<String, JoinHandle<()>>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    lifecycle: Mutex<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventLoopRegistrationError {
    Duplicate,
    Stopped,
}

impl Default for EventLoopRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl EventLoopRegistry {
    pub fn new() -> Self {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        Self {
            notifiers: DashMap::new(),
            handles: DashMap::new(),
            shutdown_tx,
            shutdown_rx,
            lifecycle: Mutex::new(false),
        }
    }

    pub fn has(&self, slot_id: &str) -> bool {
        self.notifiers.contains_key(slot_id)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.notifiers.len()
    }

    pub fn notify(&self, slot_id: &str) {
        if let Some(notify) = self.notifiers.get(slot_id) {
            notify.notify_one();
        }
    }

    pub fn spawn(&self, slot_id: &str, ctx: AgentLoopContext) -> Result<(), EventLoopRegistrationError> {
        let stopped = self.lock_lifecycle();
        if *stopped {
            return Err(EventLoopRegistrationError::Stopped);
        }
        let notify = Arc::new(Notify::new());
        match self.notifiers.entry(slot_id.to_owned()) {
            Entry::Occupied(_) => {
                debug!(
                    team_id = %ctx.team_id,
                    slot_id,
                    "agent event loop registration ignored because slot is already registered"
                );
                return Err(EventLoopRegistrationError::Duplicate);
            }
            Entry::Vacant(entry) => {
                entry.insert(notify.clone());
            }
        }
        let handle = tokio::spawn(run_event_loop(notify, self.shutdown_rx.clone(), ctx));
        self.handles.insert(slot_id.to_owned(), handle);
        Ok(())
    }

    pub fn remove(&self, slot_id: &str) {
        let _lifecycle = self.lock_lifecycle();
        self.notifiers.remove(slot_id);
        if let Some((_, handle)) = self.handles.remove(slot_id) {
            handle.abort();
        }
    }

    pub fn shutdown(&self) {
        let mut stopped = self.lock_lifecycle();
        if *stopped {
            return;
        }
        *stopped = true;
        let _ = self.shutdown_tx.send(true);
        for entry in self.handles.iter() {
            entry.value().abort();
        }
        self.handles.clear();
        self.notifiers.clear();
    }

    fn lock_lifecycle(&self) -> MutexGuard<'_, bool> {
        self.lifecycle.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

pub struct AgentLoopContext {
    pub team_id: String,
    pub slot_id: String,
    pub user_id: String,
    pub session: Arc<TeamSession>,
    pub scheduler: Arc<TeammateManager>,
    pub mailbox: Arc<Mailbox>,
    pub turn_port: Arc<dyn AgentTurnExecutionPort>,
    pub registry: Arc<EventLoopRegistry>,
}

fn is_retryable_start_skip(error: &AgentTurnExecutionError) -> bool {
    matches!(error, AgentTurnExecutionError::Skipped { reason } if reason.contains("already running"))
}

async fn run_event_loop(
    notify: Arc<Notify>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ctx: AgentLoopContext,
) {
    info!(
        team_id = %ctx.team_id,
        slot_id = %ctx.slot_id,
        "agent event loop started"
    );
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|stopped| *stopped) => return,
            _ = notify.notified() => {}
        }

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            match ctx.session.prepare_next_batch(&ctx.slot_id).await {
                Ok(PrepareBatchResult::Execute { batch, input }) => {
                    if execute_and_finalize(&ctx, *batch, input).await == ExecuteResult::WaitForSignal {
                        break;
                    }
                }
                Ok(PrepareBatchResult::SettleSignals { intent_ids }) => {
                    ctx.session.handle_signal_intents(&ctx.slot_id, &intent_ids).await;
                }
                Ok(
                    PrepareBatchResult::WaitingForCompletion
                    | PrepareBatchResult::Blocked
                    | PrepareBatchResult::Quiescent,
                ) => break,
                Err(error) => {
                    warn!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        error = %error,
                        "event loop reconcile failed"
                    );
                    break;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecuteResult {
    ContinueDraining,
    WaitForSignal,
}

async fn execute_and_finalize(ctx: &AgentLoopContext, batch: WorkBatch, input: WakeInput) -> ExecuteResult {
    ctx.session.mirror_unread_to_conversation(&input).await;
    let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Working).await;

    // Wake-timeout watchdog (W4 wiring): arm before the turn starts and clear
    // on every terminal path below, so a turn whose stream goes silent longer
    // than WAKE_TIMEOUT_MS recovers the slot instead of wedging it in Working
    // forever (internals.md known bug #2). Arming is skipped when the port
    // cannot hand us a live stream subscription (cold-start pre-registration
    // window) — that turn simply runs unwatched, matching today's behavior.
    let watchdog_armed = arm_turn_watchdog(ctx, &input.conversation_id);

    let files = input
        .unread
        .iter()
        .filter_map(|message| message.files.as_ref())
        .flatten()
        .cloned()
        .collect();
    let unread_message_ids = input
        .unread
        .iter()
        .map(|message| message.id.clone())
        .collect::<Vec<_>>();
    let started_seen = Arc::new(AtomicBool::new(false));
    let coordinator = ctx.session.work_coordinator().clone();
    let cancellation_port = ctx.session.cancellation_port().clone();
    let user_id = ctx.user_id.clone();
    let conversation_id = input.conversation_id.clone();
    let callback_batch = batch.clone();
    let callback_started = started_seen.clone();
    let callback_emitter = ctx.session.team_event_emitter();
    let on_started: AgentTurnStartedCallback = Arc::new(move |started: AgentTurnStarted| {
        let coordinator = coordinator.clone();
        let cancellation_port = cancellation_port.clone();
        let user_id = user_id.clone();
        let conversation_id = conversation_id.clone();
        let batch = callback_batch.clone();
        let callback_started = callback_started.clone();
        let emitter = callback_emitter.clone();
        Box::pin(async move {
            callback_started.store(true, Ordering::SeqCst);
            match coordinator.mark_started(&batch, &started.turn_id) {
                StartCommitResult::Accepted => {
                    if let Some(team_run_id) = started.team_run_id {
                        emitter.broadcast_child_turn(
                            TEAM_CHILD_TURN_STARTED_EVENT,
                            TeamChildTurnPayload {
                                team_id: emitter.team_id().to_owned(),
                                team_run_id,
                                slot_id: started.slot_id,
                                role: started.role,
                                conversation_id: started.conversation_id,
                                turn_id: started.turn_id,
                                status: TeamRunStatus::Running,
                                reason: None,
                                replacement_message_id: None,
                            },
                        );
                    }
                }
                StartCommitResult::CancelImmediately => {
                    let interrupt = coordinator.take_interrupt_metadata(&batch.batch_id);
                    if let Err(error) = cancellation_port
                        .cancel_agent_turn(&user_id, &conversation_id, &started.turn_id)
                        .await
                    {
                        warn!(
                            slot_id = %batch.slot_id,
                            batch_id = %batch.batch_id,
                            turn_id = %started.turn_id,
                            error = %error,
                            "late-start team batch cancellation failed"
                        );
                    }
                    coordinator.cancel_batch(&batch, "late_start_cancelled");
                    if let Some(team_run_id) = started.team_run_id {
                        emitter.broadcast_child_turn(
                            TEAM_CHILD_TURN_CANCELLED_EVENT,
                            TeamChildTurnPayload {
                                team_id: emitter.team_id().to_owned(),
                                team_run_id,
                                slot_id: started.slot_id,
                                role: started.role,
                                conversation_id: started.conversation_id,
                                turn_id: started.turn_id,
                                status: TeamRunStatus::Cancelled,
                                reason: interrupt.as_ref().and_then(|metadata| metadata.reason.clone()),
                                replacement_message_id: interrupt.map(|metadata| metadata.replacement_message_id),
                            },
                        );
                    }
                }
                StartCommitResult::StaleOwner => {}
            }
        })
    });
    let request = AgentTurnRequest {
        team_run_id: batch.team_run_ids.first().cloned(),
        team_id: ctx.team_id.clone(),
        slot_id: ctx.slot_id.clone(),
        role: target_role_for(input.agent_role),
        conversation_id: input.conversation_id.clone(),
        user_id: ctx.user_id.clone(),
        content: input.first_message,
        files,
        source: AgentTurnSource::Mailbox {
            unread_count: unread_message_ids.len(),
            unread_message_ids,
        },
        on_started: Some(on_started),
    };

    let outcome = match ctx.turn_port.run_agent_turn(request).await {
        Ok(outcome) => outcome,
        Err(error) if !started_seen.load(Ordering::SeqCst) && is_retryable_start_skip(&error) => {
            if watchdog_armed {
                ctx.scheduler.clear_wake_timeout(&ctx.slot_id);
            }
            ctx.session.work_coordinator().retry_start(&batch, "already_running");
            let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
            return ExecuteResult::WaitForSignal;
        }
        Err(error) => {
            if watchdog_armed {
                ctx.scheduler.clear_wake_timeout(&ctx.slot_id);
            }
            if ctx.session.work_coordinator().is_batch_cancelled(&batch) {
                // The turn never reached `mark_started`, so neither the interrupting
                // caller (it had no turn_id) nor the late-start callback claimed this
                // batch's interrupt metadata. Drain it here or it stays in the
                // coordinator for the rest of the session. There is no turn_id to
                // hang a child-turn event on, so the reason is logged instead.
                if let Some(metadata) = ctx.session.work_coordinator().take_interrupt_metadata(&batch.batch_id) {
                    info!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        batch_id = %batch.batch_id,
                        replacement_message_id = %metadata.replacement_message_id,
                        has_reason = metadata.reason.is_some(),
                        "interrupted team batch never started; interrupt metadata drained without a child-turn event"
                    );
                }
                let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
                finalize_scheduler_turn(ctx).await;
                return ExecuteResult::ContinueDraining;
            }
            warn!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                error = %error,
                "agent turn start failed"
            );
            let failure = ctx.session.work_coordinator().fail_batch(&batch, "turn_start_failed");
            finalize_failed_delivery(ctx, &batch, &failure).await;
            // finalize FIRST: finalize_turn runs mark_idle, which unconditionally
            // writes Idle — any Error set before it would be erased. Only the
            // exhausted delivery (retry budget spent, slot paused, lead
            // notified) — the one turn-level outcome that legitimately parks
            // the slot in Error, pinned by
            // repeated_start_failure_stops_after_three_attempts — needs to be
            // re-applied after finalization; a mid-retry failure keeps the
            // Idle mark_idle already wrote, so we do not duplicate the status
            // write and broadcast.
            finalize_scheduler_turn(ctx).await;
            if !failure.exhausted_message_ids.is_empty() {
                let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Error).await;
            }
            return ExecuteResult::ContinueDraining;
        }
    };

    // Only a spent delivery retry budget parks the slot in Error; that write
    // must survive the common tail below, where finalize_scheduler_turn runs
    // mark_idle (an unconditional Idle write that would erase it). An ordinary
    // failed turn needs nothing — mark_idle's Idle already stands, so no
    // duplicate status write/broadcast. Same finalize-first/status-after
    // ordering as the turn_start_failed arm.
    let (terminal_status, terminal_team_run_ids, pending_slot_status) =
        if ctx.session.work_coordinator().is_batch_cancelled(&batch) {
            if watchdog_armed {
                ctx.scheduler.clear_wake_timeout(&ctx.slot_id);
            }
            let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
            (None, batch.team_run_ids.clone(), None)
        } else if outcome.status.is_success() {
            let completion = ctx.session.work_coordinator().complete_batch_with_ack(&batch);
            if completion.commit_result == CommitResult::Committed {
                mark_message_ids_read(ctx, &batch, &completion.ack_message_ids).await;
            }
            (
                (completion.commit_result == CommitResult::Committed).then_some(TeamRunStatus::Completed),
                completion.team_run_ids,
                None,
            )
        } else {
            let failure = ctx.session.work_coordinator().fail_batch(&batch, "turn_failed");
            finalize_failed_delivery(ctx, &batch, &failure).await;
            // Same exhaustion split as the turn_start_failed arm: the failed run's
            // accounting lives on the team run (TeamRunStatus::Failed below), not
            // on the slot. Only a spent retry budget (slot paused, lead notified)
            // parks the slot in Error via `pending_slot_status` below; an ordinary
            // failed turn keeps the Idle that the common-tail mark_idle writes,
            // which re-opens the slot for the next batch.
            let pending = (!failure.exhausted_message_ids.is_empty()).then_some(TeammateStatus::Error);
            (
                (failure.commit_result == CommitResult::Committed).then_some(TeamRunStatus::Failed),
                batch.team_run_ids.clone(),
                pending,
            )
        };
    if let Some(status) = terminal_status {
        let emitter = ctx.session.team_event_emitter();
        for team_run_id in &terminal_team_run_ids {
            emitter.broadcast_child_turn(
                TEAM_CHILD_TURN_COMPLETED_EVENT,
                TeamChildTurnPayload {
                    team_id: ctx.team_id.clone(),
                    team_run_id: team_run_id.clone(),
                    slot_id: ctx.slot_id.clone(),
                    role: target_role_for(input.agent_role),
                    conversation_id: outcome.conversation_id.clone(),
                    turn_id: outcome.turn_id.clone(),
                    status: status.clone(),
                    reason: None,
                    replacement_message_id: None,
                },
            );
        }
    }

    if watchdog_armed {
        ctx.scheduler.clear_wake_timeout(&ctx.slot_id);
    }
    finalize_scheduler_turn(ctx).await;
    // Applied after finalize_scheduler_turn so mark_idle cannot erase it.
    // Only ever Some(Error) — Idle outcomes need no second write.
    if let Some(status) = pending_slot_status {
        let _ = ctx.scheduler.set_status(&ctx.slot_id, status).await;
    }
    ExecuteResult::ContinueDraining
}

/// Arm the per-turn inactivity watchdog for this slot.
///
/// Returns `true` when the watchdog is armed (and callers must clear it on
/// every terminal path), `false` when no live stream subscription was
/// available and the turn runs unwatched — identical to the pre-watchdog
/// behavior.
///
/// The timeout handler mirrors the shape `handle_inactivity_timeout` was
/// designed for (PR #99): recover the slot locally, and when the caller is a
/// teammate, hand the lead's slot id back so the lead is re-woken to react
/// (e.g. reassign the work). A lead that wedges is cleaned up locally; there
/// is no higher authority to notify and it must not self-wake.
#[allow(clippy::too_many_lines)]
fn arm_turn_watchdog(ctx: &AgentLoopContext, conversation_id: &str) -> bool {
    let Some(stream_rx) = ctx.turn_port.subscribe_turn_events(conversation_id) else {
        debug!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            "turn watchdog not armed: no live stream subscription"
        );
        return false;
    };

    let scheduler = ctx.scheduler.clone();
    let session = ctx.session.clone();
    let team_id = ctx.team_id.clone();
    let timed_slot_id = ctx.slot_id.clone();
    let on_timeout: crate::scheduler::WakeTimeoutHandler = Arc::new(move |slot_id: String| {
        let scheduler = scheduler.clone();
        let session = session.clone();
        let team_id = team_id.clone();
        let timed_slot_id = timed_slot_id.clone();
        Box::pin(async move {
            match scheduler.handle_inactivity_timeout(&slot_id).await {
                Ok(Some(lead_slot_id)) => {
                    warn!(
                        team_id = %team_id,
                        slot_id = %slot_id,
                        lead_slot_id = %lead_slot_id,
                        "team agent turn exceeded inactivity window; slot recovered, waking lead"
                    );
                    session.event_loops().notify(&lead_slot_id);
                }
                Ok(None) => {
                    warn!(
                        team_id = %team_id,
                        slot_id = %slot_id,
                        "team agent turn exceeded inactivity window; slot recovered (lead or no lead to wake)"
                    );
                }
                Err(error) => {
                    // Unknown slot (already removed) is the expected race when
                    // the turn settles at the same moment the deadline fires —
                    // clear_wake_timeout and removal both raced the timer.
                    warn!(
                        team_id = %team_id,
                        slot_id = %slot_id,
                        error = %error,
                        "team inactivity-timeout recovery failed"
                    );
                    let _ = timed_slot_id;
                }
            }
        })
    });

    ctx.scheduler.arm_wake_timeout(&ctx.slot_id, stream_rx, on_timeout);
    true
}

async fn finalize_scheduler_turn(ctx: &AgentLoopContext) {
    match ctx.scheduler.finalize_turn(&ctx.slot_id).await {
        Ok(Some(wake_target)) if wake_target != ctx.slot_id => {
            if let Err(error) = ctx
                .session
                .enqueue_leader_settle_signal(&wake_target, WorkSource::IdleNotification)
                .await
            {
                warn!(
                    team_id = %ctx.team_id,
                    slot_id = %ctx.slot_id,
                    wake_target,
                    error = %error,
                    "leader settle signal enqueue failed"
                );
            }
        }
        Ok(_) => {}
        Err(error) => warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            error = %error,
            "scheduler turn finalization failed"
        ),
    }
}

async fn finalize_failed_delivery(ctx: &AgentLoopContext, batch: &WorkBatch, failure: &BatchFailureResult) {
    if failure.exhausted_message_ids.is_empty() {
        return;
    }
    warn!(
        team_id = %ctx.team_id,
        slot_id = %ctx.slot_id,
        batch_id = %batch.batch_id,
        exhausted_message_count = failure.exhausted_message_ids.len(),
        "team batch delivery retry limit reached; messages abandoned and slot paused"
    );
    mark_message_ids_read(ctx, batch, &failure.exhausted_message_ids).await;
    // The slot is now paused and only a user or lead intervention can resume it,
    // so the lead has to hear about it or it will wait on a teammate forever.
    if let Err(error) = ctx
        .session
        .notify_leader_delivery_exhausted(&ctx.slot_id, failure.exhausted_message_ids.len())
        .await
    {
        warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            error = %error,
            "team delivery exhaustion notice to lead failed"
        );
    }
}

async fn mark_message_ids_read(ctx: &AgentLoopContext, batch: &WorkBatch, message_ids: &[String]) {
    if message_ids.is_empty() {
        return;
    }
    match ctx.mailbox.mark_read_batch(&ctx.team_id, message_ids).await {
        Ok(()) => debug!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            ack_count = message_ids.len(),
            "team batch mailbox messages marked read"
        ),
        Err(error) => warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            error = %error,
            "team batch mailbox terminal mark-read failed"
        ),
    }
}

#[cfg(test)]
mod registry_lifecycle_tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use super::EventLoopRegistry;

    #[test]
    fn remove_waits_for_in_progress_registration_lifecycle() {
        let registry = Arc::new(EventLoopRegistry::new());
        let lifecycle = registry.lock_lifecycle();
        let (calling_tx, calling_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = Arc::clone(&registry);
        let thread = std::thread::spawn(move || {
            calling_tx.send(()).unwrap();
            worker.remove("worker-1");
            done_tx.send(()).unwrap();
        });
        calling_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(lifecycle);
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        thread.join().unwrap();
    }
}
#[cfg(test)]
mod watchdog_wiring_tests {
    use std::path::PathBuf;
    use std::sync::{Arc, Weak};
    use std::time::Duration;

    use tokio::sync::broadcast;

    use aionui_ai_agent::protocol::events::AgentStreamEvent;
    use aionui_api_types::WebSocketMessage;
    use aionui_realtime::EventBroadcaster;

    use super::{AgentLoopContext, arm_turn_watchdog};
    use crate::message_projection::TeamProjectionMessageStore;
    use crate::ports::{
        AgentTurnCancellationPort, AgentTurnExecutionError, AgentTurnExecutionPort, AgentTurnOutcome, AgentTurnRequest,
        AgentTurnStatus,
    };
    use crate::session::TeamSession;
    use crate::test_utils::MockTeamRepo;
    use crate::types::{Team, TeamAgent, TeammateRole, TeammateStatus};

    /// Turn port exposing a controllable live stream, as the production
    /// adapter does via `task_manager.get_task().subscribe()`.
    struct StreamingTurnPort {
        event_tx: broadcast::Sender<AgentStreamEvent>,
    }

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for StreamingTurnPort {
        async fn run_agent_turn(
            &self,
            _request: AgentTurnRequest,
        ) -> Result<AgentTurnOutcome, AgentTurnExecutionError> {
            Ok(AgentTurnOutcome {
                conversation_id: "conv-wdt".into(),
                turn_id: "turn-wdt".into(),
                status: AgentTurnStatus::Completed,
                runtime: None,
            })
        }

        fn subscribe_turn_events(&self, _conversation_id: &str) -> Option<broadcast::Receiver<AgentStreamEvent>> {
            Some(self.event_tx.subscribe())
        }
    }

    /// Port without a live subscription (cold-start window): inherits the
    /// trait default, which returns None.
    struct ColdTurnPort;

    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for ColdTurnPort {
        async fn run_agent_turn(
            &self,
            _request: AgentTurnRequest,
        ) -> Result<AgentTurnOutcome, AgentTurnExecutionError> {
            Ok(AgentTurnOutcome {
                conversation_id: "conv-cold".into(),
                turn_id: "turn-cold".into(),
                status: AgentTurnStatus::Completed,
                runtime: None,
            })
        }
    }

    struct NullBroadcaster;
    impl EventBroadcaster for NullBroadcaster {
        fn broadcast(&self, _msg: WebSocketMessage<serde_json::Value>) {}
    }

    struct NoopCancellationPort;

    #[async_trait::async_trait]
    impl AgentTurnCancellationPort for NoopCancellationPort {
        async fn cancel_agent_turn(
            &self,
            _user_id: &str,
            _conversation_id: &str,
            _turn_id: &str,
        ) -> Result<(), AgentTurnExecutionError> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct NoopProjectionStore;

    #[async_trait::async_trait]
    impl TeamProjectionMessageStore for NoopProjectionStore {
        fn mint_message_id(&self) -> String {
            "msg-test".into()
        }

        async fn find_projected_message(
            &self,
            _conversation_id: &str,
            _msg_id: &str,
            _msg_type: &str,
        ) -> Result<Option<aionui_db::models::MessageRow>, crate::error::TeamError> {
            Ok(None)
        }

        async fn insert_projected_message(
            &self,
            _row: &aionui_db::models::MessageRow,
        ) -> Result<(), crate::error::TeamError> {
            Ok(())
        }
    }

    /// Empty stub task manager — mirrors session.rs's `empty_task_manager`
    /// shape; team tests never spawn real agent processes.
    struct StubTaskManager;

    #[async_trait::async_trait]
    impl aionui_ai_agent::IWorkerTaskManager for StubTaskManager {
        fn get_task(&self, _conversation_id: &str) -> Option<aionui_ai_agent::agent_task::AgentInstance> {
            None
        }

        async fn get_or_build_task(
            &self,
            _conversation_id: &str,
            _options: aionui_ai_agent::types::BuildTaskOptions,
        ) -> Result<aionui_ai_agent::agent_task::AgentInstance, aionui_ai_agent::error::AgentError> {
            Err(aionui_ai_agent::error::AgentError::Internal(
                "stub task manager cannot build tasks".into(),
            ))
        }

        fn kill(
            &self,
            _conversation_id: &str,
            _reason: Option<aionui_common::AgentKillReason>,
        ) -> Result<(), aionui_ai_agent::error::AgentError> {
            Ok(())
        }

        fn kill_and_wait(
            &self,
            _conversation_id: &str,
            _reason: Option<aionui_common::AgentKillReason>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>> {
            Box::pin(std::future::ready(()))
        }

        async fn clear(&self) {}

        fn active_count(&self) -> usize {
            0
        }

        fn collect_idle(&self, _idle_threshold_ms: i64) -> Vec<String> {
            Vec::new()
        }
    }

    fn make_team() -> Team {
        // The same two-slot shape session.rs tests use, so `worker-1` is a
        // scheduler-registered slot and `lead-1` exists for wake routing.
        Team {
            id: "t1".into(),
            name: "watchdog-test".into(),
            workspace: "/tmp/watchdog-test".into(),
            agents: vec![
                TeamAgent {
                    slot_id: "lead-1".into(),
                    name: "Lead".into(),
                    role: TeammateRole::Lead,
                    conversation_id: "c1".into(),
                    backend: "acp".into(),
                    model: "claude".into(),
                    assistant_id: None,
                    status: None,
                    conversation_type: None,
                    cli_path: None,
                },
                TeamAgent {
                    slot_id: "worker-1".into(),
                    name: "Worker".into(),
                    role: TeammateRole::Teammate,
                    conversation_id: "c2".into(),
                    backend: "acp".into(),
                    model: "claude".into(),
                    assistant_id: None,
                    status: None,
                    conversation_type: None,
                    cli_path: None,
                },
            ],
            lead_agent_id: Some("lead-1".into()),
            created_at: 1000,
            updated_at: 1000,
        }
    }

    async fn start_session_with_port(turn_port: Arc<dyn AgentTurnExecutionPort>) -> Arc<TeamSession> {
        let repo: Arc<dyn aionui_db::ITeamRepository> = Arc::new(MockTeamRepo::new());
        let broadcaster: Arc<dyn EventBroadcaster> = Arc::new(NullBroadcaster);
        let projection_store: Arc<dyn TeamProjectionMessageStore> = Arc::new(NoopProjectionStore);
        Arc::new(
            TeamSession::start(
                make_team(),
                repo,
                broadcaster,
                Arc::new(PathBuf::from("/tmp/aioncore-test")),
                Arc::new(StubTaskManager),
                turn_port,
                Arc::new(NoopCancellationPort),
                projection_store,
                "user-test".into(),
                Weak::new(),
            )
            .await
            .unwrap(),
        )
    }

    fn loop_context(session: &Arc<TeamSession>) -> AgentLoopContext {
        AgentLoopContext {
            team_id: session.team_id().to_owned(),
            slot_id: "worker-1".to_owned(),
            user_id: session.user_id().to_owned(),
            session: session.clone(),
            scheduler: session.scheduler().clone(),
            mailbox: session.mailbox().clone(),
            turn_port: session.turn_port().clone(),
            registry: session.event_loops().clone(),
        }
    }

    #[tokio::test]
    async fn watchdog_not_armed_without_live_stream() {
        let session = start_session_with_port(Arc::new(ColdTurnPort)).await;
        let ctx = loop_context(&session);
        assert!(!arm_turn_watchdog(&ctx, "conv-cold"));
    }

    #[tokio::test]
    async fn watchdog_armed_and_cleared_around_a_turn() {
        let (event_tx, _rx) = broadcast::channel(16);
        let session = start_session_with_port(Arc::new(StreamingTurnPort { event_tx })).await;
        let ctx = loop_context(&session);

        assert!(arm_turn_watchdog(&ctx, "conv-wdt"));
        // Every terminal path in execute_and_finalize clears the timer;
        // simulating the normal-terminal clear here.
        ctx.scheduler.clear_wake_timeout(&ctx.slot_id);
    }

    #[tokio::test(start_paused = true)]
    async fn watchdog_times_out_on_silence_and_recovers_slot() {
        let (event_tx, _rx) = broadcast::channel(16);
        let session = start_session_with_port(Arc::new(StreamingTurnPort { event_tx })).await;
        let ctx = loop_context(&session);
        let scheduler = ctx.scheduler.clone();

        assert!(arm_turn_watchdog(&ctx, "conv-wdt"));
        // Let the spawned watchdog task reach its sleep before advancing the
        // paused clock (same discipline as scheduler::tests).
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        // Silence: advancing paused time past WAKE_TIMEOUT_MS fires the
        // handler, which recovers worker-1 (Error status, wake lock released)
        // and hands the lead's slot id back for the wake.
        tokio::time::advance(Duration::from_millis(crate::scheduler::WAKE_TIMEOUT_MS + 1_000)).await;
        // Let the fired handler run to completion.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }

        assert_eq!(scheduler.get_status("worker-1").await.unwrap(), TeammateStatus::Error);
    }
}
