///|
pub(all) enum OneShotState {
  Unresolved
  Resolved(Int32)
  Failed(Int32)
}

///|
pub(all) enum EnqueueOutcome {
  Accepted
  RejectedFull
  RejectedClosed
}

///|
pub(all) enum ActorLifecycle {
  Running
  StoppedNormal
  StoppedFailed
  StoppedClosed
}

///|
pub(all) struct DiagState {
  accepted : Int32
  rejected_full : Int32
  rejected_closed : Int32
  processed : Int32
  error_count : Int32
}

///|
pub(all) struct EnqueueTransition {
  state : DiagState
  outcome : EnqueueOutcome
}

///|
pub(all) struct RestartWindow {
  restarts : Int32
  exhausted : Bool
}

///|
/// Invariant I1: OneShot write-once monotonicity and terminal absorption.
pub fn oneshot_resolve(
  state : OneShotState,
  payload : Int32,
) -> OneShotState where {
  proof_ensure: result => !is_unresolved(result) && oneshot_preserved(state, result),
} {
  match state {
    Unresolved => Resolved(payload)
    Resolved(v) => Resolved(v)
    Failed(e) => Failed(e)
  }
}

///|
pub fn oneshot_fail(
  state : OneShotState,
  err : Int32,
) -> OneShotState where {
  proof_ensure: result => !is_unresolved(result) && oneshot_preserved(state, result),
} {
  match state {
    Unresolved => Failed(err)
    Resolved(v) => Resolved(v)
    Failed(e) => Failed(e)
  }
}

///|
/// Invariant I2 & I3: Diagnostics counter conservation and closed-mailbox rejection.
pub fn transition_enqueue(
  d : DiagState,
  lifecycle : ActorLifecycle,
  queue_has_space : Bool,
) -> EnqueueTransition where {
  proof_require: diag_inv(d) &&
  d.accepted < 1_000_000_000 &&
  d.rejected_full < 1_000_000_000 &&
  d.rejected_closed < 1_000_000_000,
  proof_ensure: result => {
    diag_inv(result.state) &&
    diag_le(d, result.state) &&
    total_enqueue_attempts(result.state) == total_enqueue_attempts(d) + 1 &&
    (!is_terminal_lifecycle(lifecycle) || result.state.rejected_closed == d.rejected_closed + 1)
  },
} {
  let running = match lifecycle {
    Running => true
    _ => false
  }
  if !running {
    {
      state: {
        accepted: d.accepted,
        rejected_full: d.rejected_full,
        rejected_closed: d.rejected_closed + 1,
        processed: d.processed,
        error_count: d.error_count,
      },
      outcome: RejectedClosed,
    }
  } else if queue_has_space {
    {
      state: {
        accepted: d.accepted + 1,
        rejected_full: d.rejected_full,
        rejected_closed: d.rejected_closed,
        processed: d.processed,
        error_count: d.error_count,
      },
      outcome: Accepted,
    }
  } else {
    {
      state: {
        accepted: d.accepted,
        rejected_full: d.rejected_full + 1,
        rejected_closed: d.rejected_closed,
        processed: d.processed,
        error_count: d.error_count,
      },
      outcome: RejectedFull,
    }
  }
}

///|
pub fn transition_process_step(
  d : DiagState,
  handler_failed : Bool,
) -> DiagState where {
  proof_require: diag_inv(d) && d.processed < d.accepted,
  proof_ensure: result => {
    diag_inv(result) &&
    diag_le(d, result) &&
    result.processed == d.processed + 1 &&
    result.error_count == (if handler_failed { d.error_count + 1 } else { d.error_count })
  },
} {
  let next_err = if handler_failed { d.error_count + 1 } else { d.error_count }
  {
    accepted: d.accepted,
    rejected_full: d.rejected_full,
    rejected_closed: d.rejected_closed,
    processed: d.processed + 1,
    error_count: next_err,
  }
}

///|
/// Invariant I3: Actor lifecycle irreversibility (once terminal, never returns to Running).
pub fn transition_lifecycle(
  curr : ActorLifecycle,
  next_stop : ActorLifecycle,
) -> ActorLifecycle where {
  proof_ensure: result => {
    (!is_terminal_lifecycle(curr) || same_lifecycle(result, curr)) &&
    (!is_terminal_lifecycle(next_stop) || is_terminal_lifecycle(result))
  },
} {
  match curr {
    Running => next_stop
    StoppedNormal => StoppedNormal
    StoppedFailed => StoppedFailed
    StoppedClosed => StoppedClosed
  }
}

///|
/// Invariant I4: Batch fairness slice normalization and bounded drain step.
pub fn normalize_max_batch(raw : Int32) -> Int32 where {
  proof_ensure: result => result >= 1 && (raw < 1 || result == raw),
} {
  if raw <= 0 {
    1
  } else {
    raw
  }
}

///|
pub fn compute_slice_drain(
  max_batch : Int32,
  available : Int32,
) -> Int32 where {
  proof_require: max_batch >= 1 && available >= 0,
  proof_ensure: result => {
    batch_slice_bounds(max_batch, result) &&
    result <= available &&
    (available == 0 || result >= 1)
  },
} {
  if available <= max_batch {
    available
  } else {
    max_batch
  }
}

///|
/// Invariant I5: Supervisor tumbling restart window budget & reverse settle order.
pub fn step_restart_window(
  w : RestartWindow,
  max_restarts : Int32,
  window_expired : Bool,
) -> RestartWindow where {
  proof_require: window_state_inv(w, max_restarts) && !w.exhausted && w.restarts <= max_restarts,
  proof_ensure: result => {
    window_state_inv(result, max_restarts) &&
    result.exhausted == (result.restarts > max_restarts) &&
    (!window_expired || result.restarts == 1)
  },
} {
  let next_count = if window_expired { 1 } else { w.restarts + 1 }
  { restarts: next_count, exhausted: next_count > max_restarts }
}

///|
pub fn reverse_settle_index(
  count : Int32,
  start_order_idx : Int32,
) -> Int32 where {
  proof_require: count > 0 && 0 <= start_order_idx && start_order_idx < count,
  proof_ensure: result => {
    0 <= result &&
    result < count &&
    count - 1 - result == start_order_idx
  },
} {
  count - 1 - start_order_idx
}
