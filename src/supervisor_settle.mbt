priv enum SettleEvent { Terminal; Deadline }

fn[X] supervisor_unresolved(tasks : ArrayView[SupervisedTask[X]]) -> Array[SupervisedTask[X]] {
  let u = []
  for t in tasks { if t.status is (Running | Cancelling) { u.push(t) } }
  u
}

pub async fn[X] Supervisor::cancel_and_wait(
  _self : Supervisor[X], tasks~ : ArrayView[SupervisedTask[X]], timeout_ms~ : Int32
) -> SettleOutcome {
  for t in tasks { t.cancel() }
  let unresolved = supervisor_unresolved(tasks)
  if unresolved.is_empty() { return Settled }
  let deadline = @async.now() + timeout_ms.to_int64()
  if @async.now() >= deadline { return DeadlineExceeded(unresolved.map(t => t.snapshot())) }
  let outcome : Ref[SettleOutcome] = Ref(Settled)
  @async.with_task_group(group => {
    let events : @aqueue.Queue[SettleEvent] = @aqueue.Queue(kind=@aqueue.Unbounded)
    for target in unresolved {
      group.spawn_bg(no_wait=true, allow_failure=true, () => {
        let _ : Result[X, Error] = Ok(target.task.unwrap().wait()) catch { e => Err(e) }
        let _ = events.try_put(Terminal)
      })
    }
    let rem = (deadline - @async.now()).to_int()
    group.spawn_bg(no_wait=true, allow_failure=true, () => { @async.sleep(rem); let _ = events.try_put(Deadline) })
    let mut settled = 0
    while true {
      match events.get() {
        Terminal => { settled += 1; if settled == unresolved.length() { break } }
        Deadline => {
          let cur = supervisor_unresolved(tasks)
          if !cur.is_empty() { outcome.val = DeadlineExceeded(cur.map(t => t.snapshot())) }
          break
        }
      }
    }
  })
  outcome.val
}

pub async fn[X] Supervisor::shutdown(self : Supervisor[X], timeout_ms~ : Int32) -> SettleOutcome {
  if self.state.lifecycle is Open { self.state.lifecycle = Closing }
  let selected = self.state.live.copy()
  let outcome = self.cancel_and_wait(tasks=selected.clamped_view(), timeout_ms~)
  if self.state.lifecycle is Closing { self.state.lifecycle = Closed }
  outcome
}
