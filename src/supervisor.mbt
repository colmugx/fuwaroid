pub struct Supervisor[X] {
  priv spawn_task : (async () -> X) -> @async.Task[X]
  priv state : SupervisorState[X]
}

priv struct SupervisorState[X] {
  mut next_id : Int32; mut lifecycle : SupervisorLifecycle; live : Array[SupervisedTask[X]]
}

pub struct SupervisedTask[X] {
  priv id : Int32; priv label : String; priv mut status : SupervisedTaskStatus
  priv mut error_text : String?; priv mut task : @async.Task[X]?
}

pub fn[X] Supervisor::Supervisor(group~ : @async.TaskGroup) -> Supervisor[X] {
  { spawn_task: fn(w) { group.spawn(no_wait=true, w) }, state: { next_id: 1, lifecycle: Open, live: [] } }
}

fn[X] supervisor_record_terminal(
  state : SupervisorState[X], task : SupervisedTask[X], status : SupervisedTaskStatus, text? : String
) -> Unit {
  if supervisor_status_transition(task.status, status) {
    task.status = status
    task.error_text = text
    for i in 0..<state.live.length() {
      if state.live[i].id == task.id { let _ = state.live.remove(i); break }
    }
  }
}

async fn[X] supervised_run(state : SupervisorState[X], task : SupervisedTask[X], f : async () -> X) -> X {
  match (Ok(@async.handle_cancellation(f)) catch { e => Err(e) }) {
    Ok(Some(v)) => { supervisor_record_terminal(state, task, Completed); v }
    Ok(None) => { supervisor_record_terminal(state, task, Cancelled); @async.pause(); abort("unreachable") }
    Err(e) => { supervisor_record_terminal(state, task, Failed, text=e.to_string()); raise e }
  }
}

pub fn[X] Supervisor::spawn(
  self : Supervisor[X], f : async () -> X, label~ : String = ""
) -> Result[SupervisedTask[X], SpawnRefusal] {
  guard self.state.lifecycle is Open else { return Err(SupervisorClosed) }
  let id = self.state.next_id
  self.state.next_id = id + 1
  let h : SupervisedTask[X] = { id, label, status: Running, error_text: None, task: None }
  self.state.live.push(h)
  h.task = Some((self.spawn_task)(() => supervised_run(self.state, h, f)))
  Ok(h)
}

pub fn[X] SupervisedTask::cancel(self : SupervisedTask[X]) -> Unit {
  if self.status is (Running | Cancelling) {
    self.status = Cancelling
    self.task.unwrap().cancel()
  }
}

pub async fn[X] SupervisedTask::wait(self : SupervisedTask[X]) -> X { self.task.unwrap().wait() }

pub fn[X] SupervisedTask::snapshot(self : SupervisedTask[X]) -> SupervisedTaskSnapshot {
  { id: self.id, label: self.label, status: self.status, error_text: self.error_text }
}

pub fn[X] Supervisor::snapshot(self : Supervisor[X]) -> SupervisorSnapshot {
  { lifecycle: self.state.lifecycle, tasks: self.state.live.map(t => t.snapshot()) }
}
