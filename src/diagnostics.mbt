#derive(Debug)
pub(all) enum Lifecycle { Running; Closing; Stopped(StopReason) }
pub extend Lifecycle with @moonbitlang/core/debug.Debug::{to_repr}

#derive(Debug)
pub(all) struct Snapshot {
  lifecycle : Lifecycle; accepted : Int64; processed : Int64
  rejected_full : Int64; rejected_closed : Int64; abandoned : Int64; outstanding : Int64
}
pub extend Snapshot with @moonbitlang/core/debug.Debug::{to_repr}

priv struct Diag {
  mut lifecycle : Lifecycle; mut accepted : Int64; mut processed : Int64
  mut rejected_full : Int64; mut rejected_closed : Int64; mut abandoned : Int64
}

fn Diag::fresh() -> Diag {
  { lifecycle: Running, accepted: 0L, processed: 0L, rejected_full: 0L, rejected_closed: 0L, abandoned: 0L }
}

#inline
fn Diag::add_abandoned(self : Diag, count : Int32) -> Unit {
  if count > 0 { self.abandoned += count.to_int64() }
}

fn lifecycle_rank(lifecycle : Lifecycle) -> Int32 {
  match lifecycle { Running => 0; Closing => 1; Stopped(_) => 2 }
}

fn Diag::transition(self : Diag, next : Lifecycle) -> Unit {
  if lifecycle_rank(next) > lifecycle_rank(self.lifecycle) { self.lifecycle = next }
}

pub fn[Cmd, Query, Reply] Fuwaroid::snapshot(self : Fuwaroid[Cmd, Query, Reply]) -> Snapshot {
  let d = self.stop.diag
  {
    lifecycle: d.lifecycle, accepted: d.accepted, processed: d.processed,
    rejected_full: d.rejected_full, rejected_closed: d.rejected_closed, abandoned: d.abandoned,
    outstanding: d.accepted - d.processed - d.abandoned,
  }
}
