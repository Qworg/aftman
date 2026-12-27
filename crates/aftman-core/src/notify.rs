//! Surface notifications for run events that a person needs to know about.
//!
//! A daemon runtime emits an [`RunNotification`] at the points a surface may want to
//! signal: an escalation raised, and a run reaching a terminal status. The concrete
//! notifier is injected by the composition root, so `aftman-core` and `aftman-daemon`
//! know nothing about any particular surface (docs/07-surfaces.md §5).

use crate::ids::RunId;
use crate::job::FactoryStatus;
use crate::run::EscalationKind;

/// One event a surface notifier may present to a person. Text is already bounded by
/// the runtime; a notifier is responsible for any further sanitising its surface needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunNotification {
    Escalation {
        run_id: RunId,
        kind: EscalationKind,
        title: String,
        body: String,
    },
    Terminal {
        run_id: RunId,
        status: FactoryStatus,
    },
}

/// A surface that presents run notifications. Called synchronously and must not block:
/// implementations spawn or enqueue their own work.
pub trait RunNotifier: Send + Sync {
    fn notify(&self, event: RunNotification);
}
