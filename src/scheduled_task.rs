use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Task, TaskrsError, TaskrsResult};

/// When a [`ScheduledTask`] should fire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Trigger {
    /// Six-field cron expression (sec min hour dom month dow),
    /// e.g. `"0 * * * * *"`.
    Cron(String),
    /// Fire every `interval` (at least one second).
    Interval(chrono::Duration),
    /// Fire once at `time` (and on every tick until sent).
    At(DateTime<Utc>),
}

/// A task definition plus the rule for when to send it.
///
/// The payload is serialized at construction time, so dispatch is
/// type-erased: sources only need the task name and JSON payload.
/// `schedule_id` is stable across sends of the same schedule and is
/// used for last-run tracking.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduledTask {
    pub schedule_id: Uuid,
    pub task_name: String,
    pub trigger: Trigger,
    pub payload: serde_json::Value,
}

impl ScheduledTask {
    /// Build a schedule for task `T` from a typed payload. Validates
    /// the trigger (cron must parse, interval must be ≥ 1s).
    pub fn new<T: Task>(trigger: Trigger, payload: T::Payload) -> TaskrsResult<Self> {
        validate_trigger(&trigger)?;
        Ok(Self {
            schedule_id: Uuid::new_v4(),
            task_name: T::TASK_NAME.to_owned(),
            trigger,
            payload: serde_json::to_value(payload)?,
        })
    }

    /// Build a schedule with a caller-chosen `schedule_id`.
    pub fn with_id<T: Task>(
        schedule_id: Uuid,
        trigger: Trigger,
        payload: T::Payload,
    ) -> TaskrsResult<Self> {
        let mut task = Self::new::<T>(trigger, payload)?;
        task.schedule_id = schedule_id;
        Ok(task)
    }
}

fn validate_trigger(trigger: &Trigger) -> TaskrsResult<()> {
    match trigger {
        Trigger::Cron(expr) => {
            let _ = cron::Schedule::from_str(expr).map_err(|e| {
                TaskrsError::InvalidSchedule(format!("invalid cron expression `{expr}`: {e}"))
            })?;
        }
        Trigger::Interval(interval) => {
            if *interval < chrono::Duration::seconds(1) {
                return Err(TaskrsError::InvalidSchedule(
                    "interval must be at least 1 second".to_owned(),
                ));
            }
        }
        Trigger::At(_) => {}
    }
    Ok(())
}
