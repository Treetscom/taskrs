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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Task;

    struct DummyTask;

    #[allow(clippy::unused_async_trait_impl)]
    impl Task for DummyTask {
        const TASK_NAME: &'static str = "test.dummy";
        type Payload = u32;
        type Output = ();
        type Context = ();
        type Error = std::io::Error;

        async fn handle(
            _ctx: Self::Context,
            _data: Self::Payload,
        ) -> Result<Self::Output, Self::Error> {
            Ok(())
        }
    }

    #[test]
    fn new_accepts_all_valid_triggers() {
        let at = chrono::Utc::now();
        for trigger in [
            Trigger::Cron("0 * * * * *".to_owned()),
            Trigger::Cron("*/5 * * * * *".to_owned()),
            Trigger::Interval(chrono::Duration::seconds(1)),
            Trigger::Interval(chrono::Duration::seconds(60)),
            Trigger::At(at),
        ] {
            let task = ScheduledTask::new::<DummyTask>(trigger.clone(), 7).unwrap();
            assert_eq!(task.task_name, "test.dummy");
            assert_eq!(task.trigger, trigger);
            assert_eq!(task.payload, serde_json::json!(7));
            assert_ne!(task.schedule_id, Uuid::nil());
        }
    }

    #[test]
    fn new_rejects_invalid_cron() {
        let err =
            ScheduledTask::new::<DummyTask>(Trigger::Cron("not a cron".to_owned()), 7).unwrap_err();
        assert!(matches!(err, TaskrsError::InvalidSchedule(_)), "{err}");
        assert!(err.to_string().contains("not a cron"), "{err}");

        // Five-field (classic) cron is rejected: the parser wants six.
        let err =
            ScheduledTask::new::<DummyTask>(Trigger::Cron("* * * * *".to_owned()), 7).unwrap_err();
        assert!(matches!(err, TaskrsError::InvalidSchedule(_)), "{err}");
    }

    #[test]
    fn new_rejects_sub_second_and_negative_intervals() {
        for interval in [
            chrono::Duration::zero(),
            chrono::Duration::milliseconds(999),
            chrono::Duration::seconds(-5),
        ] {
            let err = ScheduledTask::new::<DummyTask>(Trigger::Interval(interval), 7).unwrap_err();
            assert!(matches!(err, TaskrsError::InvalidSchedule(_)), "{err}");
            assert!(err.to_string().contains("at least 1 second"), "{err}");
        }
    }

    #[test]
    fn with_id_keeps_the_caller_chosen_id() {
        let id = Uuid::new_v4();
        let task = ScheduledTask::with_id::<DummyTask>(
            id,
            Trigger::Interval(chrono::Duration::seconds(30)),
            3,
        )
        .unwrap();
        assert_eq!(task.schedule_id, id);
        assert_eq!(task.payload, serde_json::json!(3));
    }

    #[test]
    fn with_id_still_validates_the_trigger() {
        let err = ScheduledTask::with_id::<DummyTask>(
            Uuid::new_v4(),
            Trigger::Interval(chrono::Duration::zero()),
            3,
        )
        .unwrap_err();
        assert!(matches!(err, TaskrsError::InvalidSchedule(_)));
    }

    #[test]
    fn serde_round_trip_for_each_trigger_kind() {
        let triggers = [
            Trigger::Cron("0 * * * * *".to_owned()),
            Trigger::Interval(chrono::Duration::seconds(90)),
            Trigger::At(DateTime::from_timestamp(1_700_000_000, 0).unwrap()),
        ];
        for trigger in triggers {
            let task = ScheduledTask::new::<DummyTask>(trigger, 7).unwrap();
            let decoded: ScheduledTask =
                serde_json::from_str(&serde_json::to_string(&task).unwrap()).unwrap();
            assert_eq!(decoded, task);
        }
    }

    #[test]
    fn equality_distinguishes_triggers_and_payloads() {
        let a =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 1)
                .unwrap();
        let b =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 2)
                .unwrap();
        assert_ne!(a, b);
        let mut same = a.clone();
        same.schedule_id = Uuid::new_v4();
        assert_ne!(a, same);
    }
}
