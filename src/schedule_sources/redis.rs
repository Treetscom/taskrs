use std::collections::HashSet;

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use redis::AsyncCommands;
use uuid::Uuid;

use crate::{ScheduleSource, ScheduledTask, TaskrsResult, Trigger};

/// Redis-backed [`ScheduleSource`] using index lists, mirroring
/// taskiq's `ListRedisScheduleSource`.
///
/// Schedules are stored as JSON under `{prefix}:data:{schedule_id}`,
/// and each schedule id is pushed onto the list for its trigger kind:
///
/// * `{prefix}:cron` — all cron schedules,
/// * `{prefix}:interval` — all interval schedules,
/// * `{prefix}:time:{YYYY-MM-DDTHH:MM}` (UTC) — one-shot schedules
///   for that minute.
///
/// `get_schedules` therefore only reads the cron and interval lists
/// plus the current minute's time list (batched `MGET` for the
/// payloads), instead of scanning every stored schedule. Past
/// one-shot schedules are still picked up by `SCAN`-ing the time
/// keys, so a schedule added in the past is not lost if no refresh
/// happened in its minute; `post_send` deletes one-shot schedules
/// once they fire. Connections are checked out from a `bb8` pool.
#[derive(Clone)]
pub struct ListRedisScheduleSource {
    pool: bb8::Pool<redis::Client>,
    prefix: String,
    buffer_size: usize,
    skip_past_schedules: bool,
}

impl ListRedisScheduleSource {
    /// Build a connection pool for the given Redis URL.
    /// Connections are opened lazily on first checkout.
    pub async fn new(url: impl redis::IntoConnectionInfo) -> TaskrsResult<Self> {
        Ok(Self {
            pool: bb8::Pool::builder()
                .build(redis::Client::open(url)?)
                .await?,
            prefix: "taskrs:schedule".to_owned(),
            buffer_size: 50,
            skip_past_schedules: false,
        })
    }

    /// Override the key prefix (default `"taskrs:schedule"`).
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// Override how many schedule payloads are fetched per `MGET`
    /// (default 50).
    #[must_use]
    pub fn with_buffer_size(mut self, buffer_size: usize) -> Self {
        self.buffer_size = buffer_size.max(1);
        self
    }

    /// Skip one-shot schedules whose time is already past instead of
    /// returning them on every refresh (default: return them).
    #[must_use]
    pub const fn with_skip_past_schedules(mut self, skip: bool) -> Self {
        self.skip_past_schedules = skip;
        self
    }

    fn data_key(&self, schedule_id: Uuid) -> String {
        format!("{}:data:{schedule_id}", self.prefix)
    }

    fn cron_key(&self) -> String {
        format!("{}:cron", self.prefix)
    }

    fn interval_key(&self) -> String {
        format!("{}:interval", self.prefix)
    }

    fn time_key(&self, time: DateTime<Utc>) -> String {
        format!("{}:time:{}", self.prefix, time.format("%Y-%m-%dT%H:%M"))
    }

    /// The index list a schedule of this trigger kind lives in.
    fn index_key(&self, trigger: &Trigger) -> String {
        match trigger {
            Trigger::Cron(_) => self.cron_key(),
            Trigger::Interval(_) => self.interval_key(),
            Trigger::At(at) => self.time_key(*at),
        }
    }

    /// Parse the minute encoded in a `{prefix}:time:*` key.
    fn parse_time_key(&self, key: &str) -> Option<DateTime<Utc>> {
        let pattern = format!("{}:time:", self.prefix);
        let raw = key.strip_prefix(&pattern)?;
        let naive = NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M").ok()?;
        Utc.from_local_datetime(&naive).single()
    }

    /// Ids of all one-shot schedules due in the past: `SCAN` the time
    /// keys and read the lists whose minute is already over. The
    /// current minute is handled by the caller.
    async fn past_time_ids(
        &self,
        conn: &mut bb8::PooledConnection<'_, redis::Client>,
    ) -> TaskrsResult<Vec<String>> {
        let now = Utc::now();
        let minute_before = Utc
            .timestamp_opt(now.timestamp().div_euclid(60) * 60 - 60, 0)
            .single()
            .expect("minute truncation cannot fail");
        let pattern = format!("{}:time:*", self.prefix);
        let mut past_keys = Vec::new();
        let mut cursor: u64 = 0;
        loop {
            let conn: &mut redis::aio::MultiplexedConnection = &mut *conn;
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .query_async(conn)
                .await?;
            for key in keys {
                if let Some(key_time) = self.parse_time_key(&key) {
                    if key_time <= minute_before {
                        past_keys.push(key);
                    }
                } else {
                    tracing::debug!(key = %key, "failed to parse time key");
                }
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        let mut ids = Vec::new();
        for key in past_keys {
            let batch: Vec<String> = conn.lrange(&key, 0, -1).await?;
            ids.extend(batch);
        }
        Ok(ids)
    }
}

impl ScheduleSource for ListRedisScheduleSource {
    fn get_schedules(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = TaskrsResult<Vec<ScheduledTask>>> + Send + '_>,
    > {
        let this = self;
        Box::pin(async move {
            let mut conn = this.pool.get().await?;
            let mut ids: Vec<String> = Vec::new();
            let batch: Vec<String> = conn.lrange(this.cron_key(), 0, -1).await?;
            ids.extend(batch);
            let batch: Vec<String> = conn.lrange(this.interval_key(), 0, -1).await?;
            ids.extend(batch);
            if !this.skip_past_schedules {
                ids.extend(this.past_time_ids(&mut conn).await?);
            }
            let batch: Vec<String> = conn.lrange(this.time_key(Utc::now()), 0, -1).await?;
            ids.extend(batch);

            // A schedule id should appear once; drop duplicates from
            // stale or repeated index entries, keeping first sight.
            let mut seen: HashSet<Uuid> = HashSet::new();
            let mut parsed: Vec<Uuid> = Vec::with_capacity(ids.len());
            for id in ids {
                match Uuid::parse_str(&id) {
                    Ok(uuid) if seen.insert(uuid) => parsed.push(uuid),
                    Ok(_) => {}
                    Err(_) => {
                        tracing::warn!(schedule_id = %id, "skipping index entry with invalid schedule id");
                    }
                }
            }

            let mut schedules = Vec::with_capacity(parsed.len());
            for chunk in parsed.chunks(this.buffer_size) {
                let keys: Vec<String> = chunk.iter().map(|id| this.data_key(*id)).collect();
                let raw: Vec<Option<String>> = conn.mget(keys).await?;
                for (id, json) in chunk.iter().zip(raw) {
                    let Some(json) = json else {
                        // Deleted between the index read and the fetch.
                        continue;
                    };
                    match serde_json::from_str::<ScheduledTask>(&json) {
                        Ok(schedule) => schedules.push(schedule),
                        Err(e) => {
                            tracing::warn!(schedule_id = %id, error = %e, "skipping corrupt schedule");
                        }
                    }
                }
            }
            Ok(schedules)
        })
    }

    fn add_schedule(
        &self,
        schedule: ScheduledTask,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        Box::pin(async move {
            let mut conn = this.pool.get().await?;
            // Re-adding an id replaces the stored schedule, so drop
            // any previous index entry first.
            let existing: Option<String> = conn.get(this.data_key(schedule.schedule_id)).await?;
            if let Some(existing) = existing
                && let Ok(existing) = serde_json::from_str::<ScheduledTask>(&existing)
            {
                let _: usize = conn
                    .lrem(
                        this.index_key(&existing.trigger),
                        0,
                        schedule.schedule_id.to_string(),
                    )
                    .await?;
            }
            let _: () = conn
                .set(
                    this.data_key(schedule.schedule_id),
                    serde_json::to_string(&schedule)?,
                )
                .await?;
            let _: usize = conn
                .rpush(
                    this.index_key(&schedule.trigger),
                    schedule.schedule_id.to_string(),
                )
                .await?;
            Ok(())
        })
    }

    fn delete_schedule(
        &self,
        schedule_id: Uuid,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        Box::pin(async move {
            let mut conn = this.pool.get().await?;
            let raw: Option<String> = conn.get_del(this.data_key(schedule_id)).await?;
            let Some(raw) = raw else {
                return Ok(());
            };
            match serde_json::from_str::<ScheduledTask>(&raw) {
                Ok(schedule) => {
                    let _: usize = conn
                        .lrem(
                            this.index_key(&schedule.trigger),
                            0,
                            schedule_id.to_string(),
                        )
                        .await?;
                }
                Err(e) => {
                    tracing::warn!(schedule_id = %schedule_id, error = %e, "stored schedule is corrupt");
                }
            }
            Ok(())
        })
    }

    fn post_send(
        &self,
        task: &ScheduledTask,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TaskrsResult<()>> + Send + '_>> {
        let this = self;
        let schedule_id = task.schedule_id;
        let is_at = matches!(task.trigger, Trigger::At(_));
        Box::pin(async move {
            if is_at {
                this.delete_schedule(schedule_id).await
            } else {
                Ok(())
            }
        })
    }
}

/// Backwards-compatible name for [`ListRedisScheduleSource`].
pub type RedisScheduleSource = ListRedisScheduleSource;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Task, Trigger};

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

    async fn source() -> ListRedisScheduleSource {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        ListRedisScheduleSource::new(url)
            .await
            .unwrap()
            .with_prefix(format!("taskrs:test:{}", Uuid::new_v4()))
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn cron_schedule_round_trip() {
        let source = source().await;
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Cron("0 * * * * *".to_owned()), 7).unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );

        source.delete_schedule(schedule.schedule_id).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn interval_schedule_round_trip() {
        let source = source().await;
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
                .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );

        source.delete_schedule(schedule.schedule_id).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn future_at_schedule_hidden_until_its_minute() {
        let source = source().await;
        let schedule = ScheduledTask::new::<DummyTask>(
            Trigger::At(Utc::now() + chrono::Duration::hours(1)),
            7,
        )
        .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());

        source.delete_schedule(schedule.schedule_id).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn past_at_schedule_returned_until_post_send() {
        let source = source().await;
        let schedule = ScheduledTask::new::<DummyTask>(
            Trigger::At(Utc::now() - chrono::Duration::minutes(2)),
            7,
        )
        .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );

        source.post_send(&schedule).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn skip_past_schedules_hides_past_at() {
        let source = source().await.with_skip_past_schedules(true);
        let schedule = ScheduledTask::new::<DummyTask>(
            Trigger::At(Utc::now() - chrono::Duration::minutes(2)),
            7,
        )
        .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());

        source.delete_schedule(schedule.schedule_id).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn re_adding_replaces_instead_of_duplicating() {
        let source = source().await;
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
                .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );

        source.delete_schedule(schedule.schedule_id).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    async fn raw_connection() -> redis::aio::MultiplexedConnection {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        redis::Client::open(url)
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap()
    }

    /// The prefix `source()` chose, read back from a stored key set
    /// through the public API: re-add with the same id is a no-op
    /// probe, so instead derive it from the source under test by
    /// writing through it and scanning. Simpler callers pass the
    /// prefix explicitly via `source_with_prefix`.
    async fn source_with_prefix(prefix: String) -> ListRedisScheduleSource {
        let url =
            std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        ListRedisScheduleSource::new(url)
            .await
            .unwrap()
            .with_prefix(prefix)
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn deleting_a_missing_schedule_is_a_noop() {
        let source = source().await;
        source.delete_schedule(Uuid::new_v4()).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn post_send_keeps_recurring_schedules() {
        let source = source().await;
        let mut expected = Vec::new();
        for trigger in [
            Trigger::Cron("0 * * * * *".to_owned()),
            Trigger::Interval(chrono::Duration::seconds(60)),
        ] {
            let schedule = ScheduledTask::new::<DummyTask>(trigger, 7).unwrap();
            source.add_schedule(schedule.clone()).await.unwrap();
            source.post_send(&schedule).await.unwrap();
            expected.push(schedule);
            assert_eq!(source.get_schedules().await.unwrap(), expected);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn get_schedules_skips_invalid_missing_and_corrupt_entries() {
        let prefix = format!("taskrs:test:{}", Uuid::new_v4());
        let source = source_with_prefix(prefix.clone()).await;
        let good =
            ScheduledTask::new::<DummyTask>(Trigger::Cron("0 * * * * *".to_owned()), 7).unwrap();
        source.add_schedule(good.clone()).await.unwrap();

        let mut raw = raw_connection().await;
        // Index entry that is not a UUID.
        let _: usize =
            redis::AsyncCommands::rpush(&mut raw, format!("{prefix}:cron"), "not-a-uuid")
                .await
                .unwrap();
        // Index entry for an id with no stored payload.
        let _: usize = redis::AsyncCommands::rpush(
            &mut raw,
            format!("{prefix}:cron"),
            Uuid::new_v4().to_string(),
        )
        .await
        .unwrap();
        // Stored payload that is not valid schedule JSON.
        let corrupt_id = Uuid::new_v4();
        let _: () =
            redis::AsyncCommands::set(&mut raw, format!("{prefix}:data:{corrupt_id}"), "{corrupt")
                .await
                .unwrap();
        let _: usize =
            redis::AsyncCommands::rpush(&mut raw, format!("{prefix}:cron"), corrupt_id.to_string())
                .await
                .unwrap();
        // Duplicate index entry for the good schedule.
        let _: usize = redis::AsyncCommands::rpush(
            &mut raw,
            format!("{prefix}:cron"),
            good.schedule_id.to_string(),
        )
        .await
        .unwrap();

        assert_eq!(source.get_schedules().await.unwrap(), vec![good]);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn get_schedules_ignores_unparseable_time_keys() {
        let prefix = format!("taskrs:test:{}", Uuid::new_v4());
        let source = source_with_prefix(prefix.clone()).await;
        let mut raw = raw_connection().await;
        let _: () = redis::AsyncCommands::set(&mut raw, format!("{prefix}:time:garbage"), "x")
            .await
            .unwrap();
        // Must not error or panic on the unparseable key.
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn deleting_a_corrupt_stored_schedule_succeeds() {
        let prefix = format!("taskrs:test:{}", Uuid::new_v4());
        let source = source_with_prefix(prefix.clone()).await;
        let id = Uuid::new_v4();
        let mut raw = raw_connection().await;
        let _: () = redis::AsyncCommands::set(&mut raw, format!("{prefix}:data:{id}"), "{corrupt")
            .await
            .unwrap();
        let _: usize =
            redis::AsyncCommands::rpush(&mut raw, format!("{prefix}:cron"), id.to_string())
                .await
                .unwrap();

        source.delete_schedule(id).await.unwrap();
        let remaining: Option<String> =
            redis::AsyncCommands::get(&mut raw, format!("{prefix}:data:{id}"))
                .await
                .unwrap();
        assert_eq!(remaining, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn re_adding_with_a_different_trigger_moves_the_index_entry() {
        let source = source().await;
        let id = uuid::Uuid::new_v4();
        let interval = ScheduledTask::with_id::<DummyTask>(
            id,
            Trigger::Interval(chrono::Duration::seconds(60)),
            1,
        )
        .unwrap();
        let cron =
            ScheduledTask::with_id::<DummyTask>(id, Trigger::Cron("0 * * * * *".to_owned()), 2)
                .unwrap();
        source.add_schedule(interval).await.unwrap();
        source.add_schedule(cron.clone()).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), vec![cron]);

        source.delete_schedule(id).await.unwrap();
        assert_eq!(source.get_schedules().await.unwrap(), Vec::new());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn at_schedule_in_the_current_minute_is_returned() {
        let source = source().await;
        let now = Utc::now();
        let at = Utc
            .timestamp_opt(now.timestamp().div_euclid(60) * 60, 0)
            .single()
            .unwrap();
        let schedule = ScheduledTask::new::<DummyTask>(Trigger::At(at), 7).unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );

        source.delete_schedule(schedule.schedule_id).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn buffer_size_zero_is_clamped_to_one() {
        let source = source().await.with_buffer_size(0);
        let schedule =
            ScheduledTask::new::<DummyTask>(Trigger::Interval(chrono::Duration::seconds(60)), 7)
                .unwrap();
        source.add_schedule(schedule.clone()).await.unwrap();
        assert_eq!(
            source.get_schedules().await.unwrap(),
            vec![schedule.clone()]
        );
        source.delete_schedule(schedule.schedule_id).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires a running Redis (REDIS_URL)"]
    async fn buffer_size_batches_payload_fetch() {
        let source = source().await.with_buffer_size(5);
        let mut schedules = Vec::new();
        for value in 0..12_u32 {
            let schedule =
                ScheduledTask::new::<DummyTask>(Trigger::Cron("0 * * * * *".to_owned()), value)
                    .unwrap();
            source.add_schedule(schedule.clone()).await.unwrap();
            schedules.push(schedule);
        }
        assert_eq!(source.get_schedules().await.unwrap(), schedules);
    }
}
