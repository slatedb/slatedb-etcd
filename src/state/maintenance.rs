use super::*;
use crate::maintenance::{Command, ALARMS, HASH};
use crate::mvcc::hash::{hash_append, hash_key, hash_main, hash_record, hash_record_key};
use crate::mvcc::KvError;
use crate::proto::etcdserverpb::*;
use prost::Message;
use serde_json::{json, Value};
use slatedb::compactor::{CompactionSpec, CompactionStatus, SourceId};
use tonic::Code;

fn alarm_text(alarm: &AlarmMember) -> String {
    let member = if alarm.member_id == 0 {
        String::new()
    } else {
        format!("memberID:{} ", alarm.member_id)
    };
    match AlarmType::try_from(alarm.alarm) {
        Ok(AlarmType::None) => member,
        Ok(kind) => format!("{member}alarm:{} ", kind.as_str_name()),
        Err(_) => format!("{member}alarm:{} ", alarm.alarm),
    }
}

impl StateMachine {
    pub fn logical_size(&self) -> u64 {
        self.logical_bytes.total()
    }

    /// Logical bytes by row kind.
    pub fn logical_usage(&self) -> crate::state::Usage {
        self.logical_bytes
    }

    pub async fn maintenance(
        &mut self,
        command: &Command,
        credentials: &crate::auth::Credentials,
        mut status: StatusResponse,
    ) -> Result<Outcome<Value>> {
        if let Err(error) = self.auth.admin(credentials) {
            return Ok(Outcome { result: Err(error) });
        }
        status.header = mvcc::header(self.revision);
        let result = match command {
            Command::Status => {
                let size = self.logical_size();
                status.db_size_in_use = size as i64;
                // The apply worker reads no store here. `PhysicalSize` raises this value later.
                status.db_size = size as i64;
                status.raft_applied_index = self.applied;
                status.errors = self.alarms.iter().map(alarm_text).collect();
                Ok(serde_json::to_value(status)?)
            }
            // The node runs these two outside the apply worker. See `HashView`.
            Command::Hash(revision) => self.hash_view().hash_kv(*revision).await,
            Command::HashAll => Ok(self.hash_view().hash_all().await?),
            // The shared database belongs to the leader writer. The node runs Defragment there.
            Command::Defragment => Err(KvError::new(
                Code::Unimplemented,
                "Defragment runs on the leader writer, not in apply",
            )),
            // gRPC Snapshot streams a backup through `Event::Snapshot`. This command keeps the
            // bounded in-memory image for Rust callers of the maintenance interface.
            Command::Snapshot => {
                let _timer = self.metrics.snapshot.start_timer();
                let bytes = self.snapshot_data().await?;
                if bytes.len() + 32 > 64 * 1024 * 1024 {
                    Err(KvError::new(
                        Code::ResourceExhausted,
                        "native snapshot exceeds 64 MiB",
                    ))
                } else {
                    Ok(json!({"header": mvcc::header(self.revision), "blob": bytes}))
                }
            }
            _ => Err(KvError::new(
                Code::InvalidArgument,
                "invalid local maintenance operation",
            )),
        };
        Ok(Outcome { result })
    }

    pub async fn apply_maintenance(
        &mut self,
        index: u64,
        command: &Command,
        credentials: &crate::auth::Credentials,
    ) -> Result<Outcome<Value>> {
        ensure!(
            index == self.applied + 1,
            "non-contiguous maintenance apply"
        );
        let mut batch = WriteBatch::new();
        let mut alarms = self.alarms.clone();
        let result = self.auth.admin(credentials).and_then(|()| match command {
            Command::Alarm(request) => {
                use alarm_request::AlarmAction;
                // etcd keys each alarm by its type and member. Get filters by type only, and
                // AlarmType NONE selects all types. Activate and Deactivate act on the exact
                // member and type; member ID 0 is a member ID like any other.
                let exact =
                    |a: &AlarmMember| a.member_id == request.member_id && a.alarm == request.alarm;
                let response: Vec<AlarmMember> = match AlarmAction::try_from(request.action) {
                    Ok(AlarmAction::Get) => alarms
                        .iter()
                        .filter(|a| request.alarm == 0 || a.alarm == request.alarm)
                        .cloned()
                        .collect(),
                    // etcd ignores an activation without an alarm type.
                    Ok(AlarmAction::Activate) if request.alarm == 0 => vec![],
                    Ok(AlarmAction::Activate) => match alarms.iter().find(|a| exact(a)) {
                        Some(existing) => vec![*existing],
                        None => {
                            let alarm = AlarmMember {
                                member_id: request.member_id,
                                alarm: request.alarm,
                            };
                            alarms.push(alarm);
                            vec![alarm]
                        }
                    },
                    Ok(AlarmAction::Deactivate) => match alarms.iter().position(exact) {
                        Some(index) => vec![alarms.remove(index)],
                        None => vec![],
                    },
                    Err(_) => {
                        return Err(KvError::new(Code::InvalidArgument, "invalid alarm request"))
                    }
                };
                Ok(json!({"header": mvcc::header(self.revision), "alarms": response}))
            }
            Command::Downgrade(request) => {
                downgrade(request)?;
                let mut minor = crate::ETCD_API_VERSION.to_owned();
                minor.truncate(minor.rfind('.').unwrap_or(minor.len()));
                Ok(json!({"header": mvcc::header(self.revision), "version": minor}))
            }
            _ => Err(KvError::new(
                Code::InvalidArgument,
                "invalid maintenance command",
            )),
        });
        batch.put(ALARMS, serde_json::to_vec(&alarms)?);
        self.mark_applied(&mut batch, index);
        self.write_batch(batch, index).await?;
        self.applied = index;
        self.alarms = alarms;
        Ok(Outcome { result })
    }

    /// Pin the applied state for a hash. The read must end within the pin limit, which starts
    /// now.
    pub(crate) fn hash_view(&self) -> HashView {
        let deadline = std::time::Instant::now() + self.shared.pin_max;
        HashView {
            metrics: self.metrics.clone(),
            state: self.pinned_state().until(Some(deadline)),
            revision: self.revision,
            compact_revision: self.compact_revision,
            compacting: self.compaction.is_some(),
        }
    }

    #[cfg(test)]
    pub(super) async fn hash_cache(&self) -> Result<Vec<Value>> {
        self.hash_view().hash_cache().await
    }

    #[cfg(test)]
    pub(super) async fn hash_kv(&self, revision: i64) -> std::result::Result<Value, KvError> {
        self.hash_view().hash_kv(revision).await
    }

    pub(crate) async fn manifest_size(admin: &slatedb::admin::Admin) -> Result<u64> {
        // A shared database has no manifest until its first leader opens the writer.
        let Some(manifest) = admin.read_manifest(None).await? else {
            return Ok(0);
        };
        Ok(manifest
            .all_sst_views()
            .map(|v| v.sst.estimate_size())
            .sum())
    }
}

/// The state of one applied boundary, for HashKV and Hash. A hash scans many rows, so it runs
/// on this view and not on the apply worker.
pub(crate) struct HashView {
    metrics: Arc<crate::metrics::StateMeters>,
    state: StateView,
    revision: i64,
    compact_revision: i64,
    /// A physical compaction pass is pending.
    compacting: bool,
}

impl HashView {
    /// The result of `command`, which is a hash.
    pub(crate) async fn read(&self, command: &Command) -> Result<Outcome<Value>> {
        let result = match command {
            Command::Hash(revision) => self.hash_kv(*revision).await,
            Command::HashAll => Ok(self.hash_all().await?),
            _ => anyhow::bail!("this maintenance command is not a hash"),
        };
        Ok(Outcome { result })
    }

    async fn hash_all(&self) -> Result<Value> {
        let _timer = self.metrics.hash.start_timer();
        let mut hash = 0;
        let mut rows = self.state.scan_under(b"etcd/", &Default::default()).await?;
        while let Some(row) = rows.next().await? {
            hash = crc32c::crc32c_append(hash, &row.key);
            hash = crc32c::crc32c_append(hash, &row.value);
        }
        Ok(json!({"header": mvcc::header(self.revision), "hash": hash}))
    }

    async fn hash_cache(&self) -> Result<Vec<Value>> {
        match self.state.get(b"etcd/hash-cache").await? {
            Some(bytes) => Ok(serde_json::from_slice(&bytes)?),
            None => Ok(vec![]),
        }
    }

    async fn hash_kv(&self, revision: i64) -> std::result::Result<Value, KvError> {
        let _timer = self.metrics.hash_rev.start_timer();
        if revision > 0 {
            for mut cached in self.hash_cache().await.map_err(KvError::storage)? {
                if cached["hash_revision"].as_i64() == Some(revision) {
                    cached["header"] = json!(mvcc::header(self.revision));
                    return Ok(cached);
                }
            }
        }
        let revision = if revision == 0 {
            self.revision
        } else {
            revision
        };
        if revision < self.compact_revision {
            return Err(KvError::new(
                Code::OutOfRange,
                "mvcc: required revision has been compacted",
            ));
        }
        if revision > self.revision {
            return Err(KvError::new(
                Code::OutOfRange,
                "mvcc: required revision is a future revision",
            ));
        }
        let compact = self.compact_revision;
        // A pending physical pass leaves rows that it removes later. Hash the rows that remain.
        let pending = self.compacting;
        let mut latest = std::collections::HashMap::new();
        let mut survivors = std::collections::HashMap::new();
        if compact >= 0 {
            let mut scan = hash_rows(&self.state, revision).await?;
            while let Some(row) = scan.next().await.map_err(KvError::storage)? {
                let user_key = hash_record_key(&row.value).map_err(KvError::storage)?;
                let main = hash_main(&row.key)?;
                if pending && main <= compact {
                    survivors.insert(user_key.clone(), row.key.clone());
                }
                if row.key.len() == HASH.len() + 18 {
                    latest.remove(&user_key);
                } else {
                    latest.insert(user_key, row.key[HASH.len()..].to_vec());
                }
            }
        }
        let keep = latest
            .into_values()
            .collect::<std::collections::HashSet<_>>();
        // The pass keeps the latest record at or below the boundary, except older tombstones.
        let survivors = survivors
            .into_values()
            .filter(|key| key.len() != HASH.len() + 18 || hash_main(key).ok() == Some(compact))
            .collect::<std::collections::HashSet<_>>();
        self.hash_retained(
            revision,
            |row| keep.contains(&row[HASH.len()..]),
            |row, main| !pending || main > compact || survivors.contains(row),
        )
        .await
    }

    pub(super) async fn hash_retained(
        &self,
        revision: i64,
        retained: impl Fn(&[u8]) -> bool,
        exists: impl Fn(&[u8], i64) -> bool,
    ) -> std::result::Result<Value, KvError> {
        let mut hash = crc32c::crc32c(b"key");
        // etcd includes obsolete records when the retention set is empty.
        let mut empty_hash = (self.compact_revision >= 0).then_some(hash);
        let mut rows = hash_rows(&self.state, revision).await?;
        while let Some(row) = rows.next().await.map_err(KvError::storage)? {
            // A short record key is corrupt data. It fails this request and keeps the member.
            let main = hash_main(&row.key)?;
            let key = &row.key[HASH.len()..];
            let tombstone = key.len() == 18;
            if !exists(&row.key, main) || (main == self.compact_revision && tombstone) {
                continue;
            }
            let recent = main > self.compact_revision;
            let kept = (!recent || empty_hash.is_some()) && retained(&row.key);
            if kept {
                empty_hash = None;
            }
            let append = |crc| -> std::result::Result<u32, KvError> {
                let crc = crc32c::crc32c_append(crc, key);
                Ok(hash_append(crc, &row.value).map_err(KvError::storage)?.0)
            };
            if recent || kept {
                hash = append(hash)?;
            }
            empty_hash = empty_hash.map(append).transpose()?;
        }
        let hash = empty_hash.unwrap_or(hash);
        Ok(json!({"header": mvcc::header(self.revision), "hash": hash,
            "compact_revision": self.compact_revision, "hash_revision": revision}))
    }
}

/// The wait of a Status for the shared manifest. After it, Status uses the last known size.
const SIZE_WAIT: Duration = Duration::from_millis(250);
/// The limit of one manifest read. A slow store still gives its size to the next Status.
const SIZE_READ: Duration = Duration::from_secs(5);

/// The size of the SSTs in the shared manifest, for the `db_size` of Status.
#[derive(Default)]
pub(crate) struct PhysicalSize {
    /// The size at the last complete read. Zero until then.
    last: std::sync::atomic::AtomicU64,
    /// One read runs at a time. SlateDB retries a manifest read until the store answers.
    reading: std::sync::Arc<tokio::sync::Mutex<()>>,
}

impl PhysicalSize {
    /// Raise `db_size` of a Status reply from the logical size to the size of the SSTs.
    pub(crate) async fn raise(
        self: &std::sync::Arc<Self>,
        admin: &std::sync::Arc<slatedb::admin::Admin>,
        status: &mut Value,
    ) {
        let physical = self.read(admin).await.min(i64::MAX as u64) as i64;
        if status["db_size"]
            .as_i64()
            .is_some_and(|size| size < physical)
        {
            status["db_size"] = json!(physical);
        }
    }

    async fn read(
        self: &std::sync::Arc<Self>,
        admin: &std::sync::Arc<slatedb::admin::Admin>,
    ) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;
        // A read that runs already also serves this call. The read goes on after the wait.
        if let Ok(reading) = self.reading.clone().try_lock_owned() {
            let (size, admin) = (self.clone(), admin.clone());
            tokio::spawn(async move {
                let _reading = reading;
                match tokio::time::timeout(SIZE_READ, StateMachine::manifest_size(&admin)).await {
                    Ok(Ok(read)) => size.last.store(read, Relaxed),
                    Ok(Err(error)) => tracing::warn!(%error, "cannot read the database size"),
                    Err(_) => {
                        tracing::warn!("the store did not answer the read of the database size")
                    }
                }
            });
        }
        let _ = tokio::time::timeout(SIZE_WAIT, self.reading.lock()).await;
        self.last.load(Relaxed)
    }
}

pub(crate) fn record_hash(
    revision: i64,
    events: &[crate::proto::mvccpb::Event],
    batch: &mut WriteBatch,
) {
    for (sub, event) in events.iter().enumerate() {
        let kv = event.kv.as_ref().unwrap();
        let deleted = event.r#type == 1;
        let value = if deleted {
            crate::proto::mvccpb::KeyValue {
                key: kv.key.clone(),
                ..Default::default()
            }
            .encode_to_vec()
        } else {
            hash_record(&kv.key, &kv.encode_to_vec())
        };
        batch.put_new(hash_key(revision, sub as i64, deleted), value);
    }
}

/// Scan the hash records through `revision`.
async fn hash_rows<R: StateRead>(
    db: &R,
    revision: i64,
) -> std::result::Result<R::Scan<'_>, KvError> {
    // The first key after the last record of `revision` ends the range.
    let mut end = hash_key(revision, i64::MAX, true);
    end.push(0);
    db.scan_range(HASH.to_vec()..end, &mvcc::maintenance_scan())
        .await
        .map_err(KvError::storage)
}

// Rebuild derived quota accounting by row kind when opening stored state.
pub(crate) async fn count_logical_usage(
    db: &impl StateRead,
    cache_blocks: bool,
) -> Result<crate::state::Usage> {
    let options = slatedb::config::ScanOptions {
        cache_blocks,
        ..Default::default()
    };
    let mut scan = db.scan_under(b"etcd/", &options).await?;
    let mut size = crate::state::Usage::default();
    while let Some(row) = scan.next().await? {
        size.add_row(&row.key, row.value.len())?;
    }
    Ok(size)
}

/// The wait of a Defragment for its compaction. A Defragment RPC waits up to 60 s, and the
/// publication of its checkpoint up to 20 s after this.
pub(crate) const COMPACT_WAIT: Duration = Duration::from_secs(30);

/// The error of a compaction that did not end in time. The job goes on, and a retry waits for it.
pub(crate) const DEFRAGMENT_TIMED_OUT: &str = "defragmentation timed out";

/// A compaction of every SST that a Defragment submitted.
pub(crate) struct Rewrite {
    job: slatedb::compactor::Compaction,
    /// SlateDB can reuse the destination run ID, so the input SST views identify the input.
    input: std::collections::HashSet<u128>,
}

/// The rewrite that no Defragment has seen end yet.
pub(crate) type LastRewrite = tokio::sync::Mutex<Option<Arc<Rewrite>>>;

/// Compact every L0 SST and sorted run into one sorted run, and poll for the end until `wait` has
/// passed. A store call in progress at the deadline still finishes first.
/// The compactor of the database writer runs the job. Defragment uses this.
/// Return the version of the manifest that shows compaction is complete.
///
/// After a timeout, the job stays in `last`. The next call waits for it and submits no new job, so
/// retries end even when the rewrite takes longer than `wait`.
///
/// `allowed` runs before each submission. A Defragment of a writer whose term ended must not add
/// a job record, because SlateDB checks no writer epoch at a submission.
pub(crate) async fn compact_all(
    admin: &slatedb::admin::Admin,
    allowed: &(dyn Fn() -> Result<()> + Send + Sync),
    last: &LastRewrite,
    wait: Duration,
) -> Result<u64> {
    let deadline = tokio::time::Instant::now() + wait;
    let manifest = || async { admin.read_manifest(None).await?.context("missing manifest") };
    loop {
        let mut pending = last.lock().await;
        let rewrite = match &*pending {
            Some(rewrite) => rewrite.clone(),
            None => {
                let manifest = manifest().await?;
                let mut sources: Vec<_> = manifest
                    .l0()
                    .iter()
                    .map(|v| SourceId::SstView(v.id))
                    .collect();
                sources.extend(
                    manifest
                        .compacted()
                        .iter()
                        .map(|r| SourceId::SortedRun(r.id)),
                );
                if sources.is_empty() {
                    return Ok(manifest.id());
                }
                let destination = manifest.compacted().iter().map(|r| r.id).min().unwrap_or(0);
                let input = manifest.all_sst_views().map(|view| view.id.0).collect();
                allowed()?;
                let job = admin
                    .submit_compaction(CompactionSpec::new(sources, destination))
                    .await?;
                pending.insert(Arc::new(Rewrite { job, input })).clone()
            }
        };
        drop(pending);
        let done = loop {
            ensure!(tokio::time::Instant::now() < deadline, DEFRAGMENT_TIMED_OUT);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let job = admin.read_compaction(rewrite.job.id(), None).await?;
            let status = job.map(|job| job.status());
            // SlateDB keeps the record of the newest finished job only. Without a record, the
            // manifest shows if the job replaced its input. A checkpoint after this call must
            // not see the input SSTs.
            if matches!(status, None | Some(CompactionStatus::Completed)) {
                let manifest = manifest().await?;
                if !manifest
                    .all_sst_views()
                    .any(|view| rewrite.input.contains(&view.id.0))
                {
                    break Some(manifest.id());
                }
            }
            if matches!(status, None | Some(CompactionStatus::Failed)) {
                break None;
            }
        };
        let mut pending = last.lock().await;
        if pending.as_ref().is_some_and(|p| Arc::ptr_eq(p, &rewrite)) {
            *pending = None;
        }
        if let Some(manifest) = done {
            return Ok(manifest);
        }
    }
}

/// Answer a Downgrade as etcd does, except for the one target that etcd accepts. An older etcd
/// cannot read the SlateDB format, so no target is valid here and no downgrade ever starts.
fn downgrade(request: &DowngradeRequest) -> Result<(), KvError> {
    use downgrade_request::DowngradeAction;
    match DowngradeAction::try_from(request.action) {
        Ok(DowngradeAction::Validate | DowngradeAction::Enable) => Err(KvError::new(
            Code::InvalidArgument,
            if is_version(&request.version) {
                "invalid downgrade target version"
            } else {
                "wrong downgrade target version format"
            },
        )),
        // etcd logs that there is nothing to cancel and answers with the cluster version.
        Ok(DowngradeAction::Cancel) => Ok(()),
        Err(_) => Err(KvError::new(Code::Unknown, "unknown method")),
    }
}

/// Whether etcd's `convertToClusterVersion` accepts `text`: `MAJOR.MINOR`, or a semantic version
/// as go-semver reads it, where a number may start with zeros.
fn is_version(text: &str) -> bool {
    let (rest, metadata) = text.split_once('+').unwrap_or((text, ""));
    let (numbers, pre_release) = rest.split_once('-').unwrap_or((rest, ""));
    let identifier = |id: &str| {
        id.is_empty()
            || id.split('.').all(|part| {
                !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
    };
    // The signs are gone from `numbers`, so `parse` accepts digits only.
    let parsed: Vec<_> = numbers.split('.').map(str::parse::<i64>).collect();
    parsed.iter().all(Result::is_ok)
        && (parsed.len() == 3 || parsed.len() == 2 && numbers.len() == text.len())
        && identifier(pre_release)
        && identifier(metadata)
}

#[cfg(test)]
mod tests {
    use super::{alarm_text, is_version};
    use crate::proto::etcdserverpb::{AlarmMember, AlarmType};

    /// etcd puts `AlarmMember.String()`, the compact protobuf text, in `Status.errors`.
    #[test]
    fn alarm_text_matches_the_etcd_protobuf_text() {
        let text = |member_id, alarm| alarm_text(&AlarmMember { member_id, alarm });
        let nospace = AlarmType::Nospace as i32;
        assert_eq!(text(7, nospace), "memberID:7 alarm:NOSPACE ");
        assert_eq!(
            text(7, AlarmType::Corrupt as i32),
            "memberID:7 alarm:CORRUPT "
        );
        assert_eq!(
            text(u64::MAX, nospace),
            format!("memberID:{} alarm:NOSPACE ", u64::MAX)
        );
        assert_eq!(text(0, nospace), "alarm:NOSPACE ");
        assert_eq!(text(7, 9), "memberID:7 alarm:9 ");
        assert_eq!(text(0, AlarmType::None as i32), "");
    }

    /// The differential test `TestDifferentialDowngrade` sends the same texts to etcd.
    #[test]
    fn downgrade_versions_follow_go_semver() {
        for good in [
            "3.5",
            "3.5.9",
            "03.005",
            "3.5.0-rc.1+build",
            "3.5.0-",
            "3.5.0+",
            "3.5.0+a-b",
            "3.5.9223372036854775807",
        ] {
            assert!(is_version(good), "{good}");
        }
        for bad in [
            "",
            "3",
            "3.",
            "3.5.",
            "v3.5",
            "3.5.0.1",
            "3.5-rc",
            "3.5+b",
            "3.5.0-a..b",
            "3.5.0-a_b",
            "3.5.0+a+b",
            " 3.5",
            "-3.5.0",
            "+3.5",
            "3.x",
            "3.5.9223372036854775808",
        ] {
            assert!(!is_version(bad), "{bad}");
        }
    }
}
