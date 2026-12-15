use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Deserialize, Serialize)]
struct Checkpoint {
    scenario: String,
    total: usize,
    completed: usize,
    next_seed: Option<u64>,
    last_completed_seed: Option<u64>,
    failed_seed: Option<u64>,
    seeds_hash: u64,
    elapsed_seconds: f64,
}

pub struct SeedProgress<'a> {
    seeds: &'a [u64],
    checkpoint: Checkpoint,
    path: Option<PathBuf>,
    started: Instant,
    elapsed_before: f64,
    saved_at: Instant,
    next_report: usize,
}

impl<'a> SeedProgress<'a> {
    pub fn new(scenario: &str, seeds: &'a [u64], path: Option<PathBuf>) -> Result<Self> {
        let mut hasher = DefaultHasher::new();
        seeds.hash(&mut hasher);
        let seeds_hash = hasher.finish();
        let existing = path
            .as_ref()
            .map(|path| match fs::read(path) {
                Ok(bytes) => serde_json::from_slice::<Checkpoint>(&bytes)
                    .with_context(|| format!("invalid checkpoint {}", path.display()))
                    .map(Some),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
            })
            .transpose()?
            .flatten();
        let checkpoint = existing.unwrap_or_else(|| Checkpoint {
            scenario: scenario.to_owned(),
            total: seeds.len(),
            completed: 0,
            next_seed: seeds.first().copied(),
            last_completed_seed: None,
            failed_seed: None,
            seeds_hash,
            elapsed_seconds: 0.0,
        });
        ensure!(
            checkpoint.scenario == scenario,
            "checkpoint belongs to {}",
            checkpoint.scenario
        );
        ensure!(
            checkpoint.total == seeds.len() && checkpoint.seeds_hash == seeds_hash,
            "checkpoint uses a different seed sequence"
        );
        ensure!(
            checkpoint.completed <= seeds.len(),
            "invalid checkpoint position"
        );
        ensure!(
            checkpoint.next_seed == seeds.get(checkpoint.completed).copied()
                && checkpoint.last_completed_seed
                    == checkpoint.completed.checked_sub(1).map(|i| seeds[i]),
            "checkpoint seed does not match its position"
        );
        if let Some(parent) = path
            .as_ref()
            .and_then(|path| path.parent())
            .filter(|p| !p.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        let next_report = if seeds.is_empty() {
            100
        } else {
            ((checkpoint.completed as u128 * 100 / seeds.len() as u128) as usize / 3 + 1) * 3
        };
        let mut progress = Self {
            seeds,
            elapsed_before: checkpoint.elapsed_seconds,
            checkpoint,
            path,
            started: Instant::now(),
            saved_at: Instant::now(),
            next_report,
        };
        progress.save()?;
        progress.report();
        Ok(progress)
    }

    pub fn completed(&self) -> usize {
        self.checkpoint.completed
    }

    pub fn passed(&mut self) -> Result<()> {
        let checkpoint = &mut self.checkpoint;
        checkpoint.last_completed_seed = Some(self.seeds[checkpoint.completed]);
        checkpoint.completed += 1;
        checkpoint.next_seed = self.seeds.get(checkpoint.completed).copied();
        checkpoint.failed_seed = None;
        let percent = checkpoint.completed as u128 * 100 / self.seeds.len() as u128;
        if percent >= self.next_report as u128 || checkpoint.completed == self.seeds.len() {
            self.save()?;
            self.report();
            self.next_report = (percent as usize / 3 + 1) * 3;
        } else if self.saved_at.elapsed() >= Duration::from_secs(10) {
            self.save()?;
        }
        Ok(())
    }

    pub fn failed(&mut self, seed: u64) -> Result<()> {
        self.checkpoint.failed_seed = Some(seed);
        self.save()
    }

    fn save(&mut self) -> Result<()> {
        self.checkpoint.elapsed_seconds =
            self.elapsed_before + self.started.elapsed().as_secs_f64();
        if let Some(path) = &self.path {
            let temporary = path.with_extension("tmp");
            let file = File::create(&temporary)?;
            serde_json::to_writer_pretty(&file, &self.checkpoint)?;
            file.sync_all()?;
            fs::rename(&temporary, path)?;
        }
        self.saved_at = Instant::now();
        Ok(())
    }

    fn report(&self) {
        let checkpoint = &self.checkpoint;
        let percent = if checkpoint.total == 0 {
            100.0
        } else {
            checkpoint.completed as f64 * 100.0 / checkpoint.total as f64
        };
        eprintln!(
            "DST progress: {}: {:.2}% ({}/{} seeds passed), next seed: {:?}, elapsed: {:.1}s",
            checkpoint.scenario,
            percent,
            checkpoint.completed,
            checkpoint.total,
            checkpoint.next_seed,
            checkpoint.elapsed_seconds
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "dst-checkpoint-{name}-{}-{}.json",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn resume_skips_only_completed_seeds() -> Result<()> {
        let path = path("resume");
        let seeds = [11, 22, 33, 44];
        let mut progress = SeedProgress::new("scenario", &seeds, Some(path.clone()))?;
        progress.passed()?;
        progress.passed()?;
        drop(progress);
        let progress = SeedProgress::new("scenario", &seeds, Some(path.clone()))?;
        assert_eq!(&seeds[progress.completed()..], &[33, 44]);
        fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn failure_is_retried_on_resume() -> Result<()> {
        let path = path("failure");
        let seeds = [11, 22];
        let mut progress = SeedProgress::new("scenario", &seeds, Some(path.clone()))?;
        progress.passed()?;
        progress.failed(22)?;
        drop(progress);
        let progress = SeedProgress::new("scenario", &seeds, Some(path.clone()))?;
        assert_eq!(progress.checkpoint.next_seed, Some(22));
        assert_eq!(progress.checkpoint.completed, 1);
        fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn rejects_changed_seed_sequence() -> Result<()> {
        let path = path("sequence");
        SeedProgress::new("scenario", &[11, 22], Some(path.clone()))?;
        assert!(SeedProgress::new("scenario", &[11, 33], Some(path.clone())).is_err());
        fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn completed_run_has_no_remaining_seeds() -> Result<()> {
        let path = path("complete");
        let mut progress = SeedProgress::new("scenario", &[11], Some(path.clone()))?;
        progress.passed()?;
        drop(progress);
        let progress = SeedProgress::new("scenario", &[11], Some(path.clone()))?;
        assert_eq!(progress.completed(), 1);
        assert_eq!(progress.checkpoint.next_seed, None);
        fs::remove_file(path)?;
        Ok(())
    }
}
