// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Which releases the admitted requests use, so that no slot is reclaimed from one of them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A request reaches the router a moment after the client has sent it. An unload in between counts as well.
const TRANSIT: Duration = Duration::from_millis(250);

/// Longer than a request can look for its first engine.
const REMEMBER: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct Admissions {
    reservations: HashMap<String, usize>,
    unloads: HashMap<String, Instant>,
}

impl Admissions {
    pub fn is_idle(&self, release: &str) -> bool {
        !self.reservations.contains_key(release)
    }

    pub fn has_one_user(&self, release: &str) -> bool {
        self.reservations.get(release) == Some(&1)
    }

    pub fn unloaded(&mut self, release: &str) {
        self.unloads.retain(|_, at| at.elapsed() <= REMEMBER);
        self.unloads.insert(release.to_owned(), Instant::now());
    }
}

/// Keeps a release on the device, from the arrival of its request until the job is dropped.
pub struct Reservation {
    admissions: Arc<Mutex<Admissions>>,
    release: String,
}

impl Reservation {
    /// `arrived` is when the client's request reached the router. If the release was unloaded here since then, the
    /// request goes to another engine: it may have been sent here because the release was loaded, and must not wait
    /// for the slot that was taken from it. A request that already has a sequence elsewhere has no `arrived`.
    pub fn acquire(admissions: &Arc<Mutex<Admissions>>, release: &str, arrived: Option<Instant>) -> Option<Self> {
        let mut state = admissions.lock().unwrap();
        if let (Some(arrived), Some(unloaded)) = (arrived, state.unloads.get(release).copied()) {
            if arrived.saturating_duration_since(unloaded) <= TRANSIT {
                return None;
            }
        }
        *state.reservations.entry(release.to_owned()).or_default() += 1;
        Some(Self { admissions: admissions.clone(), release: release.to_owned() })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self.admissions.lock().unwrap();
        if let Some(users) = state.reservations.get_mut(&self.release) {
            *users -= 1;
            if *users == 0 {
                state.reservations.remove(&self.release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_release_is_idle_when_its_last_job_is_dropped() {
        let state = Arc::new(Mutex::new(Admissions::default()));
        let (sender, receiver) = std::sync::mpsc::channel();
        assert!(sender.send(Reservation::acquire(&state, "guide-r1", Some(Instant::now())).unwrap()).is_ok());
        assert!(state.lock().unwrap().has_one_user("guide-r1"));
        let running = Reservation::acquire(&state, "guide-r1", None).unwrap();
        assert!(!state.lock().unwrap().has_one_user("guide-r1"));
        drop(receiver.recv().unwrap());
        assert!(state.lock().unwrap().has_one_user("guide-r1"));
        assert!(!state.lock().unwrap().is_idle("guide-r1"));
        drop(running);
        assert!(state.lock().unwrap().is_idle("guide-r1"));
    }

    #[test]
    fn refuses_a_request_that_is_older_than_the_unload() {
        let state = Arc::new(Mutex::new(Admissions::default()));
        let unloaded = Instant::now() + Duration::from_secs(5);
        state.lock().unwrap().unloads.insert("guide-r1".to_owned(), unloaded);
        let admitted = |arrived| Reservation::acquire(&state, "guide-r1", arrived).is_some();
        assert!(!admitted(Some(unloaded - Duration::from_secs(4))));
        assert!(!admitted(Some(unloaded + TRANSIT)));
        assert!(admitted(Some(unloaded + TRANSIT + Duration::from_millis(1))));
        assert!(admitted(None));
        assert!(Reservation::acquire(&state, "guide-r2", Some(unloaded)).is_some());
    }
}
