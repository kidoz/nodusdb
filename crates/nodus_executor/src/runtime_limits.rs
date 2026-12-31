//! Cooperative checks shared by CPU-bound operators on a statement worker.
use crate::{error_fields::DbError, session_env};
use std::cell::Cell;
use std::cmp::Ordering;
use std::time::{Duration, Instant};

thread_local! {
    static DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
    static STEPS: Cell<u8> = const { Cell::new(0) };
}

pub(super) struct Scope(Option<Instant>);
impl Drop for Scope {
    fn drop(&mut self) {
        DEADLINE.set(self.0);
    }
}

pub(super) fn begin() -> Scope {
    let own = session_env::setting("statement_timeout")
        .and_then(|s| crate::session_vars::duration_millis(&s))
        .filter(|&ms| ms != 0)
        .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
    let previous = DEADLINE.get();
    DEADLINE.set(previous.into_iter().chain(own).min());
    STEPS.set(0);
    Scope(previous)
}

pub(super) fn check() -> anyhow::Result<()> {
    let reason = if session_env::query_cancelled() {
        "canceling statement due to user request"
    } else if DEADLINE
        .get()
        .is_some_and(|deadline| Instant::now() >= deadline)
    {
        "canceling statement due to statement timeout"
    } else {
        return Ok(());
    };
    Err(DbError::new(reason).code("57014").into())
}

#[inline]
pub(super) fn step() -> anyhow::Result<()> {
    let n = STEPS.get();
    STEPS.set(n.wrapping_add(1));
    if n == 0 {
        check()?;
    }
    Ok(())
}

// Keep the comparator consistent on cancellation. Sort bounded stable runs,
// then merge them with explicit interrupt points between comparisons.
pub(super) fn sort_indices(
    indices: &mut [usize],
    mut cmp: impl FnMut(&usize, &usize) -> Ordering,
) -> anyhow::Result<()> {
    let mut width = 2048;
    for run in indices.chunks_mut(width) {
        check()?;
        run.sort_by(&mut cmp);
    }
    let mut scratch = Vec::new();
    while width < indices.len() {
        for run in indices.chunks_mut(width * 2) {
            if run.len() <= width {
                continue;
            }
            let (mut left, mut right) = run.split_at(width);
            scratch.clear();
            while !left.is_empty() && !right.is_empty() {
                step()?;
                if cmp(&left[0], &right[0]) != Ordering::Greater {
                    scratch.push(left[0]);
                    left = &left[1..];
                } else {
                    scratch.push(right[0]);
                    right = &right[1..];
                }
            }
            scratch.extend_from_slice(left);
            scratch.extend_from_slice(right);
            run.copy_from_slice(&scratch);
        }
        width *= 2;
    }
    Ok(())
}

#[test]
fn sort_is_stable_across_unequal_runs() {
    let mut indices: Vec<_> = (0..9017).rev().collect();
    let mut expected = indices.clone();
    expected.sort_by_key(|i| i % 11);
    sort_indices(&mut indices, |a, b| (a % 11).cmp(&(b % 11))).unwrap();
    assert_eq!(indices, expected);
}
