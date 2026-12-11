//! Makes sure each trip is attributed to a single vehicle.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::gtfs::finder::TripFit;

const MAX_ROUNDS: usize = 8;

#[derive(Clone, Debug)]
pub struct Claim {
    pub vehicle_id: String,
    pub trip_id: String,
    pub fit: Option<TripFit>,
    /// Found by identifier rather than by times.
    pub authoritative: bool,
    /// Already attributed during a previous cycle.
    pub cached: bool,
}

#[derive(Debug)]
pub struct Outcome {
    /// Vehicle id to its claim.
    pub assigned: BTreeMap<String, Claim>,
    pub dropped: HashSet<String>,
    pub reassigned: usize,
}

fn winner_first(a: &Claim, b: &Claim) -> Ordering {
    (!a.authoritative)
        .cmp(&!b.authoritative)
        .then_with(|| match (&a.fit, &b.fit) {
            (Some(x), Some(y)) if x.better_than(y) => Ordering::Less,
            (Some(x), Some(y)) if y.better_than(x) => Ordering::Greater,
            (x, y) => x.is_none().cmp(&y.is_none()),
        })
        .then_with(|| (!a.cached).cmp(&!b.cached))
        .then_with(|| a.vehicle_id.cmp(&b.vehicle_id))
}

/// `rematch` gives a vehicle another trip outside the excluded ones, or `None`.
pub fn resolve(initial: Vec<Claim>, mut rematch: impl FnMut(&str, &HashSet<String>) -> Option<Claim>) -> Outcome {
    let mut current: BTreeMap<String, Claim> =
        initial.into_iter().map(|c| (c.vehicle_id.clone(), c)).collect();
    let mut tried: HashMap<String, HashSet<String>> = HashMap::new();
    let mut dropped = HashSet::new();
    let mut reassigned = HashSet::new();

    for _ in 0..MAX_ROUNDS {
        let mut by_trip: BTreeMap<&str, Vec<&Claim>> = BTreeMap::new();
        for claim in current.values() {
            by_trip.entry(&claim.trip_id).or_default().push(claim);
        }
        let mut losers: Vec<(String, String)> = Vec::new();
        for contenders in by_trip.values_mut() {
            if contenders.len() > 1 {
                contenders.sort_by(|a, b| winner_first(a, b));
                losers.extend(contenders[1..].iter().map(|c| (c.vehicle_id.clone(), c.trip_id.clone())));
            }
        }
        if losers.is_empty() {
            break;
        }
        for (vehicle, trip) in losers {
            let excluded = tried.entry(vehicle.clone()).or_default();
            excluded.insert(trip);
            match rematch(&vehicle, excluded) {
                Some(replacement) => {
                    current.insert(vehicle.clone(), replacement);
                    reassigned.insert(vehicle);
                }
                None => {
                    current.remove(&vehicle);
                    dropped.insert(vehicle);
                }
            }
        }
    }

    // Anything still sharing a trip after the last round loses to the best contender.
    let mut winners: HashMap<String, Claim> = HashMap::new();
    for claim in current.values().cloned().collect::<Vec<_>>() {
        let loser = match winners.get(&claim.trip_id) {
            Some(holder) if winner_first(&claim, holder) == Ordering::Less => {
                let loser = holder.vehicle_id.clone();
                winners.insert(claim.trip_id.clone(), claim);
                Some(loser)
            }
            Some(_) => Some(claim.vehicle_id),
            None => {
                winners.insert(claim.trip_id.clone(), claim);
                None
            }
        };
        if let Some(loser) = loser {
            current.remove(&loser);
            dropped.insert(loser);
        }
    }
    let reassigned = reassigned.difference(&dropped).count();
    Outcome {
        assigned: current,
        dropped,
        reassigned,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(vehicle: &str, trip: &str, diff: i64) -> Claim {
        Claim {
            vehicle_id: vehicle.into(),
            trip_id: trip.into(),
            fit: Some(TripFit {
                matched_stops: 3,
                total_diff_seconds: diff,
            }),
            authoritative: false,
            cached: false,
        }
    }

    #[test]
    fn the_best_fit_keeps_the_trip_and_the_other_is_rematched() {
        let outcome = resolve(vec![claim("a", "T1", 300), claim("b", "T1", 30)], |vehicle, excluded| {
            assert!(excluded.contains("T1"));
            Some(claim(vehicle, "T2", 100))
        });
        assert_eq!(outcome.assigned["b"].trip_id, "T1");
        assert_eq!(outcome.assigned["a"].trip_id, "T2");
        assert_eq!(outcome.reassigned, 1);
    }

    #[test]
    fn an_authoritative_claim_beats_a_better_fit_and_the_loser_is_dropped() {
        let mut by_id = claim("a", "T1", 900);
        by_id.authoritative = true;
        let outcome = resolve(vec![by_id, claim("b", "T1", 0)], |_, _| None);
        assert_eq!(outcome.assigned.keys().collect::<Vec<_>>(), ["a"]);
        assert!(outcome.dropped.contains("b"));
    }

    #[test]
    fn endless_contention_still_ends_with_one_vehicle_per_trip() {
        let mut n = 0;
        let outcome = resolve(vec![claim("a", "T", 0), claim("b", "T", 1)], |vehicle, _| {
            n += 1;
            Some(claim(vehicle, "T", 1))
        });
        assert_eq!(n, MAX_ROUNDS);
        assert_eq!(outcome.assigned.len(), 1);
    }
}
