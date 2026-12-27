//! Places the stops of a line on a schematic plan: columns along the way, lanes for branches
//! and for the stops served in one direction only.

use std::collections::{BTreeMap, BTreeSet};

pub struct Layout {
    pub column: Vec<usize>,
    pub lane: Vec<i32>,
    pub edges: Vec<(usize, usize)>,
}

/// Whether `to` can be reached from `from`, in at least `steps` edges (1 or 2).
fn reaches(next: &[BTreeSet<usize>], from: usize, to: usize, steps: usize) -> bool {
    let mut seen = vec![false; next.len()];
    let mut stack: Vec<usize> = next[from].iter().copied().filter(|&n| steps < 2 || n != to).collect();
    while let Some(node) = stack.pop() {
        if node == to {
            return true;
        }
        if !std::mem::replace(&mut seen[node], true) {
            stack.extend(next[node].iter().copied());
        }
    }
    false
}

/// `paths` are sequences over the nodes `0..count`, all oriented the same way, the main one first.
pub fn layout(paths: &[Vec<usize>], count: usize) -> Layout {
    let mut next = vec![BTreeSet::new(); count];
    for path in paths {
        for step in path.windows(2) {
            let (a, b) = (step[0], step[1]);
            // A loop would have no left to right order
            if a != b && !reaches(&next, b, a, 1) {
                next[a].insert(b);
            }
        }
    }
    // A short cut over stops drawn anyway says nothing more
    for a in 0..count {
        for b in next[a].clone() {
            if reaches(&next, a, b, 2) {
                next[a].remove(&b);
            }
        }
    }

    let mut waiting = vec![0; count];
    next.iter().flatten().for_each(|&b| waiting[b] += 1);
    let sources = waiting.clone();
    let mut order: Vec<usize> = (0..count).filter(|&n| waiting[n] == 0).collect();
    let mut column = vec![0_usize; count];
    let mut i = 0;
    while i < order.len() {
        let a = order[i];
        i += 1;
        for &b in &next[a] {
            column[b] = column[b].max(column[a] + 1);
            waiting[b] -= 1;
            if waiting[b] == 0 {
                order.push(b);
            }
        }
    }
    // A branch starting late stands next to where it joins
    for &a in order.iter().rev() {
        if sources[a] == 0 {
            if let Some(first) = next[a].iter().map(|&b| column[b]).min() {
                column[a] = first.saturating_sub(1);
            }
        }
    }

    let edges: Vec<(usize, usize)> = next.iter().enumerate().flat_map(|(a, to)| to.iter().map(move |&b| (a, b))).collect();
    let mut lane: Vec<Option<i32>> = vec![None; count];
    let mut taken: BTreeMap<i32, BTreeSet<usize>> = BTreeMap::new();
    for (p, path) in paths.iter().enumerate() {
        let mut i = 0;
        while i < path.len() {
            if lane[path[i]].is_some() {
                i += 1;
                continue;
            }
            let end = (i..path.len()).find(|&j| lane[path[j]].is_some()).unwrap_or(path.len());
            let run = &path[i..end];
            // The columns the run covers, up to where it leaves and joins back
            let mut low = run.iter().map(|&n| column[n]).min().unwrap_or(0);
            let mut high = run.iter().map(|&n| column[n]).max().unwrap_or(0);
            if i > 0 {
                low = low.min(column[path[i - 1]] + 1);
            }
            if end < path.len() {
                high = high.max(column[path[end]].saturating_sub(1));
            }
            let chosen = if p == 0 {
                0
            } else {
                let free = |l: &i32| taken.get(l).is_none_or(|t| t.range(low..=high.max(low)).next().is_none());
                // A branch of a branch stays on its side of the trunk, not to cross it
                let ends = [i.checked_sub(1).map(|j| path[j]), path.get(end).copied()];
                let side = ends.into_iter().flatten().filter_map(|n| lane[n]).find(|&l| l != 0).map(i32::signum);
                match side {
                    Some(side) => (1..).map(|l| l * side).find(free).unwrap_or(side),
                    None => (1..).flat_map(|l| [l, -l]).find(free).unwrap_or(1),
                }
            };
            for &n in run {
                lane[n] = Some(chosen);
                taken.entry(chosen).or_default().insert(column[n]);
            }
            taken.entry(chosen).or_default().extend(low..=high.max(low));
            i = end;
        }
        // The line itself runs across its lane, stops or not
        if p == 0 {
            if let Some(last) = path.iter().map(|&n| column[n]).max() {
                taken.entry(0).or_default().extend(0..=last);
            }
        }
    }
    let mut lane: Vec<i32> = lane.into_iter().map(Option::unwrap_or_default).collect();
    straighten(&column, &mut lane, &edges);
    balance(&column, &mut lane, &edges);
    Layout { column, lane, edges }
}

/// Stops that the main way goes past without a stop of its own there are on the line, not beside
/// it: drawn aside, they would leave the line cut.
fn straighten(column: &[usize], lane: &mut [i32], edges: &[(usize, usize)]) {
    for first in 0..lane.len() {
        if lane[first] == 0 {
            continue;
        }
        // The stops of the same detour, and where it leaves and joins back
        let side = lane[first];
        let mut run = BTreeSet::from([first]);
        let mut stack = vec![first];
        let (mut leaves, mut joins) = (Vec::new(), Vec::new());
        while let Some(node) = stack.pop() {
            for &(a, b) in edges {
                let (other, ends) = if b == node {
                    (a, &mut leaves)
                } else if a == node {
                    (b, &mut joins)
                } else {
                    continue;
                };
                if lane[other] == 0 {
                    ends.push(other);
                } else if lane[other] == side && run.insert(other) {
                    stack.push(other);
                }
            }
        }
        if leaves.is_empty() || joins.is_empty() {
            continue;
        }
        let on_line: Vec<(usize, usize)> = edges.iter().copied().filter(|&(a, b)| lane[a] == 0 && lane[b] == 0).collect();
        let mut reached: BTreeSet<usize> = leaves.iter().copied().collect();
        let mut stack = leaves.clone();
        while let Some(node) = stack.pop() {
            stack.extend(on_line.iter().filter(|e| e.0 == node && reached.insert(e.1)).map(|e| e.1));
        }
        let low = run.iter().map(|&n| column[n]).min().unwrap_or(0);
        let high = run.iter().map(|&n| column[n]).max().unwrap_or(0);
        let free = (0..lane.len()).all(|n| lane[n] != 0 || column[n] < low || column[n] > high);
        if free && joins.iter().all(|n| !reached.contains(n)) {
            run.iter().for_each(|&n| lane[n] = 0);
        }
    }
}

/// The stops linked to `from` by some way that does not go through `without`.
fn part(edges: &[(usize, usize)], from: usize, without: usize) -> BTreeSet<usize> {
    let mut found = BTreeSet::from([from]);
    let mut stack = vec![from];
    while let Some(node) = stack.pop() {
        for &(a, b) in edges {
            let other = if a == node { b } else if b == node { a } else { continue };
            if other != without && found.insert(other) {
                stack.push(other);
            }
        }
    }
    found
}

/// Where the line forks into branches that never meet again, the trunk stays in the middle:
/// one branch goes above it and the other under it, as on the plans of the operators.
fn balance(column: &[usize], lane: &mut [i32], edges: &[(usize, usize)]) {
    for start in [true, false] {
        // The junctions nearest to the middle of the line first
        let mut junctions: Vec<usize> = (0..lane.len()).collect();
        junctions.sort_by_key(|&n| column[n]);
        if start {
            junctions.reverse();
        }
        for junction in junctions {
            let near: Vec<usize> = edges
                .iter()
                .filter_map(|&(a, b)| if start { (b == junction).then_some(a) } else { (a == junction).then_some(b) })
                .collect();
            let far: Vec<usize> = edges
                .iter()
                .filter_map(|&(a, b)| if start { (a == junction).then_some(b) } else { (b == junction).then_some(a) })
                .collect();
            if lane[junction] != 0 || near.len() < 2 {
                continue;
            }
            let parts: Vec<BTreeSet<usize>> = near.iter().map(|&n| part(edges, n, junction)).collect();
            // A way round that comes back is not a branch
            let open = parts.iter().enumerate().all(|(i, p)| {
                far.iter().all(|n| !p.contains(n)) && near.iter().enumerate().all(|(j, n)| i == j || !p.contains(n))
            });
            let Some(main) = near.iter().position(|&n| lane[n] == 0).filter(|_| open) else { continue };
            // Already a branch on each side
            if parts.iter().flatten().any(|&n| lane[n] < 0) {
                continue;
            }
            for (i, branch) in parts.iter().enumerate() {
                for &n in branch {
                    lane[n] = if i == main { lane[n] + 1 } else { -lane[n] };
                }
            }
            // A branch of the upper branch takes the room the trunk has left
            for (i, branch) in parts.iter().enumerate().filter(|&(i, _)| i != main) {
                let outer: BTreeSet<i32> = branch.iter().map(|&n| lane[n]).filter(|&l| l < -1).collect();
                for from in outer.into_iter().rev() {
                    let moved: Vec<usize> = parts[i].iter().copied().filter(|&n| lane[n] == from).collect();
                    let low = moved.iter().map(|&n| column[n]).min().unwrap_or(0);
                    let high = moved.iter().map(|&n| column[n]).max().unwrap_or(0);
                    if (0..lane.len()).all(|n| lane[n] != 0 || column[n] < low || column[n] > high) {
                        moved.iter().for_each(|&n| lane[n] = 0);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_detour_of_one_direction_gets_its_own_lane() {
        let plan = layout(&[vec![0, 1, 2, 3], vec![0, 4, 5, 3]], 6);
        assert_eq!(plan.column, [0, 1, 2, 3, 1, 2]);
        assert_eq!(plan.lane, [0, 0, 0, 0, 1, 1]);
        assert!(plan.edges.contains(&(5, 3)));
    }

    #[test]
    fn a_stop_of_one_direction_alone_stays_on_the_line() {
        // The main way goes from 1 to 2 without stopping where the other one serves 4
        let plan = layout(&[vec![0, 1, 2, 3], vec![0, 1, 4, 2, 3]], 5);
        assert_eq!(plan.lane, [0; 5]);
    }

    #[test]
    fn skipped_stops_and_loops_add_no_edge() {
        let plan = layout(&[vec![0, 1, 2, 3], vec![0, 2, 3], vec![3, 0]], 4);
        assert_eq!(plan.edges, [(0, 1), (1, 2), (2, 3)]);
        assert_eq!(plan.lane, [0; 4]);
    }

    #[test]
    fn a_branch_of_a_branch_stays_on_its_side() {
        let plan = layout(&[vec![0, 1, 2, 3], vec![4, 5, 2, 3], vec![6, 5, 2, 3]], 7);
        // The trunk in the middle, its first branch under it, the forked one above
        assert_eq!((plan.lane[0], plan.lane[1], plan.lane[2], plan.lane[3]), (1, 1, 0, 0));
        assert_eq!((plan.lane[4], plan.lane[5], plan.lane[6]), (-1, -1, 0));
    }

    #[test]
    fn branches_of_both_ends_stand_on_each_side_of_the_trunk() {
        // Two origins, two termini
        let plan = layout(&[vec![0, 1, 2, 3, 4], vec![5, 2, 3, 6]], 7);
        assert_eq!(plan.column[5], 1);
        assert_eq!(plan.column[6], 4);
        assert_eq!((plan.lane[0], plan.lane[1], plan.lane[5]), (1, 1, -1));
        assert_eq!((plan.lane[2], plan.lane[3]), (0, 0));
        assert_eq!((plan.lane[4], plan.lane[6]), (1, -1));
    }
}
