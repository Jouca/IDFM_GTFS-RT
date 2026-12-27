//! Places the stops of a line on a schematic plan: columns along the way, lanes for branches
//! and for the stops served in one direction only.

use std::collections::{BTreeMap, BTreeSet};

pub struct Layout {
    pub column: Vec<usize>,
    pub lane: Vec<i32>,
    pub edges: Vec<(usize, usize)>,
}

/// Stops drawn side by side, between the places where they leave and join what is drawn.
struct Run {
    nodes: Vec<usize>,
    low: usize,
    high: usize,
    ends: Vec<usize>,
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
/// `south` says how far down the map each node is: branches are then stacked as on a map.
/// Left empty, they are set on each side of the trunk in turn.
pub fn layout(paths: &[Vec<usize>], count: usize, south: &[f64]) -> Layout {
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
    // The trunk, then each stretch of stops that leaves what is drawn already
    let mut drawn = vec![false; count];
    let mut runs: Vec<Run> = Vec::new();
    for path in paths {
        let mut i = 0;
        while i < path.len() {
            if drawn[path[i]] {
                i += 1;
                continue;
            }
            let end = (i..path.len()).find(|&j| drawn[path[j]]).unwrap_or(path.len());
            let nodes = path[i..end].to_vec();
            nodes.iter().for_each(|&n| drawn[n] = true);
            // The columns the run covers, up to where it leaves and joins back
            let mut low = nodes.iter().map(|&n| column[n]).min().unwrap_or(0);
            let mut high = nodes.iter().map(|&n| column[n]).max().unwrap_or(0);
            if i > 0 {
                low = low.min(column[path[i - 1]] + 1);
            }
            if end < path.len() {
                high = high.max(column[path[end]].saturating_sub(1));
            }
            let ends = [i.checked_sub(1).map(|j| path[j]), path.get(end).copied()];
            runs.push(Run { nodes, low, high: high.max(low), ends: ends.into_iter().flatten().collect() });
            i = end;
        }
    }
    let mut lane: Vec<Option<i32>> = vec![None; count];
    let mut taken: BTreeMap<i32, BTreeSet<usize>> = BTreeMap::new();
    let mut runs = runs.into_iter();
    if let Some(trunk) = runs.next() {
        trunk.nodes.iter().for_each(|&n| lane[n] = Some(0));
        // The line itself runs across its lane, stops or not
        let last = paths.first().and_then(|p| p.iter().map(|&n| column[n]).max()).unwrap_or(0);
        taken.entry(0).or_default().extend(0..=last);
    }
    let mut runs: Vec<Run> = runs.collect();
    if !south.is_empty() {
        // How far south of the trunk, beside it: the nearest branches are placed first
        let trunk: Vec<usize> = (0..count).filter(|&n| lane[n] == Some(0)).collect();
        let offset = |run: &Run| {
            let mean = |nodes: &[usize]| nodes.iter().map(|&n| south[n]).sum::<f64>() / nodes.len().max(1) as f64;
            let mut beside: Vec<usize> =
                trunk.iter().copied().filter(|&n| (run.low..=run.high).contains(&column[n])).collect();
            if beside.is_empty() {
                beside.extend(trunk.iter().copied().min_by_key(|&n| column[n].abs_diff(run.low)));
            }
            mean(&run.nodes) - mean(&beside)
        };
        runs.sort_by(|a, b| offset(a).abs().total_cmp(&offset(b).abs()));
    }
    while !runs.is_empty() {
        // A branch of a branch waits for the one it leaves
        let next = runs.iter().position(|r| r.ends.iter().all(|&n| lane[n].is_some())).unwrap_or(0);
        let run = runs.remove(next);
        let free = |l: &i32| taken.get(l).is_none_or(|t| t.range(run.low..=run.high).next().is_none());
        // It stays on the side of that one, not to cross the trunk
        let side = run.ends.iter().filter_map(|&n| lane[n]).find(|&l| l != 0).map(i32::signum);
        let side = side.or_else(|| {
            let junction = *run.ends.first()?;
            let mean = run.nodes.iter().map(|&n| south.get(n).copied()).sum::<Option<f64>>()? / run.nodes.len() as f64;
            // Where the trunk goes on beside the branch, or the junction itself
            let beside: Vec<f64> = (0..count)
                .filter(|&n| lane[n] == Some(0) && (run.low..=run.high).contains(&column[n]))
                .map(|n| south[n])
                .collect();
            let from = if beside.is_empty() { south[junction] } else { beside.iter().sum::<f64>() / beside.len() as f64 };
            Some(if mean >= from { 1 } else { -1 })
        });
        // Past the end of the way it leaves, a branch goes straight on
        let straight = match run.ends[..] {
            [junction] if !south.is_empty() => lane[junction].filter(&free),
            _ => None,
        };
        let chosen = match side.filter(|_| straight.is_none()) {
            _ if straight.is_some() => straight.unwrap_or_default(),
            Some(side) => (1..).map(|l| l * side).find(free).unwrap_or(side),
            None => (1..).flat_map(|l| [l, -l]).find(free).unwrap_or(1),
        };
        for &n in &run.nodes {
            lane[n] = Some(chosen);
            taken.entry(chosen).or_default().insert(column[n]);
        }
        taken.entry(chosen).or_default().extend(run.low..=run.high);
    }
    let mut lane: Vec<i32> = lane.into_iter().map(Option::unwrap_or_default).collect();
    straighten(&column, &mut lane, &edges);
    // On a map the branches already stand where they are
    if south.is_empty() {
        balance(&column, &mut lane, &edges);
    } else {
        untangle(&column, &mut lane, &edges, south);
    }
    Layout { column, lane, edges }
}

/// Stops that the way they leave goes past without a stop of its own there are on that way, not
/// beside it: drawn aside, they would leave the line cut.
fn straighten(column: &[usize], lane: &mut [i32], edges: &[(usize, usize)]) {
    let mut order: Vec<usize> = (0..lane.len()).collect();
    order.sort_by_key(|&n| (lane[n].abs(), column[n]));
    for first in order {
        let side = lane[first];
        if side == 0 {
            continue;
        }
        // The stops of the same detour, and where it leaves and joins back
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
                if lane[other] != side {
                    ends.push(other);
                } else if run.insert(other) {
                    stack.push(other);
                }
            }
        }
        if leaves.is_empty() || joins.is_empty() {
            continue;
        }
        // The farthest from the trunk of the ways it touches, short of its own
        let bases: BTreeSet<i32> = leaves.iter().chain(&joins).map(|&n| lane[n]).collect();
        let inward = |l: &i32| l.abs() < side.abs() && (*l == 0 || l.signum() == side.signum());
        let Some(base) = bases.iter().copied().filter(inward).max_by_key(|l| l.abs()) else { continue };
        let beside = |n: usize| !run.contains(&n) && bases.contains(&lane[n]);
        let on_line: Vec<(usize, usize)> = edges.iter().copied().filter(|&(a, b)| beside(a) && beside(b)).collect();
        let mut reached: BTreeSet<usize> = leaves.iter().copied().collect();
        let mut stack = leaves.clone();
        while let Some(node) = stack.pop() {
            stack.extend(on_line.iter().filter(|e| e.0 == node && reached.insert(e.1)).map(|e| e.1));
        }
        let low = run.iter().map(|&n| column[n]).min().unwrap_or(0);
        let high = run.iter().map(|&n| column[n]).max().unwrap_or(0);
        let free = (0..lane.len()).all(|n| lane[n] != base || column[n] < low || column[n] > high);
        if free && joins.iter().all(|n| !reached.contains(n)) {
            run.iter().for_each(|&n| lane[n] = base);
        }
    }
}

/// How badly a plan reads: the crossings of its links and the stops another link runs over, then
/// the stretches drawn north of one that is south of them, then the room it takes.
fn tangle(column: &[usize], lane: &[i32], edges: &[(usize, usize)], stretches: &[Vec<usize>], south: &[f64]) -> (usize, usize, i32) {
    let mut degree = vec![(0, 0); lane.len()];
    for &(a, b) in edges {
        degree[a].1 += 1;
        degree[b].0 += 1;
    }
    let at = |c: usize, l: i32| (c as i64, i64::from(l));
    // Each link as the plan draws it: flat, one column across to the other lane, flat
    let links: Vec<[(i64, i64); 4]> = edges
        .iter()
        .map(|&(a, b)| {
            let early = if degree[a].1 > 1 && degree[b].0 < 2 {
                true
            } else if degree[b].0 > 1 && degree[a].1 < 2 {
                false
            } else {
                lane[a].abs() < lane[b].abs()
            };
            let gap = if early { column[a] } else { column[b].saturating_sub(1) };
            [at(column[a], lane[a]), at(gap, lane[a]), at(gap + 1, lane[b]), at(column[b], lane[b])]
        })
        .collect();
    let turn = |p: (i64, i64), q: (i64, i64), r: (i64, i64)| ((q.0 - p.0) * (r.1 - p.1) - (q.1 - p.1) * (r.0 - p.0)).signum();
    let cross = |a, b, c, d| turn(a, b, c) * turn(a, b, d) < 0 && turn(c, d, a) * turn(c, d, b) < 0;
    let mut bad = 0;
    for (i, one) in links.iter().enumerate() {
        for (j, two) in links.iter().enumerate().skip(i + 1) {
            let apart = edges[i].0 != edges[j].0 && edges[i].1 != edges[j].1;
            if apart && one.windows(2).any(|p| two.windows(2).any(|q| cross(p[0], p[1], q[0], q[1]))) {
                bad += 1;
            }
        }
        let (a, b) = edges[i];
        bad += (0..lane.len())
            .filter(|&n| n != a && n != b)
            .filter(|&n| {
                let p = at(column[n], lane[n]);
                [(one[0], one[1]), (one[2], one[3])].iter().any(|(from, to)| from.1 == p.1 && from.0 <= p.0 && p.0 <= to.0)
            })
            .count();
    }
    let span = |s: &[usize]| {
        let columns = s.iter().map(|&n| column[n]);
        (columns.clone().min().unwrap_or(0), columns.max().unwrap_or(0))
    };
    // Compared where they run side by side
    let mean = |s: &[usize], (low, high): (usize, usize)| {
        let beside: Vec<f64> = s.iter().filter(|&&n| (low..=high).contains(&column[n])).map(|&n| south[n]).collect();
        let of = if beside.is_empty() { s.iter().map(|&n| south[n]).collect() } else { beside };
        of.iter().sum::<f64>() / of.len() as f64
    };
    let mut inverted = 0;
    for (i, one) in stretches.iter().enumerate() {
        for two in &stretches[i + 1..] {
            let (p, q) = (span(one), span(two));
            let (l, m) = (lane[one[0]], lane[two[0]]);
            let shared = (p.0.max(q.0), p.1.min(q.1));
            if p.0 <= q.1 && q.0 <= p.1 && l != m && (l < m) != (mean(one, shared) < mean(two, shared)) {
                inverted += 1;
            }
        }
    }
    let width = lane.iter().max().unwrap_or(&0) - lane.iter().min().unwrap_or(&0);
    (bad, inverted, width)
}

/// Moves and swaps the stretches of stops beside the trunk for as long as the plan reads better.
fn untangle(column: &[usize], lane: &mut Vec<i32>, edges: &[(usize, usize)], south: &[f64]) {
    // The stops linked to each other on one lane, the trunk first
    let mut seen = vec![false; lane.len()];
    let mut stretches: Vec<Vec<usize>> = Vec::new();
    let mut order: Vec<usize> = (0..lane.len()).collect();
    order.sort_by_key(|&n| (lane[n] != 0, column[n]));
    for first in order {
        if std::mem::replace(&mut seen[first], true) {
            continue;
        }
        let mut stretch = vec![first];
        let mut i = 0;
        while i < stretch.len() {
            let node = stretch[i];
            i += 1;
            for &(a, b) in edges {
                let other = if a == node { b } else if b == node { a } else { continue };
                if lane[other] == lane[first] && !std::mem::replace(&mut seen[other], true) {
                    stretch.push(other);
                }
            }
        }
        stretches.push(stretch);
    }
    // Lanes are spread apart, to leave room for a stretch between any two of them
    lane.iter_mut().for_each(|l| *l *= 2);
    let movable: Vec<usize> = (0..stretches.len()).filter(|&i| lane[stretches[i][0]] != 0).collect();
    let mut score = tangle(column, lane, edges, &stretches, south);
    for _ in 0..4 * movable.len() {
        let low = lane.iter().min().copied().unwrap_or(0) - 2;
        let high = lane.iter().max().copied().unwrap_or(0) + 2;
        let mut best: Option<Vec<i32>> = None;
        let mut consider = |tried: Vec<i32>| {
            // No two stops at the same place
            let places: BTreeSet<(usize, i32)> = (0..tried.len()).map(|n| (column[n], tried[n])).collect();
            if places.len() == tried.len() {
                let found = tangle(column, &tried, edges, &stretches, south);
                if found < score {
                    score = found;
                    best = Some(tried);
                }
            }
        };
        for (k, &i) in movable.iter().enumerate() {
            for to in (low..=high).filter(|&to| to != 0) {
                let mut tried = lane.clone();
                stretches[i].iter().for_each(|&n| tried[n] = to);
                consider(tried);
            }
            for &j in &movable[k + 1..] {
                let (one, two) = (lane[stretches[i][0]], lane[stretches[j][0]]);
                let mut tried = lane.clone();
                stretches[i].iter().for_each(|&n| tried[n] = two);
                stretches[j].iter().for_each(|&n| tried[n] = one);
                consider(tried);
            }
        }
        match best {
            Some(better) => *lane = better,
            None => break,
        }
    }
    // Numbered again from the trunk outwards, without the room left empty
    let used: BTreeSet<i32> = lane.iter().copied().collect();
    let above: Vec<i32> = used.iter().rev().copied().filter(|&l| l < 0).collect();
    let below: Vec<i32> = used.iter().copied().filter(|&l| l > 0).collect();
    for l in lane.iter_mut() {
        if let Some(i) = above.iter().position(|a| a == l) {
            *l = -(i as i32) - 1;
        } else if let Some(i) = below.iter().position(|b| b == l) {
            *l = i as i32 + 1;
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
        let plan = layout(&[vec![0, 1, 2, 3], vec![0, 4, 5, 3]], 6, &[]);
        assert_eq!(plan.column, [0, 1, 2, 3, 1, 2]);
        assert_eq!(plan.lane, [0, 0, 0, 0, 1, 1]);
        assert!(plan.edges.contains(&(5, 3)));
    }

    #[test]
    fn a_stop_of_one_direction_alone_stays_on_the_line() {
        // The main way goes from 1 to 2 without stopping where the other one serves 4
        let plan = layout(&[vec![0, 1, 2, 3], vec![0, 1, 4, 2, 3]], 5, &[]);
        assert_eq!(plan.lane, [0; 5]);
    }

    #[test]
    fn skipped_stops_and_loops_add_no_edge() {
        let plan = layout(&[vec![0, 1, 2, 3], vec![0, 2, 3], vec![3, 0]], 4, &[]);
        assert_eq!(plan.edges, [(0, 1), (1, 2), (2, 3)]);
        assert_eq!(plan.lane, [0; 4]);
    }

    #[test]
    fn a_branch_of_a_branch_stays_on_its_side() {
        let plan = layout(&[vec![0, 1, 2, 3], vec![4, 5, 2, 3], vec![6, 5, 2, 3]], 7, &[]);
        // The trunk in the middle, its first branch under it, the forked one above
        assert_eq!((plan.lane[0], plan.lane[1], plan.lane[2], plan.lane[3]), (1, 1, 0, 0));
        assert_eq!((plan.lane[4], plan.lane[5], plan.lane[6]), (-1, -1, 0));
    }

    #[test]
    fn branches_of_both_ends_stand_on_each_side_of_the_trunk() {
        // Two origins, two termini
        let plan = layout(&[vec![0, 1, 2, 3, 4], vec![5, 2, 3, 6]], 7, &[]);
        assert_eq!(plan.column[5], 1);
        assert_eq!(plan.column[6], 4);
        assert_eq!((plan.lane[0], plan.lane[1], plan.lane[5]), (1, 1, -1));
        assert_eq!((plan.lane[2], plan.lane[3]), (0, 0));
        assert_eq!((plan.lane[4], plan.lane[6]), (1, -1));
    }

    #[test]
    fn a_branch_past_the_end_of_the_trunk_goes_straight_on() {
        // Two ways after stop 2: the trunk ends there, the nearest of them carries it on
        let paths = [vec![0, 1, 2], vec![0, 3, 4], vec![0, 1, 2, 5, 6]];
        let south = [0.0, 0.0, 0.0, 2.0, 2.0, 5.0, 5.0];
        let plan = layout(&paths, 7, &south);
        assert_eq!(plan.lane, [0, 0, 0, 1, 1, 0, 0]);
    }

    #[test]
    fn branches_are_not_made_to_cross_for_the_sake_of_the_map() {
        // The branch of stop 6 joins the trunk past the end of the one of stop 4, which is north of it
        let paths = [vec![0, 1, 2, 3], vec![4, 1, 2, 3], vec![5, 6, 7, 2, 3]];
        let south = [0.0, 0.0, 0.0, 0.0, -9.0, -3.0, -3.0, -3.0];
        let plan = layout(&paths, 8, &south);
        let score = tangle(&plan.column, &plan.lane, &plan.edges, &[], &south);
        assert_eq!(score.0, 0);
    }

    #[test]
    fn branches_are_stacked_from_north_to_south() {
        // A trunk, a branch to its north and two to its south, the farthest one listed first
        let paths = [vec![0, 1, 2], vec![0, 3, 4], vec![0, 5, 6], vec![0, 7, 8]];
        let south = [0.0, 0.0, 0.0, 9.0, 9.0, 4.0, 4.0, -3.0, -3.0];
        let plan = layout(&paths, 9, &south);
        assert_eq!(plan.lane, [0, 0, 0, 2, 2, 1, 1, -1, -1]);
    }
}
