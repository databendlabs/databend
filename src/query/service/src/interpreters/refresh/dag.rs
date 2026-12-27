// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MvNode<T> {
    pub table_id: u64,
    pub source_table_id: Option<u64>,
    pub sort_key: (String, String),
    pub payload: T,
}

pub(super) fn topological_sort_mvs<T>(nodes: Vec<MvNode<T>>) -> Vec<MvNode<T>> {
    if nodes.len() <= 1 {
        return nodes;
    }
    let idx_by_id: HashMap<u64, usize> = nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.table_id, i))
        .collect();
    let (mut deg, mut deps) = (vec![0usize; nodes.len()], vec![Vec::new(); nodes.len()]);
    for (i, n) in nodes.iter().enumerate() {
        if let Some(src) = n.source_table_id
            && src != n.table_id
            && let Some(&si) = idx_by_id.get(&src)
        {
            deg[i] += 1;
            deps[si].push(i);
        }
    }
    let mut ready: BTreeMap<_, _> = deg
        .iter()
        .enumerate()
        .filter(|(_, d)| **d == 0)
        .map(|(i, _)| ((nodes[i].sort_key.clone(), i), i))
        .collect();
    let (mut slots, mut out) = (nodes.into_iter().map(Some).collect::<Vec<_>>(), Vec::new());
    while let Some((_, i)) = ready.pop_first() {
        if let Some(n) = slots[i].take() {
            out.push(n);
        }
        for &di in &deps[i] {
            deg[di] -= 1;
            if deg[di] == 0
                && let Some(dn) = &slots[di]
            {
                ready.insert((dn.sort_key.clone(), di), di);
            }
        }
    }
    let mut rem: Vec<_> = slots.into_iter().flatten().collect();
    rem.sort_by(|a, b| a.sort_key.cmp(&b.sort_key));
    out.extend(rem);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mv_topological_sort() {
        let mk = |id, src, n: &'static str| MvNode {
            table_id: id,
            source_table_id: Some(src),
            sort_key: ("d".into(), n.into()),
            payload: n,
        };
        let res: Vec<_> = topological_sort_mvs(vec![
            mk(60, 50, "z_c2"),
            mk(30, 20, "mv3"),
            mk(20, 10, "mv2"),
            mk(50, 60, "z_c1"),
            mk(40, 2, "a_mv"),
            mk(10, 1, "mv1"),
        ])
        .into_iter()
        .map(|n| n.payload)
        .collect();
        assert_eq!(res, ["a_mv", "mv1", "mv2", "mv3", "z_c1", "z_c2"]);
    }
}
