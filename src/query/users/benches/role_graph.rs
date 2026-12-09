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

//! Role resolution for explicit secondary roles on large role graphs.

use std::collections::HashMap;

use databend_common_base::mem_allocator::TrackingGlobalAllocator;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserPrivilegeSet;
use databend_common_users::BUILTIN_ROLE_PUBLIC;
use databend_common_users::role_util::find_all_related_roles;
use databend_common_users::role_util::split_related_roles;
use divan::black_box;

#[global_allocator]
static ALLOCATOR: TrackingGlobalAllocator = TrackingGlobalAllocator::create();

fn main() {
    divan::main();
}

const SIZES: [usize; 3] = [100, 1_000, 10_000];
const GRANTS_PER_ROLE: usize = 20;
const SECONDARY: usize = 3;

struct Graph {
    cache: HashMap<String, RoleInfo>,
    /// The roots of the available roles: the user's granted roles.
    roots: Vec<String>,
    current: String,
    secondary: Vec<String>,
}

impl Graph {
    /// The current role, then the secondary roles, are the last of `names` to be reached, the
    /// worst case for stopping early.
    fn new(names: &[String], roots: Vec<String>, cache: HashMap<String, RoleInfo>) -> Self {
        let n = names.len();
        Graph {
            cache,
            roots,
            current: names[n - 1 - SECONDARY].clone(),
            secondary: names[n - SECONDARY..].to_vec(),
        }
    }
}

fn role(name: &str, granted: &[String]) -> RoleInfo {
    let mut role = RoleInfo::new(name, None);
    for t in 0..GRANTS_PER_ROLE {
        role.grants.grant_privileges(
            &GrantObject::Table("default".into(), format!("db_{name}"), format!("t{t}")),
            UserPrivilegeSet::available_privileges_on_table(false),
        );
    }
    for granted in granted {
        role.grants.grant_role(granted.clone());
    }
    role
}

fn names(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("r{i}")).collect()
}

/// The user is granted `n` unrelated roles directly.
fn flat(n: usize) -> Graph {
    let names = names(n);
    let mut cache = HashMap::from([(
        BUILTIN_ROLE_PUBLIC.to_string(),
        role(BUILTIN_ROLE_PUBLIC, &[]),
    )]);
    for name in &names {
        cache.insert(name.clone(), role(name, &[]));
    }
    Graph::new(&names, names.clone(), cache)
}

/// The user is granted one role that inherits the other `n - 1` roles in a tree with fan-out 10.
fn tree(n: usize) -> Graph {
    let names = names(n);
    let mut cache = HashMap::from([(
        BUILTIN_ROLE_PUBLIC.to_string(),
        role(BUILTIN_ROLE_PUBLIC, &[]),
    )]);
    for (i, name) in names.iter().enumerate() {
        let children = &names[(i * 10 + 1).min(n)..(i * 10 + 11).min(n)];
        cache.insert(name.clone(), role(name, children));
    }
    Graph::new(&names, vec![names[0].clone()], cache)
}

/// Checks the current role, as `RoleCacheManager::find_related_role` does on success.
fn validate(g: &Graph) -> Option<RoleInfo> {
    let (related, _) = split_related_roles(&g.cache, &g.roots, vec![g.current.clone()]);
    related.first().and_then(|name| g.cache.get(name).cloned())
}

/// Resolves the effective roles, as `RoleCacheManager::find_enabled_related_roles` does.
fn effective(g: &Graph) -> Vec<RoleInfo> {
    let (related, _) = split_related_roles(&g.cache, &g.roots, g.secondary.clone());
    let mut enabled = vec![g.current.clone()];
    enabled.extend(related);
    find_all_related_roles(&g.cache, &enabled)
}

#[divan::bench(args = SIZES)]
fn flat_validate(b: divan::Bencher, n: usize) {
    let g = flat(n);
    b.bench(|| validate(black_box(&g)));
}

#[divan::bench(args = SIZES)]
fn flat_effective(b: divan::Bencher, n: usize) {
    let g = flat(n);
    b.bench(|| effective(black_box(&g)));
}

#[divan::bench(args = SIZES)]
fn tree_validate(b: divan::Bencher, n: usize) {
    let g = tree(n);
    b.bench(|| validate(black_box(&g)));
}

#[divan::bench(args = SIZES)]
fn tree_effective(b: divan::Bencher, n: usize) {
    let g = tree(n);
    b.bench(|| effective(black_box(&g)));
}
