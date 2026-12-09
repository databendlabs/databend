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

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;

use databend_common_meta_app::principal::RoleInfo;

use crate::BUILTIN_ROLE_ACCOUNT_ADMIN;
use crate::BUILTIN_ROLE_PUBLIC;

// An role can be granted with multiple roles, find all the related roles in a DFS manner
pub fn find_all_related_roles(
    cache: &HashMap<String, RoleInfo>,
    role_identities: &[String],
) -> Vec<RoleInfo> {
    // if it's ACCOUNT_ADMIN, return all roles.
    if role_identities.contains(&BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()) {
        return cache.iter().map(|(_, v)| v.clone()).collect();
    }
    // append PUBLIC role, since it's every role's child by default.
    let mut role_identities = role_identities.to_vec();
    role_identities.push(BUILTIN_ROLE_PUBLIC.to_string());
    // find all related roles by role_identities in a BFS manner.
    let mut visited: HashSet<String> = HashSet::new();
    let mut result: Vec<RoleInfo> = vec![];
    let mut q: VecDeque<String> = role_identities.iter().cloned().collect();
    while let Some(role_identity) = q.pop_front() {
        if visited.contains(&role_identity) {
            continue;
        }
        let cache_key = role_identity.to_string();
        visited.insert(role_identity);
        let role = match cache.get(&cache_key) {
            None => continue,
            Some(role) => role,
        };
        result.push(role.clone());
        for related_role in role.grants.roles() {
            q.push_back(related_role.to_owned());
        }
    }
    result
}

/// Splits `names` into the roles `find_all_related_roles(cache, role_identities)` returns and the
/// others, keeping their order, without cloning any `RoleInfo`.
pub fn split_related_roles(
    cache: &HashMap<String, RoleInfo>,
    role_identities: &[String],
    names: Vec<String>,
) -> (Vec<String>, Vec<String>) {
    if role_identities
        .iter()
        .any(|role| role == BUILTIN_ROLE_ACCOUNT_ADMIN)
    {
        return names.into_iter().partition(|name| cache.contains_key(name));
    }
    // Same traversal as `find_all_related_roles`, stopping once every name is found.
    let mut pending: HashSet<&str> = names
        .iter()
        .map(String::as_str)
        .filter(|name| cache.contains_key(*name))
        .collect();
    let mut visited: HashSet<&str> = HashSet::new();
    let mut q: VecDeque<&str> = role_identities
        .iter()
        .map(String::as_str)
        .chain([BUILTIN_ROLE_PUBLIC])
        .collect();
    while !pending.is_empty()
        && let Some(role_identity) = q.pop_front()
    {
        if !visited.insert(role_identity) {
            continue;
        }
        let Some(role) = cache.get(role_identity) else {
            continue;
        };
        pending.remove(role_identity);
        q.extend(role.grants.roles().iter().map(String::as_str));
    }
    names
        .into_iter()
        .partition(|name| cache.contains_key(name) && visited.contains(name.as_str()))
}
