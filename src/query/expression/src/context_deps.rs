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

use std::fmt;
use std::ops::BitOr;
use std::ops::BitOrAssign;

/// Context of a query that a value may depend on besides the data it reads, such as the date
/// the query started on or the current user. Queries that agree on the context get the same
/// value, so a plan or a result built with it can be reused by them, keyed by the value of
/// each dependency. The SQL planner resolves those values from the query context.
///
/// A value that differs for every query, such as that of `now()` or `rand()`, depends on no
/// context that could key it, and is not described here.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ContextDeps(u32);

impl ContextDeps {
    pub const NONE: Self = Self(0);
    /// The date the query started on, in the session time zone, e.g. `today()`.
    pub const CURRENT_DATE: Self = Self(1 << 0);
    /// The session time zone, e.g. `timezone()`.
    pub const TIMEZONE: Self = Self(1 << 1);
    pub const CURRENT_CATALOG: Self = Self(1 << 2);
    pub const CURRENT_DATABASE: Self = Self(1 << 3);
    /// The version of the server, e.g. `version()`.
    pub const VERSION: Self = Self(1 << 4);
    pub const CONNECTION_ID: Self = Self(1 << 5);
    pub const CLIENT_SESSION_ID: Self = Self(1 << 6);
    /// The session variables, e.g. `$v`.
    pub const VARIABLES: Self = Self(1 << 7);
    pub const CURRENT_USER: Self = Self(1 << 8);
    pub const CURRENT_ROLE: Self = Self(1 << 9);
    /// The roles in effect, e.g. `is_role_in_session('r')`.
    pub const EFFECTIVE_ROLES: Self = Self(1 << 10);
    /// The roles the user may switch to, e.g. `current_available_roles()`.
    pub const AVAILABLE_ROLES: Self = Self(1 << 11);
    pub const TENANT: Self = Self(1 << 12);

    const NAMED: [(Self, &'static str); 13] = [
        (Self::CURRENT_DATE, "current_date"),
        (Self::TIMEZONE, "timezone"),
        (Self::CURRENT_CATALOG, "current_catalog"),
        (Self::CURRENT_DATABASE, "current_database"),
        (Self::VERSION, "version"),
        (Self::CONNECTION_ID, "connection_id"),
        (Self::CLIENT_SESSION_ID, "client_session_id"),
        (Self::VARIABLES, "variables"),
        (Self::CURRENT_USER, "current_user"),
        (Self::CURRENT_ROLE, "current_role"),
        (Self::EFFECTIVE_ROLES, "effective_roles"),
        (Self::AVAILABLE_ROLES, "available_roles"),
        (Self::TENANT, "tenant"),
    ];

    pub(crate) const fn bits(self) -> u32 {
        self.0
    }

    pub(crate) const fn from_bits(bits: u32) -> Self {
        Self(bits)
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Each dependency, one at a time, with its name, in a fixed order.
    pub fn iter(self) -> impl Iterator<Item = (Self, &'static str)> {
        Self::NAMED
            .into_iter()
            .filter(move |(dep, _)| self.contains(*dep))
    }
}

impl BitOr for ContextDeps {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitOrAssign for ContextDeps {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl fmt::Debug for ContextDeps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.iter().map(|(_, name)| name))
            .finish()
    }
}
