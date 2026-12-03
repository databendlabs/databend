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

use enumflags2::BitFlags;
use enumflags2::bitflags;

/// Context of a query that a value may depend on besides the data it reads, such as the date
/// the query started on or the current user. Queries that agree on the context get the same
/// value, so a plan or a result built with it can be reused by them, keyed by the value of
/// each dependency. The SQL planner resolves those values from the query context.
///
/// A value that differs for every query, such as that of `now()` or `rand()`, depends on no
/// context that could key it, and is not described here.
#[bitflags]
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ContextDep {
    /// The date the query started on, in the session time zone, e.g. `today()`.
    CurrentDate = 1 << 0,
    /// The session time zone, e.g. `timezone()`.
    Timezone = 1 << 1,
    CurrentCatalog = 1 << 2,
    CurrentDatabase = 1 << 3,
    /// The version of the server, e.g. `version()`.
    Version = 1 << 4,
    ConnectionId = 1 << 5,
    ClientSessionId = 1 << 6,
    /// The session variables, e.g. `$v`.
    Variables = 1 << 7,
    CurrentUser = 1 << 8,
    CurrentRole = 1 << 9,
    /// The roles in effect, e.g. `is_role_in_session('r')`.
    EffectiveRoles = 1 << 10,
    /// The roles the user may switch to, e.g. `current_available_roles()`.
    AvailableRoles = 1 << 11,
    Tenant = 1 << 12,
}

/// A set of `ContextDep`.
pub type ContextDeps = BitFlags<ContextDep>;

impl ContextDep {
    pub fn name(self) -> &'static str {
        match self {
            ContextDep::CurrentDate => "current_date",
            ContextDep::Timezone => "timezone",
            ContextDep::CurrentCatalog => "current_catalog",
            ContextDep::CurrentDatabase => "current_database",
            ContextDep::Version => "version",
            ContextDep::ConnectionId => "connection_id",
            ContextDep::ClientSessionId => "client_session_id",
            ContextDep::Variables => "variables",
            ContextDep::CurrentUser => "current_user",
            ContextDep::CurrentRole => "current_role",
            ContextDep::EffectiveRoles => "effective_roles",
            ContextDep::AvailableRoles => "available_roles",
            ContextDep::Tenant => "tenant",
        }
    }
}
