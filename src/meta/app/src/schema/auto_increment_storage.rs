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

pub use kvapi_impl::AutoIncrementStorageRsc;
pub use kvapi_impl::AutoIncrementStorageValue;
pub use kvapi_impl::TempAutoIncrementStorageRsc;

use crate::principal::AutoIncrementKey;
use crate::principal::TempAutoIncrementKey;
use crate::tenant_key::ident::TIdent;

/// Defines the meta-service key for sequence.
pub type AutoIncrementStorageIdent = TIdent<AutoIncrementStorageRsc, AutoIncrementKey>;

/// Defines the meta-service key for the counter of a temporary table AUTOINCREMENT column.
pub type TempAutoIncrementStorageIdent = TIdent<TempAutoIncrementStorageRsc, TempAutoIncrementKey>;

mod kvapi_impl {

    use crate::tenant_key::resource::TenantResource;
    use crate::value_id::ValueId;

    /// Defines the storage for autoincrement generator.
    ///
    /// [`AutoIncrementStorageRsc`] like ['SequenceStorageRsc'] just stores the metadata of autoincrement but not the counter.
    /// This key stores the counter for the autoincrement name.
    pub struct AutoIncrementStorageRsc;
    impl TenantResource for AutoIncrementStorageRsc {
        const PREFIX: &'static str = "__fd_autoincrement_storage";
        const HAS_TENANT: bool = true;
        type ValueType = ValueId<AutoIncrementStorageValue>;
    }

    pub struct AutoIncrementStorageValue;

    /// Stores the counter of an AUTOINCREMENT column of a temporary table.
    ///
    /// Unlike [`AutoIncrementStorageRsc`], creating the table does not write the start value.
    /// The counter holds the distance already handed out from the start.
    pub struct TempAutoIncrementStorageRsc;
    impl TenantResource for TempAutoIncrementStorageRsc {
        const PREFIX: &'static str = "__fd_temp_autoincrement_storage";
        const HAS_TENANT: bool = true;
        type ValueType = ValueId<AutoIncrementStorageValue>;
    }
}

#[cfg(test)]
mod tests {

    use databend_meta_client::kvapi::testing::assert_round_trip;

    use crate::principal::AutoIncrementKey;
    use crate::principal::TempAutoIncrementKey;
    use crate::schema::auto_increment_storage::AutoIncrementStorageIdent;
    use crate::schema::auto_increment_storage::TempAutoIncrementStorageIdent;
    use crate::tenant::Tenant;

    #[test]
    fn test_auto_increment_storage_ident() {
        let tenant = Tenant::new_literal("dummy");
        let key = AutoIncrementKey::new(0, 3);
        let ident = AutoIncrementStorageIdent::new_generic(tenant, key);
        assert_round_trip(ident, "__fd_autoincrement_storage/dummy/0/3");
    }

    #[test]
    fn test_temp_auto_increment_storage_ident() {
        let tenant = Tenant::new_literal("dummy");
        let key = TempAutoIncrementKey::new("dummy/root/session-1", 7, 3);
        let ident = TempAutoIncrementStorageIdent::new_generic(tenant, key);
        assert_round_trip(
            ident,
            "__fd_temp_autoincrement_storage/dummy/dummy%2froot%2fsession%2d1/7/3",
        );
    }
}
