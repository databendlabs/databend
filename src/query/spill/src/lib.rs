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

//! Moves blocks out of memory to spill storage and back.
//!
//! An operator decides which blocks to write and when, and holds the [`SpilledBlock`]s it reads
//! back. [`Spiller`] encodes blocks as bytes and decodes them. [`SpillStore`] stores the bytes of
//! all queries in objects and reads them.

mod encoding;
mod profile;
mod read_ahead;
mod spiller;
mod store;

pub use profile::record_read_profile;
pub use profile::record_write_profile;
pub use spiller::SpillQuery;
pub use spiller::SpilledBlock;
pub use spiller::SpilledBlockReader;
pub use spiller::Spiller;
pub use store::SpillStore;
pub use store::SpillTarget;
