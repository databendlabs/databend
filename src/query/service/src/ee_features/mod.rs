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

pub mod attach_table;
pub mod resources_management;
pub mod stream;
pub mod table_ref;

pub use attach_table::AttachTableHandler;
pub use attach_table::get_attach_table_handler;
pub use attach_table::set_attach_table_handler;
pub use resources_management::DummyResourcesManagement;
pub use resources_management::ResourcesManagement;
pub use stream::StreamHandler;
pub use stream::get_stream_handler;
pub use stream::set_stream_handler;
pub use table_ref::TableRefHandler;
pub use table_ref::get_table_ref_handler;
pub use table_ref::set_table_ref_handler;
