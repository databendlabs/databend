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

mod catalog;
mod client_session;
mod config;
mod connection;
mod data_mask;
mod data_share;
mod database;
mod datetime;
mod dictionary;
mod file_format;
mod id;
mod index;
mod least_visible_time;
mod lock;
mod mask_policy_table_id;
mod materialized_view;
mod owner;
mod ownership;
mod procedure;
mod refs;
mod role;
mod row_access_policy;
mod row_access_policy_table_id;
mod schema;
mod secondary_index;
mod segment_claim;
mod sequence;
mod stage;
mod table;
mod table_clone;
mod tag;
mod task;
mod tenant_quota;
mod tident;
mod token;
mod udf;
mod user;
mod vacuum_watermark;
