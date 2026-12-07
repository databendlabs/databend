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

#![allow(clippy::arc_with_non_send_sync)]
#![allow(clippy::uninlined_format_args)]
#![allow(clippy::ptr_arg)]
#![allow(clippy::type_complexity)]
#![allow(internal_features)]
#![allow(clippy::collapsible_if)]
#![allow(clippy::unnecessary_unwrap)]
#![allow(incomplete_features)]
#![feature(deref_patterns)]
extern crate core;

mod convert_timezone;
pub mod date_arithmetic;
pub mod date_conversion;
mod date_extract;
mod date_format;
mod date_round;
mod date_time_slice;
mod fixed_offset;
mod timestamp_ntz;
mod timezone_arg;

pub use timezone_arg::TIMEZONE_ARGUMENT_FUNCTIONS;

pub mod datetime;
pub mod interval;
