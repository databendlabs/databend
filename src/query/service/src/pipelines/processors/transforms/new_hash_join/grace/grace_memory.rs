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

use crate::pipelines::processors::transforms::InnerHashJoin;
use crate::pipelines::processors::transforms::Join;
use crate::pipelines::processors::transforms::memory::AntiLeftHashJoin;
use crate::pipelines::processors::transforms::memory::LeftMarkHashJoin;
use crate::pipelines::processors::transforms::memory::OuterFullHashJoin;
use crate::pipelines::processors::transforms::memory::OuterLeftHashJoin;
use crate::pipelines::processors::transforms::memory::OuterRightHashJoin;
use crate::pipelines::processors::transforms::memory::RightMarkHashJoin;
use crate::pipelines::processors::transforms::memory::RightSemiAntiHashJoin;
use crate::pipelines::processors::transforms::memory::SemiLeftHashJoin;

pub trait GraceMemoryJoin: Join {
    fn reset_memory(&mut self);
}

impl GraceMemoryJoin for InnerHashJoin {
    fn reset_memory(&mut self) {
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for OuterLeftHashJoin {
    fn reset_memory(&mut self) {
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for SemiLeftHashJoin {
    fn reset_memory(&mut self) {
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for AntiLeftHashJoin {
    fn reset_memory(&mut self) {
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for OuterRightHashJoin {
    fn reset_memory(&mut self) {
        self.finished = false;
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for OuterFullHashJoin {
    fn reset_memory(&mut self) {
        self.finished = false;
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for LeftMarkHashJoin {
    fn reset_memory(&mut self) {
        self.finished = false;
        self.basic_hash_join.reset();
    }
}

impl GraceMemoryJoin for RightMarkHashJoin {
    fn reset_memory(&mut self) {
        self.basic_hash_join.reset();
    }
}

impl<const MATCH_FLAG: u8> GraceMemoryJoin for RightSemiAntiHashJoin<MATCH_FLAG> {
    fn reset_memory(&mut self) {
        self.finished = false;
        self.basic_hash_join.reset();
    }
}
