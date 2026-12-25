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

use opendal::Error;
use opendal::ErrorKind;
use opendal::Operator;
use opendal::Result;
use opendal::raw::Access;
use opendal::raw::Layer;
use opendal::raw::LayeredAccess;
use opendal::raw::OpCopy;
use opendal::raw::OpCreateDir;
use opendal::raw::OpList;
use opendal::raw::OpPresign;
use opendal::raw::OpRead;
use opendal::raw::OpRename;
use opendal::raw::OpStat;
use opendal::raw::OpWrite;
use opendal::raw::RpCopy;
use opendal::raw::RpCreateDir;
use opendal::raw::RpDelete;
use opendal::raw::RpList;
use opendal::raw::RpPresign;
use opendal::raw::RpRead;
use opendal::raw::RpRename;
use opendal::raw::RpStat;
use opendal::raw::RpWrite;
use opendal::services;

pub(crate) const FS_UNSUPPORTED: &str =
    "local filesystem storage (fs) is not supported, use object storage such as s3";

/// An operator for `StorageParams::Fs` left in old meta, so the objects that refer to it can
/// still be loaded and dropped. Every I/O fails.
pub fn init_unsupported_fs_operator() -> Result<Operator> {
    Ok(Operator::new(services::Memory::default())?
        .layer(UnsupportedFsLayer)
        .finish())
}

fn unsupported<T>() -> Result<T> {
    Err(Error::new(ErrorKind::Unsupported, FS_UNSUPPORTED))
}

struct UnsupportedFsLayer;

impl<A: Access> Layer<A> for UnsupportedFsLayer {
    type LayeredAccess = UnsupportedFsAccessor<A>;

    fn layer(&self, inner: A) -> Self::LayeredAccess {
        UnsupportedFsAccessor { inner }
    }
}

#[derive(Debug)]
struct UnsupportedFsAccessor<A> {
    inner: A,
}

impl<A: Access> LayeredAccess for UnsupportedFsAccessor<A> {
    type Inner = A;
    type Reader = A::Reader;
    type Writer = A::Writer;
    type Lister = A::Lister;
    type Deleter = A::Deleter;

    fn inner(&self) -> &Self::Inner {
        &self.inner
    }

    async fn create_dir(&self, _: &str, _: OpCreateDir) -> Result<RpCreateDir> {
        unsupported()
    }

    async fn read(&self, _: &str, _: OpRead) -> Result<(RpRead, Self::Reader)> {
        unsupported()
    }

    async fn write(&self, _: &str, _: OpWrite) -> Result<(RpWrite, Self::Writer)> {
        unsupported()
    }

    async fn copy(&self, _: &str, _: &str, _: OpCopy) -> Result<RpCopy> {
        unsupported()
    }

    async fn rename(&self, _: &str, _: &str, _: OpRename) -> Result<RpRename> {
        unsupported()
    }

    async fn stat(&self, _: &str, _: OpStat) -> Result<RpStat> {
        unsupported()
    }

    async fn delete(&self) -> Result<(RpDelete, Self::Deleter)> {
        unsupported()
    }

    async fn list(&self, _: &str, _: OpList) -> Result<(RpList, Self::Lister)> {
        unsupported()
    }

    async fn presign(&self, _: &str, _: OpPresign) -> Result<RpPresign> {
        unsupported()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unsupported_fs_operator_rejects_io() -> Result<()> {
        let op = init_unsupported_fs_operator()?;
        let errors = [
            op.read("a").await.unwrap_err(),
            op.write("a", "x").await.unwrap_err(),
            op.stat("a").await.unwrap_err(),
            op.list("/").await.unwrap_err(),
            op.delete("a").await.unwrap_err(),
            op.create_dir("d/").await.unwrap_err(),
        ];
        for err in errors {
            assert_eq!(err.kind(), ErrorKind::Unsupported);
            assert!(err.to_string().contains(FS_UNSUPPORTED), "{err}");
        }
        Ok(())
    }
}
