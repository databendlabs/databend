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

use std::sync::Arc;

use opendal::Result;
use opendal::raw::Access;
use opendal::raw::AccessorInfo;
use opendal::raw::Layer;
use opendal::raw::LayeredAccess;
use opendal::raw::OpCopy;
use opendal::raw::OpCreateDir;
use opendal::raw::OpDelete;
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
use opendal::raw::normalize_root;
use opendal::raw::oio;

/// Views the directory `dir` of the inner storage as its root, for storage that has no root of
/// its own to set, such as memory.
#[derive(Clone, Debug)]
pub struct SubdirLayer {
    dir: Arc<str>,
}

impl SubdirLayer {
    pub fn new(dir: &str) -> Self {
        let dir = dir.trim_matches('/');
        SubdirLayer {
            dir: format!("{dir}/").into(),
        }
    }
}

impl<A: Access> Layer<A> for SubdirLayer {
    type LayeredAccess = SubdirAccessor<A>;

    fn layer(&self, inner: A) -> Self::LayeredAccess {
        let inner_info = inner.info();
        let root = normalize_root(&format!("{}{}", inner_info.root(), self.dir));
        let full_capability = inner_info.full_capability();
        let info = AccessorInfo::default();
        info.set_scheme(inner_info.scheme())
            .set_name(&inner_info.name())
            .set_root(&root)
            .set_native_capability(inner_info.native_capability())
            .update_full_capability(|_| full_capability);
        SubdirAccessor {
            inner,
            dir: self.dir.clone(),
            info: Arc::new(info),
        }
    }
}

#[derive(Debug)]
pub struct SubdirAccessor<A> {
    inner: A,
    dir: Arc<str>,
    info: Arc<AccessorInfo>,
}

fn join(dir: &str, path: &str) -> String {
    format!("{dir}{}", path.trim_start_matches('/'))
}

impl<A: Access> LayeredAccess for SubdirAccessor<A> {
    type Inner = A;
    type Reader = A::Reader;
    type Writer = A::Writer;
    type Lister = SubdirLister<A::Lister>;
    type Deleter = SubdirDeleter<A::Deleter>;

    fn inner(&self) -> &Self::Inner {
        &self.inner
    }

    fn info(&self) -> Arc<AccessorInfo> {
        self.info.clone()
    }

    async fn create_dir(&self, path: &str, args: OpCreateDir) -> Result<RpCreateDir> {
        self.inner.create_dir(&join(&self.dir, path), args).await
    }

    async fn read(&self, path: &str, args: OpRead) -> Result<(RpRead, Self::Reader)> {
        self.inner.read(&join(&self.dir, path), args).await
    }

    async fn write(&self, path: &str, args: OpWrite) -> Result<(RpWrite, Self::Writer)> {
        self.inner.write(&join(&self.dir, path), args).await
    }

    async fn copy(&self, from: &str, to: &str, args: OpCopy) -> Result<RpCopy> {
        let (from, to) = (join(&self.dir, from), join(&self.dir, to));
        self.inner.copy(&from, &to, args).await
    }

    async fn rename(&self, from: &str, to: &str, args: OpRename) -> Result<RpRename> {
        let (from, to) = (join(&self.dir, from), join(&self.dir, to));
        self.inner.rename(&from, &to, args).await
    }

    async fn stat(&self, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(&join(&self.dir, path), args).await
    }

    async fn delete(&self) -> Result<(RpDelete, Self::Deleter)> {
        let (rp, inner) = self.inner.delete().await?;
        Ok((rp, SubdirDeleter {
            inner,
            dir: self.dir.clone(),
        }))
    }

    async fn list(&self, path: &str, args: OpList) -> Result<(RpList, Self::Lister)> {
        let (rp, inner) = self.inner.list(&join(&self.dir, path), args).await?;
        Ok((rp, SubdirLister {
            inner,
            dir: self.dir.clone(),
        }))
    }

    async fn presign(&self, path: &str, args: OpPresign) -> Result<RpPresign> {
        self.inner.presign(&join(&self.dir, path), args).await
    }
}

pub struct SubdirLister<L> {
    inner: L,
    dir: Arc<str>,
}

impl<L: oio::List> oio::List for SubdirLister<L> {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let Some(mut entry) = self.inner.next().await? else {
            return Ok(None);
        };
        let path = entry.path().trim_start_matches('/');
        let path = match path.strip_prefix(&*self.dir) {
            Some("") => "/".to_string(),
            Some(path) => path.to_string(),
            None => path.to_string(),
        };
        entry.set_path(&path);
        Ok(Some(entry))
    }
}

pub struct SubdirDeleter<D> {
    inner: D,
    dir: Arc<str>,
}

impl<D: oio::Delete> oio::Delete for SubdirDeleter<D> {
    fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        self.inner.delete(&join(&self.dir, path), args)
    }

    async fn flush(&mut self) -> Result<usize> {
        self.inner.flush().await
    }
}

#[cfg(test)]
mod tests {
    use opendal::Operator;
    use opendal::services;

    use super::*;

    #[tokio::test]
    async fn subdir_layer_scopes_every_operation() -> Result<()> {
        let root = Operator::new(services::Memory::default())?.finish();
        root.write("t/data", "table").await?;
        let sub = root.clone().layer(SubdirLayer::new("/stage/internal/s/"));
        let other = root.clone().layer(SubdirLayer::new("/stage/internal/s2/"));
        assert_eq!(sub.info().root(), "/stage/internal/s/");
        assert_eq!(other.info().root(), "/stage/internal/s2/");
        assert_eq!(sub.info().scheme(), root.info().scheme());
        assert_eq!(
            format!("{:?}", sub.info().full_capability()),
            format!("{:?}", root.info().full_capability())
        );

        sub.write("a.csv", "1").await?;
        sub.write("d/b.csv", "2").await?;
        assert_eq!(root.read("stage/internal/s/a.csv").await?.to_vec(), b"1");
        assert_eq!(sub.read("d/b.csv").await?.to_vec(), b"2");
        assert!(sub.stat("t/data").await.is_err());

        let mut paths = sub
            .list_with("/")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect::<Vec<_>>();
        paths.sort();
        assert_eq!(paths, ["a.csv", "d/b.csv"]);

        sub.remove_all("/").await?;
        assert!(!root.exists("stage/internal/s/a.csv").await?);
        assert_eq!(root.read("t/data").await?.to_vec(), b"table");
        Ok(())
    }
}
