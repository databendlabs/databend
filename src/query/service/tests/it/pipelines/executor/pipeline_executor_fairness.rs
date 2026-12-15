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

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::basic::create_resize_item;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::processors::AsyncAccumulatingTransform;
use databend_common_pipeline_transforms::processors::AsyncAccumulatingTransformer;
use databend_common_pipeline_transforms::processors::TransformDummy;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::QueryPipelineExecutor;
use databend_query::test_kits::TestFixture;

fn executor_settings(name: &str, max_threads: usize) -> ExecutorSettings {
    ExecutorSettings {
        query_id: Arc::new(name.to_string()),
        max_execute_time_in_seconds: Duration::from_secs(10),
        max_threads: max_threads as u64,
        executor_node_id: "node-0".to_string(),
        perf_event_groups: vec![],
    }
}

struct SyncBlockSource {
    output: Arc<OutputPort>,
    remaining: usize,
    sleep_ms: u64,
    row_tag: usize,
    fail_after: Option<usize>,
    produced: usize,
    produced_counter: Arc<AtomicUsize>,
    ready: Option<DataBlock>,
}

impl SyncBlockSource {
    fn item(
        remaining: usize,
        sleep_ms: u64,
        fail_after: Option<usize>,
        produced_counter: Arc<AtomicUsize>,
    ) -> PipeItem {
        let output = OutputPort::create();
        PipeItem::create(
            ProcessorPtr::create(Box::new(Self {
                output: output.clone(),
                remaining,
                sleep_ms,
                row_tag: 1,
                fail_after,
                produced: 0,
                produced_counter,
                ready: None,
            })),
            vec![],
            vec![output],
        )
    }
}

#[async_trait::async_trait]
impl Processor for SyncBlockSource {
    fn name(&self) -> String {
        "SyncBlockSource".to_string()
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        if let Some(b) = self.ready.take() {
            self.output.push_data(Ok(b));
            return Ok(Event::NeedConsume);
        }
        if self.remaining == 0 {
            self.output.finish();
            return Ok(Event::Finished);
        }
        Ok(Event::Sync)
    }
    fn process(&mut self) -> Result<()> {
        if self.sleep_ms > 0 {
            let deadline = std::time::Instant::now() + Duration::from_millis(self.sleep_ms);
            while std::time::Instant::now() < deadline {
                std::thread::yield_now();
            }
        }
        if self.fail_after.is_some_and(|n| self.produced >= n) {
            return Err(ErrorCode::Internal("injected sync failure"));
        }
        self.remaining -= 1;
        self.produced += 1;
        self.produced_counter.fetch_add(1, Ordering::SeqCst);
        self.ready = Some(DataBlock::new(vec![], self.row_tag));
        Ok(())
    }
}

struct AsyncChannelSource {
    output: Arc<OutputPort>,
    rx: async_channel::Receiver<Result<DataBlock>>,
    pending: Option<DataBlock>,
    finished: bool,
}

impl AsyncChannelSource {
    fn spawn_item(blocks: usize, cap: usize, inject_err: Option<&'static str>) -> PipeItem {
        let prefill = cap >= blocks + usize::from(inject_err.is_some());
        let (tx, rx) = async_channel::bounded(cap.max(1));
        if prefill {
            for _ in 0..blocks {
                tx.try_send(Ok(DataBlock::new(vec![], 2))).unwrap();
            }
            if let Some(msg) = inject_err {
                tx.try_send(Err(ErrorCode::Internal(msg))).unwrap();
            }
            drop(tx);
        } else {
            GlobalIORuntime::instance().spawn(async move {
                for _ in 0..blocks {
                    if tx.send(Ok(DataBlock::new(vec![], 2))).await.is_err() {
                        return;
                    }
                }
                if let Some(msg) = inject_err {
                    let _ = tx.send(Err(ErrorCode::Internal(msg))).await;
                }
            });
        }
        let output = OutputPort::create();
        PipeItem::create(
            ProcessorPtr::create(Box::new(Self {
                output: output.clone(),
                rx,
                pending: None,
                finished: false,
            })),
            vec![],
            vec![output],
        )
    }
}

#[async_trait::async_trait]
impl Processor for AsyncChannelSource {
    fn name(&self) -> String {
        "AsyncChannelSource".to_string()
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() || self.finished {
            self.output.finish();
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        if let Some(b) = self.pending.take() {
            self.output.push_data(Ok(b));
        }
        Ok(Event::Async)
    }
    async fn async_process(&mut self) -> Result<()> {
        tokio::task::yield_now().await;
        match self.rx.recv().await {
            Ok(res) => self.pending = Some(res?),
            Err(_) => self.finished = true,
        }
        Ok(())
    }
}

enum PassthroughMode {
    AsyncAll,
    SyncRemoteOnly,
}

struct ModePassthrough {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    mode: PassthroughMode,
    pending: Option<DataBlock>,
    ready: Option<DataBlock>,
}

impl ModePassthrough {
    fn item(mode: PassthroughMode) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        PipeItem::create(
            ProcessorPtr::create(Box::new(Self {
                input: input.clone(),
                output: output.clone(),
                mode,
                pending: None,
                ready: None,
            })),
            vec![input],
            vec![output],
        )
    }
}

#[async_trait::async_trait]
impl Processor for ModePassthrough {
    fn name(&self) -> String {
        "ModePassthrough".to_string()
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if let Some(b) = self.ready.take() {
            if self.output.can_push() {
                self.output.push_data(Ok(b));
            } else {
                self.ready = Some(b);
            }
            return Ok(Event::NeedConsume);
        }
        if self.pending.is_some() {
            return Ok(match self.mode {
                PassthroughMode::AsyncAll => Event::Async,
                PassthroughMode::SyncRemoteOnly => Event::Sync,
            });
        }
        if self.input.has_data() {
            let b = self.input.pull_data().unwrap()?;
            return match self.mode {
                PassthroughMode::AsyncAll => {
                    self.pending = Some(b);
                    Ok(Event::Async)
                }
                PassthroughMode::SyncRemoteOnly if b.num_rows() == 2 => {
                    self.pending = Some(b);
                    Ok(Event::Sync)
                }
                PassthroughMode::SyncRemoteOnly => {
                    if self.output.can_push() {
                        self.output.push_data(Ok(b));
                    } else {
                        self.ready = Some(b);
                    }
                    Ok(Event::NeedConsume)
                }
            };
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }
    fn process(&mut self) -> Result<()> {
        self.ready = self.pending.take();
        Ok(())
    }
    async fn async_process(&mut self) -> Result<()> {
        let b = self.pending.take().unwrap();
        tokio::task::yield_now().await;
        self.ready = Some(b);
        Ok(())
    }
}

struct SyncAgg {
    local_done: Arc<AtomicUsize>,
    local_total: usize,
    local_seen: usize,
    remote_seen: usize,
    remote_total: Arc<AtomicUsize>,
    remote_before_local_half: Arc<AtomicUsize>,
    finished_total: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl AsyncAccumulatingTransform for SyncAgg {
    const NAME: &'static str = "TestSyncAgg";
    const SYNC_TRANSFORM: bool = true;

    fn transform_sync(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
        if data.num_rows() == 2 {
            self.remote_seen += 1;
            self.remote_total.fetch_add(1, Ordering::SeqCst);
            if self.local_done.load(Ordering::SeqCst) < self.local_total / 2 {
                self.remote_before_local_half.fetch_add(1, Ordering::SeqCst);
            }
        } else {
            self.local_seen += 1;
        }
        Ok(None)
    }

    async fn transform(&mut self, data: DataBlock) -> Result<Option<DataBlock>> {
        self.transform_sync(data)
    }

    async fn on_finish(&mut self, _output: bool) -> Result<Option<DataBlock>> {
        tokio::task::yield_now().await;
        let total = self.local_seen + self.remote_seen;
        self.finished_total.store(total, Ordering::SeqCst);
        Ok(Some(DataBlock::new(vec![], total)))
    }
}

struct DrainSink {
    input: Arc<InputPort>,
    limit: Option<usize>,
    received: Arc<AtomicUsize>,
    local_seen: Option<Arc<AtomicUsize>>,
    async_seen: Option<Arc<AtomicUsize>>,
    sync_before_async_cap: Option<(usize, Arc<AtomicUsize>)>,
}

impl DrainSink {
    fn pipe(limit: Option<usize>, received: Arc<AtomicUsize>) -> Pipe {
        let input = InputPort::create();
        Pipe::create(1, 0, vec![PipeItem::create(
            ProcessorPtr::create(Box::new(Self {
                input: input.clone(),
                limit,
                received,
                local_seen: None,
                async_seen: None,
                sync_before_async_cap: None,
            })),
            vec![input],
            vec![],
        )])
    }
}

#[async_trait::async_trait]
impl Processor for DrainSink {
    fn name(&self) -> String {
        "DrainSink".to_string()
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
    fn event(&mut self) -> Result<Event> {
        if let Some(lim) = self.limit
            && self.received.load(Ordering::SeqCst) >= lim
        {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if self.input.has_data() {
            let block = self.input.pull_data().unwrap()?;
            let n = self.received.fetch_add(1, Ordering::SeqCst) + 1;
            if block.num_rows() == 1 {
                if let Some(c) = &self.local_seen {
                    c.fetch_add(1, Ordering::SeqCst);
                }
                if let Some((cap, sync_early)) = &self.sync_before_async_cap
                    && let Some(a) = &self.async_seen
                    && a.load(Ordering::SeqCst) < *cap
                {
                    sync_early.fetch_add(1, Ordering::SeqCst);
                }
            } else if block.num_rows() == 2
                && let Some(c) = &self.async_seen
            {
                c.fetch_add(1, Ordering::SeqCst);
            }
            if let Some(lim) = self.limit
                && n >= lim
            {
                self.input.finish();
                return Ok(Event::Finished);
            }
            self.input.set_need_data();
            return Ok(Event::NeedData);
        }
        if self.input.is_finished() {
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }
}

fn sync_agg_pipe(agg: SyncAgg) -> Pipe {
    let i = InputPort::create();
    let o = OutputPort::create();
    Pipe::create(1, 1, vec![PipeItem::create(
        ProcessorPtr::create(AsyncAccumulatingTransformer::create(
            i.clone(),
            o.clone(),
            agg,
        )),
        vec![i],
        vec![o],
    )])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cow_merge_exchange_sync_aggregator_and_collapsed_ports() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let (threads, upload_width, local_per_thread) = (4usize, 16usize, 25usize);
    let local_total = threads * local_per_thread;
    let (remote_sources, remote_per_source) = (3usize, 60usize);
    let expected_remote = remote_sources * remote_per_source;

    let local_done = Arc::new(AtomicUsize::new(0));
    let remote_total = Arc::new(AtomicUsize::new(0));
    let remote_before_local_half = Arc::new(AtomicUsize::new(0));
    let finished_total = Arc::new(AtomicUsize::new(0));

    let local_sources = (0..threads)
        .map(|_| SyncBlockSource::item(local_per_thread, 3, None, local_done.clone()))
        .collect();
    let uploads = (0..upload_width)
        .map(|_| ModePassthrough::item(PassthroughMode::AsyncAll))
        .collect();

    let mut pipeline = Pipeline::create();
    pipeline.add_pipe(Pipe::create(0, threads, local_sources));
    pipeline.add_pipe(Pipe::create(threads, upload_width, vec![
        create_resize_item(threads, upload_width),
    ]));
    pipeline.add_pipe(Pipe::create(upload_width, upload_width, uploads));
    pipeline.add_pipe(Pipe::create(upload_width, 1, vec![create_resize_item(
        upload_width,
        1,
    )]));

    let dummy_in = InputPort::create();
    let dummy_out = OutputPort::create();
    let mut merge_items = vec![PipeItem::create(
        TransformDummy::create(dummy_in.clone(), dummy_out.clone()),
        vec![dummy_in],
        vec![dummy_out],
    )];
    merge_items.extend(
        (0..remote_sources).map(|_| {
            AsyncChannelSource::spawn_item(remote_per_source, remote_per_source + 1, None)
        }),
    );
    pipeline.add_pipe(Pipe::create(1, 1 + remote_sources, merge_items));

    let desers = (0..=remote_sources)
        .map(|_| ModePassthrough::item(PassthroughMode::SyncRemoteOnly))
        .collect();
    pipeline.add_pipe(Pipe::create(1 + remote_sources, 1 + remote_sources, desers));
    pipeline.add_pipe(Pipe::create(1 + remote_sources, 1, vec![
        create_resize_item(1 + remote_sources, 1),
    ]));
    pipeline.add_pipe(sync_agg_pipe(SyncAgg {
        local_done,
        local_total,
        local_seen: 0,
        remote_seen: 0,
        remote_total: remote_total.clone(),
        remote_before_local_half: remote_before_local_half.clone(),
        finished_total: finished_total.clone(),
    }));

    let sink_received = Arc::new(AtomicUsize::new(0));
    pipeline.add_pipe(DrainSink::pipe(None, sink_received.clone()));
    pipeline.set_max_threads(threads);

    QueryPipelineExecutor::create(pipeline, executor_settings("cow_merge_fairness", threads))?
        .execute()?;

    let drained_early = remote_before_local_half.load(Ordering::SeqCst);
    assert_eq!(remote_total.load(Ordering::SeqCst), expected_remote);
    assert_eq!(
        finished_total.load(Ordering::SeqCst),
        local_total + expected_remote
    );
    assert_eq!(sink_received.load(Ordering::SeqCst), 1);
    assert!(
        drained_early >= remote_sources,
        "remote blocks should interleave while saturated local sync CoW is still in its first half, got {drained_early}/{expected_remote}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_single_thread_mixed_sync_and_async_no_hang() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let (local_total, expected_remote) = (20usize, 100usize);
    let local_done = Arc::new(AtomicUsize::new(0));
    let remote_total = Arc::new(AtomicUsize::new(0));
    let remote_before_local_half = Arc::new(AtomicUsize::new(0));
    let finished_total = Arc::new(AtomicUsize::new(0));

    let mut pipeline = Pipeline::create();
    pipeline.add_pipe(Pipe::create(0, 2, vec![
        SyncBlockSource::item(local_total, 5, None, local_done.clone()),
        AsyncChannelSource::spawn_item(expected_remote, 1, None),
    ]));
    pipeline.add_pipe(Pipe::create(2, 1, vec![create_resize_item(2, 1)]));
    pipeline.add_pipe(sync_agg_pipe(SyncAgg {
        local_done,
        local_total,
        local_seen: 0,
        remote_seen: 0,
        remote_total: remote_total.clone(),
        remote_before_local_half: remote_before_local_half.clone(),
        finished_total: finished_total.clone(),
    }));
    let sink_received = Arc::new(AtomicUsize::new(0));
    pipeline.add_pipe(DrainSink::pipe(None, sink_received.clone()));
    pipeline.set_max_threads(1);

    QueryPipelineExecutor::create(pipeline, executor_settings("single_thread_no_hang", 1))?
        .execute()?;

    assert_eq!(remote_total.load(Ordering::SeqCst), expected_remote);
    assert_eq!(
        finished_total.load(Ordering::SeqCst),
        local_total + expected_remote
    );
    assert_eq!(sink_received.load(Ordering::SeqCst), 1);
    let early = remote_before_local_half.load(Ordering::SeqCst);
    assert!(
        early >= local_total / 4,
        "single-thread executor starved async source: only {early} drained before local half {}",
        local_total / 2
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_heavy_async_stream_does_not_starve_sync_branch() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let (async_blocks, sync_blocks) = (400usize, 40usize);
    let local_seen = Arc::new(AtomicUsize::new(0));
    let async_seen = Arc::new(AtomicUsize::new(0));
    let sync_early = Arc::new(AtomicUsize::new(0));
    let received = Arc::new(AtomicUsize::new(0));

    let mut pipeline = Pipeline::create();
    pipeline.add_pipe(Pipe::create(0, 2, vec![
        SyncBlockSource::item(sync_blocks, 0, None, Arc::new(AtomicUsize::new(0))),
        AsyncChannelSource::spawn_item(async_blocks, async_blocks + 1, None),
    ]));
    // Chain an inline Event::Sync operator after the async stream (mirroring
    // ExchangeSourceReader -> TransformExchangeDeserializer) to verify local sync
    // chaining does not reset `consecutive_async_tasks` and starve global sync tasks.
    pipeline.add_pipe(Pipe::create(2, 2, vec![
        ModePassthrough::item(PassthroughMode::SyncRemoteOnly),
        ModePassthrough::item(PassthroughMode::SyncRemoteOnly),
    ]));
    pipeline.add_pipe(Pipe::create(2, 1, vec![create_resize_item(2, 1)]));

    let sink_in = InputPort::create();
    pipeline.add_pipe(Pipe::create(1, 0, vec![PipeItem::create(
        ProcessorPtr::create(Box::new(DrainSink {
            input: sink_in.clone(),
            limit: None,
            received: received.clone(),
            local_seen: Some(local_seen.clone()),
            async_seen: Some(async_seen.clone()),
            sync_before_async_cap: Some((async_blocks * 4 / 5, sync_early.clone())),
        })),
        vec![sink_in],
        vec![],
    )]));
    pipeline.set_max_threads(1);

    QueryPipelineExecutor::create(pipeline, executor_settings("heavy_async_fairness", 1))?
        .execute()?;

    assert_eq!(local_seen.load(Ordering::SeqCst), sync_blocks);
    assert_eq!(async_seen.load(Ordering::SeqCst), async_blocks);
    assert_eq!(received.load(Ordering::SeqCst), sync_blocks + async_blocks);
    assert!(
        sync_early.load(Ordering::SeqCst) > 0,
        "sync branch was starved until heavy async stream drained"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sync_and_async_errors_and_early_finish_no_hang() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    // 1) Sync failure while async stream is active.
    let mut p1 = Pipeline::create();
    p1.add_pipe(Pipe::create(0, 2, vec![
        SyncBlockSource::item(50, 5, Some(2), Arc::new(AtomicUsize::new(0))),
        AsyncChannelSource::spawn_item(200, 1, None),
    ]));
    p1.add_pipe(Pipe::create(2, 1, vec![create_resize_item(2, 1)]));
    p1.add_pipe(DrainSink::pipe(None, Arc::new(AtomicUsize::new(0))));
    p1.set_max_threads(2);
    let err1 = QueryPipelineExecutor::create(p1, executor_settings("err_sync", 2))?
        .execute()
        .unwrap_err();
    assert!(
        err1.message().contains("injected sync failure"),
        "got {err1}"
    );

    // 2) Async failure while sync threads are saturated.
    let mut p2 = Pipeline::create();
    p2.add_pipe(Pipe::create(0, 3, vec![
        SyncBlockSource::item(100, 10, None, Arc::new(AtomicUsize::new(0))),
        SyncBlockSource::item(100, 10, None, Arc::new(AtomicUsize::new(0))),
        AsyncChannelSource::spawn_item(1, 1, Some("injected async failure")),
    ]));
    p2.add_pipe(Pipe::create(3, 1, vec![create_resize_item(3, 1)]));
    p2.add_pipe(DrainSink::pipe(None, Arc::new(AtomicUsize::new(0))));
    p2.set_max_threads(2);
    let err2 = QueryPipelineExecutor::create(p2, executor_settings("err_async", 2))?
        .execute()
        .unwrap_err();
    assert!(
        err2.message().contains("injected async failure"),
        "got {err2}"
    );

    // 3) Early LIMIT-style sink finish cancels both sync and async sources cleanly.
    let mut p3 = Pipeline::create();
    p3.add_pipe(Pipe::create(0, 3, vec![
        SyncBlockSource::item(200, 10, None, Arc::new(AtomicUsize::new(0))),
        SyncBlockSource::item(200, 10, None, Arc::new(AtomicUsize::new(0))),
        AsyncChannelSource::spawn_item(500, 1, None),
    ]));
    p3.add_pipe(Pipe::create(3, 1, vec![create_resize_item(3, 1)]));
    let received = Arc::new(AtomicUsize::new(0));
    p3.add_pipe(DrainSink::pipe(Some(10), received.clone()));
    p3.set_max_threads(2);
    QueryPipelineExecutor::create(p3, executor_settings("early_limit", 2))?.execute()?;
    assert_eq!(received.load(Ordering::SeqCst), 10);

    Ok(())
}
