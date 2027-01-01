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

use async_trait::async_trait;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;

use crate::core::Event;
use crate::core::InputPort;
use crate::core::Processor;

/// Sink with multiple inputs.
///
/// `on_start` and `on_finish` run on the IO runtime. `consume` and `finish` run on the query
/// workers, for the CPU work.
#[async_trait]
pub trait AsyncMpscSink: Send {
    const NAME: &'static str;

    #[async_backtrace::framed]
    async fn on_start(&mut self) -> Result<()> {
        Ok(())
    }

    #[async_backtrace::framed]
    async fn on_finish(&mut self) -> Result<()> {
        Ok(())
    }

    /// Returns whether the sink needs no more blocks.
    fn consume(&mut self, data_block: DataBlock) -> Result<bool>;

    /// Called once after the last block, before `on_finish`.
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

pub struct AsyncMpscSinker<T: AsyncMpscSink + 'static> {
    inner: T,
    finished: bool,
    inputs: Vec<Arc<InputPort>>,
    input_data: Option<DataBlock>,

    cur_input_index: usize,
    called_on_start: bool,
    called_finish: bool,
    called_on_finish: bool,
}

impl<T: AsyncMpscSink + 'static> AsyncMpscSinker<T> {
    pub fn create(inputs: Vec<Arc<InputPort>>, inner: T) -> Box<dyn Processor> {
        Box::new(AsyncMpscSinker {
            inner,
            inputs,
            finished: false,
            input_data: None,
            cur_input_index: 0,
            called_on_start: false,
            called_finish: false,
            called_on_finish: false,
        })
    }

    fn get_current_input(&mut self) -> Option<Arc<InputPort>> {
        let mut finished = true;
        let mut index = self.cur_input_index;

        loop {
            let input = &self.inputs[index];

            if !input.is_finished() {
                finished = false;

                if input.has_data() {
                    self.cur_input_index = index;
                    return Some(input.clone());
                }
                input.set_need_data();
            }

            index += 1;
            if index == self.inputs.len() {
                index = 0;
            }

            if index == self.cur_input_index {
                return match finished {
                    true => Some(input.clone()),
                    false => None,
                };
            }
        }
    }

    fn finish_event(&mut self) -> Event {
        if !self.called_finish {
            return Event::Sync;
        }

        if !self.called_on_finish {
            return Event::Async;
        }

        for input in &self.inputs {
            input.finish();
        }
        Event::Finished
    }
}

#[async_trait::async_trait]
impl<T: AsyncMpscSink + 'static> Processor for AsyncMpscSinker<T> {
    fn name(&self) -> String {
        T::NAME.to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if !self.called_on_start {
            return Ok(Event::Async);
        }

        if self.input_data.is_some() {
            return Ok(Event::Sync);
        }

        if self.finished {
            return Ok(self.finish_event());
        }

        match self.get_current_input() {
            Some(input) => {
                if input.is_finished() {
                    // All finished
                    Ok(self.finish_event())
                } else {
                    let block = input.pull_data().ok_or_else(|| {
                        databend_common_exception::ErrorCode::Internal(
                            "Failed to pull data from input port in async mpsc sink",
                        )
                    })??;
                    self.input_data = Some(block);
                    Ok(Event::Sync)
                }
            }
            None => Ok(Event::NeedData),
        }
    }

    fn process(&mut self) -> Result<()> {
        if let Some(data_block) = self.input_data.take() {
            self.finished = self.inner.consume(data_block)?;
        } else if !self.called_finish {
            self.called_finish = true;
            self.inner.finish()?;
        }

        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        if !self.called_on_start {
            self.called_on_start = true;
            self.inner.on_start().await?;
        } else if !self.called_on_finish {
            let result = self.inner.on_finish().await;
            self.called_on_finish = true;
            result?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use async_trait::async_trait;
    use databend_common_exception::ErrorCode;
    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;
    use tokio::sync::oneshot;

    use crate::core::Event;
    use crate::core::InputPort;
    use crate::core::OutputPort;
    use crate::core::Processor;
    use crate::core::port::connect;
    use crate::sinks::async_mpsc_sink::AsyncMpscSink;
    use crate::sinks::async_mpsc_sink::AsyncMpscSinker;

    struct TestSink {
        count: Arc<AtomicUsize>,
    }

    impl TestSink {
        fn create(count: Arc<AtomicUsize>) -> Self {
            Self { count }
        }
    }

    #[async_trait]
    impl AsyncMpscSink for TestSink {
        const NAME: &'static str = "TestSink";

        async fn on_start(&mut self) -> databend_common_exception::Result<()> {
            self.count.store(1, Ordering::SeqCst);
            Ok(())
        }

        async fn on_finish(&mut self) -> databend_common_exception::Result<()> {
            self.count.fetch_add(10, Ordering::SeqCst);
            Ok(())
        }

        fn consume(&mut self, data_block: DataBlock) -> databend_common_exception::Result<bool> {
            self.count
                .fetch_add(data_block.num_rows(), Ordering::SeqCst);
            Ok(false)
        }

        fn finish(&mut self) -> databend_common_exception::Result<()> {
            self.count.fetch_add(100, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_async_mpsc_sink() -> databend_common_exception::Result<()> {
        let input1 = InputPort::create();
        let input2 = InputPort::create();

        let count = Arc::new(AtomicUsize::new(0));

        let mut sink = AsyncMpscSinker::create(
            vec![input1.clone(), input2.clone()],
            TestSink::create(count.clone()),
        );

        let upstream_output1 = OutputPort::create();
        let upstream_output2 = OutputPort::create();

        unsafe {
            connect(&input1, &upstream_output1);
            connect(&input2, &upstream_output2);
        }

        upstream_output1.push_data(Ok(DataBlock::new(vec![], 1)));
        upstream_output2.push_data(Ok(DataBlock::new(vec![], 2)));

        // on start
        assert!(matches!(sink.event()?, Event::Async));
        sink.async_process().await?;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        // consume block1
        assert!(matches!(sink.event()?, Event::Sync));
        sink.process()?;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        // consume block2
        assert!(matches!(sink.event()?, Event::Sync));
        sink.process()?;
        assert_eq!(count.load(Ordering::SeqCst), 4);
        // finish
        upstream_output1.finish();
        upstream_output2.finish();
        assert!(matches!(sink.event()?, Event::Sync));
        sink.process()?;
        assert_eq!(count.load(Ordering::SeqCst), 104);
        // on finish
        assert!(matches!(sink.event()?, Event::Async));
        sink.async_process().await?;
        assert_eq!(count.load(Ordering::SeqCst), 114);
        // finished
        assert!(matches!(sink.event()?, Event::Finished));

        Ok(())
    }

    struct BlockingFinishSink {
        finish_entered_tx: Option<oneshot::Sender<()>>,
        finish_release_rx: Option<oneshot::Receiver<()>>,
    }

    #[async_trait]
    impl AsyncMpscSink for BlockingFinishSink {
        const NAME: &'static str = "BlockingFinishSink";

        async fn on_finish(&mut self) -> Result<()> {
            if let Some(tx) = self.finish_entered_tx.take() {
                let _ = tx.send(());
            }

            if let Some(rx) = self.finish_release_rx.take() {
                let _ = rx.await;
            }

            Ok(())
        }

        fn consume(&mut self, _data_block: DataBlock) -> Result<bool> {
            Ok(false)
        }
    }

    struct ErrorFinishSink;

    #[async_trait]
    impl AsyncMpscSink for ErrorFinishSink {
        const NAME: &'static str = "ErrorFinishSink";

        async fn on_finish(&mut self) -> Result<()> {
            Err(ErrorCode::Internal("finish failed"))
        }

        fn consume(&mut self, _data_block: DataBlock) -> Result<bool> {
            Ok(false)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cancel_pending_on_finish_does_not_mark_finish_called() -> Result<()> {
        let (finish_entered_tx, finish_entered_rx) = oneshot::channel();
        let (_finish_release_tx, finish_release_rx) = oneshot::channel();

        let mut sink = AsyncMpscSinker {
            inner: BlockingFinishSink {
                finish_entered_tx: Some(finish_entered_tx),
                finish_release_rx: Some(finish_release_rx),
            },
            finished: false,
            inputs: vec![InputPort::create()],
            input_data: None,
            cur_input_index: 0,
            called_on_start: true,
            called_finish: true,
            called_on_finish: false,
        };

        let mut finish_future = Box::pin(sink.async_process());

        tokio::select! {
            entered = finish_entered_rx => {
                entered.expect("on_finish should be entered");
            }
            result = &mut finish_future => {
                panic!("on_finish should remain pending, got {result:?}");
            }
        }

        drop(finish_future);

        assert!(
            !sink.called_on_finish,
            "pending on_finish must not be recorded as completed"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_on_finish_error_marks_finish_called() -> Result<()> {
        let mut sink = AsyncMpscSinker {
            inner: ErrorFinishSink,
            finished: false,
            inputs: vec![InputPort::create()],
            input_data: None,
            cur_input_index: 0,
            called_on_start: true,
            called_finish: true,
            called_on_finish: false,
        };

        let result = sink.async_process().await;

        assert!(result.is_err(), "on_finish should propagate its error");
        assert!(
            sink.called_on_finish,
            "completed on_finish errors must be recorded as attempted"
        );

        Ok(())
    }
}
