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
use std::task::Poll;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::EventCause;
use databend_common_pipeline::core::ExecutorWaker;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use petgraph::graph::NodeIndex;

use crate::servers::flight::v1::network::SyncTaskHandle;
use crate::servers::flight::v1::network::SyncTaskSet;
use crate::servers::flight::v1::network::inbound::ExchangeQueueReceiver;

pub struct HashSendSource {
    id: NodeIndex,
    output: Arc<OutputPort>,
    tasks: SyncTaskSet,
    receiver: Arc<ExchangeQueueReceiver>,
    handle: Option<SyncTaskHandle<'static, Result<Option<DataBlock>>>>,
}

impl HashSendSource {
    pub fn create_item(
        worker_id: usize,
        receiver: Arc<ExchangeQueueReceiver>,
        waker: Arc<ExecutorWaker>,
    ) -> PipeItem {
        let output = OutputPort::create();
        let processor = ProcessorPtr::create(Box::new(Self {
            receiver,
            output: output.clone(),
            tasks: SyncTaskSet::new(worker_id, waker),
            handle: None,
            id: NodeIndex::default(),
        }));

        PipeItem::create(processor, vec![], vec![output])
    }
}

impl Processor for HashSendSource {
    fn name(&self) -> String {
        String::from("HashSendSource")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event_with_cause(&mut self, cause: EventCause) -> Result<Event> {
        if self.output.is_finished() {
            self.receiver.close();

            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if self.handle.is_none() {
            let receiver = self.receiver.clone();
            let recv_fut = Box::pin(async move { receiver.recv_block().await });
            self.handle = Some(self.tasks.spawn(self.id, recv_fut));
        }

        if let Some(mut handle) = self.handle.take() {
            match handle.poll(matches!(cause, EventCause::Other)) {
                Poll::Ready(Ok(None)) => {
                    self.output.finish();
                    self.receiver.close();
                    return Ok(Event::Finished);
                }
                Poll::Ready(Ok(Some(data_block))) => {
                    self.output.push_data(Ok(data_block));
                    return Ok(Event::NeedConsume);
                }
                Poll::Ready(Err(cause)) => {
                    self.receiver.close();
                    return Err(cause);
                }
                Poll::Pending => {
                    self.handle = Some(handle);
                }
            };
        }

        Ok(Event::NeedData)
    }

    fn set_id(&mut self, id: NodeIndex) {
        self.id = id;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use databend_common_base::runtime::Thread;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline::core::InputPort;
    use databend_common_pipeline::core::WakeCallback;
    use databend_common_pipeline::core::port::connect;
    use petgraph::stable_graph::NodeIndex;

    use super::*;
    use crate::servers::flight::v1::network::inbound::ExchangeReceiveChannels;
    use crate::servers::flight::v1::network::outbound::BlockSender;
    use crate::servers::flight::v1::network::outbound::create_local_block_senders;

    struct ThreadWake(std::thread::Thread);

    impl WakeCallback for ThreadWake {
        fn wake(&self, _id: NodeIndex, _worker_id: usize) -> Result<()> {
            self.0.unpark();
            Ok(())
        }
    }

    fn block_of(value: u64) -> DataBlock {
        DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![value])])
    }

    #[test]
    fn test_hash_send_source_concurrent_send_and_close_drops_no_blocks() -> Result<()> {
        let schema = Arc::new(DataSchema::empty());
        for iter in 0..500u64 {
            let channels = ExchangeReceiveChannels::new(1);
            let senders = create_local_block_senders(&channels);
            let receiver = ExchangeQueueReceiver::create(&schema, channels.receivers[0].clone());
            drop(channels);

            let waker = ExecutorWaker::create();
            waker.bind(Arc::new(ThreadWake(std::thread::current())));
            let item = HashSendSource::create_item(0, receiver, waker);
            let downstream = InputPort::create();
            // SAFETY: ports are connected before driving the processor.
            unsafe {
                connect(&downstream, &item.outputs_port[0]);
            }

            let barrier = Arc::new(Barrier::new(2));
            let producer_barrier = barrier.clone();
            let producer = Thread::spawn(move || {
                producer_barrier.wait();
                futures::executor::block_on(async {
                    senders[0].send_block(block_of(iter)).await.unwrap();
                    senders[0].send_block(block_of(iter + 1)).await.unwrap();
                });
                drop(senders);
            });

            barrier.wait();
            let mut total_rows = 0;
            let mut cause = EventCause::Other;
            loop {
                downstream.set_need_data();
                // SAFETY: ports are connected and this test drives the processor exclusively.
                match unsafe { item.processor.event(cause)? } {
                    Event::NeedConsume => {
                        assert!(downstream.has_data());
                        total_rows += downstream.pull_data().unwrap()?.num_rows();
                        cause = EventCause::Output(0);
                    }
                    Event::NeedData => {
                        std::thread::park();
                        cause = EventCause::Other;
                    }
                    Event::Finished => break,
                    other => panic!("unexpected HashSendSource event: {other:?}"),
                }
            }
            producer.join().unwrap();
            assert_eq!(total_rows, 2, "dropped block on iteration {iter}");
        }
        Ok(())
    }
}
