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

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::ExecutorWaker;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::NodeIndex;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::SyncTaskHandle;
use databend_common_pipeline::core::SyncTaskSet;
use databend_common_pipeline::sinks::Sink;
use databend_common_pipeline::sinks::Sinker;

use crate::servers::flight::FlightSender;
use crate::servers::flight::SendOutcome;
use crate::servers::flight::v1::exchange::serde::ExchangeSerializeMeta;

pub struct ExchangeWriterSink {
    id: NodeIndex,
    input: Arc<InputPort>,
    flight_sender: FlightSender,
    tasks: SyncTaskSet,
    /// Sends one block: its bytes, or `None` when the receiver is closed.
    send_handle: Option<SyncTaskHandle<'static, Result<Option<usize>>>>,
    /// Ready once the remote receiver is dropped.
    closed_handle: Option<SyncTaskHandle<'static, ()>>,
    finished: bool,
}

impl ExchangeWriterSink {
    pub fn create(
        worker_id: usize,
        waker: Arc<ExecutorWaker>,
        input: Arc<InputPort>,
        flight_sender: FlightSender,
    ) -> Box<dyn Processor> {
        Box::new(ExchangeWriterSink {
            id: Default::default(),
            input,
            flight_sender,
            tasks: SyncTaskSet::new(worker_id, waker),
            send_handle: None,
            closed_handle: None,
            finished: false,
        })
    }

    fn finish(&mut self) -> Result<Event> {
        self.finished = true;
        self.send_handle = None;
        self.closed_handle = None;
        self.flight_sender.close();
        self.input.finish();
        Ok(Event::Finished)
    }

    fn send(&mut self, mut data_block: DataBlock) -> Result<()> {
        let serialize_meta = data_block
            .take_meta()
            .and_then(ExchangeSerializeMeta::downcast_from)
            .ok_or_else(|| {
                ErrorCode::Internal("ExchangeWriterSink only recv ExchangeSerializeMeta")
            })?;
        let sender = self.flight_sender.clone();
        let send = async move {
            let mut bytes = 0;
            for packet in serialize_meta.packet {
                bytes += packet.bytes_size();
                if sender.send(packet).await? == SendOutcome::ReceiverClosed {
                    return Ok(None);
                }
            }
            Ok(Some(bytes))
        };
        self.send_handle = Some(self.tasks.spawn(self.id, Box::pin(send)));
        Ok(())
    }
}

impl Drop for ExchangeWriterSink {
    fn drop(&mut self) {
        self.flight_sender.close();
    }
}

impl Processor for ExchangeWriterSink {
    fn name(&self) -> String {
        String::from("ExchangeWriterSink")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn set_id(&mut self, id: NodeIndex) {
        self.id = id;
    }

    fn event(&mut self) -> Result<Event> {
        if self.finished {
            return Ok(Event::Finished);
        }

        // Finish once the remote receiver is dropped (e.g. the coordinator has the rows of
        // its `LIMIT`), also while this fragment has nothing to send.
        if self.closed_handle.is_none()
            && let Some(closed) = self.flight_sender.receiver_closed_notify()
        {
            let closed = async move { closed.notified().await };
            self.closed_handle = Some(self.tasks.spawn(self.id, Box::pin(closed)));
        }
        if let Some(closed) = &mut self.closed_handle
            && closed.poll(false).is_ready()
        {
            return self.finish();
        }

        loop {
            if let Some(send) = &mut self.send_handle {
                let Poll::Ready(sent) = send.poll(false) else {
                    if !self.input.has_data() {
                        self.input.set_need_data();
                    }
                    return Ok(Event::NeedConsume);
                };
                self.send_handle = None;
                match sent {
                    Ok(Some(bytes)) => {
                        Profile::record_usize_profile(ProfileStatisticsName::ExchangeBytes, bytes)
                    }
                    Ok(None) => return self.finish(),
                    Err(err) => {
                        self.finish()?;
                        return Err(err);
                    }
                }
            }
            if !self.input.has_data() {
                break;
            }
            let data_block = self.input.pull_data().unwrap()?;
            self.send(data_block)?;
        }

        if self.input.is_finished() {
            return self.finish();
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }
}

pub struct IgnoreExchangeSink {
    flight_sender: FlightSender,
}

impl IgnoreExchangeSink {
    pub fn create(input: Arc<InputPort>, flight_sender: FlightSender) -> Box<dyn Processor> {
        Sinker::create(input, IgnoreExchangeSink { flight_sender })
    }
}

impl Sink for IgnoreExchangeSink {
    const NAME: &'static str = "ExchangeWriterSink";

    fn on_finish(&mut self) -> Result<()> {
        self.flight_sender.close();
        Ok(())
    }

    fn consume(&mut self, _: DataBlock) -> Result<()> {
        Ok(())
    }
}

pub fn create_writer_item(
    worker_id: usize,
    waker: Arc<ExecutorWaker>,
    exchange: FlightSender,
    ignore: bool,
) -> PipeItem {
    let input = InputPort::create();
    PipeItem::create(
        match ignore {
            true => ProcessorPtr::create(IgnoreExchangeSink::create(input.clone(), exchange)),
            false => ProcessorPtr::create(ExchangeWriterSink::create(
                worker_id,
                waker,
                input.clone(),
                exchange,
            )),
        },
        vec![input],
        vec![],
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use databend_common_pipeline::core::OutputPort;
    use databend_common_pipeline::core::WakeCallback;
    use databend_common_pipeline::core::port::connect;

    use super::*;
    use crate::pipelines::executor::WatchNotify;
    use crate::servers::flight::NotifyingFlightStream;

    struct FlagWakeCallback(Arc<AtomicBool>);

    impl WakeCallback for FlagWakeCallback {
        fn wake(&self, _id: NodeIndex, _worker_id: usize) -> Result<()> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn exchange_writer_sink_finishes_on_receiver_drop_without_input() {
        let (tx, rx) = async_channel::bounded(4);
        let notify = Arc::new(WatchNotify::new());
        let stream = NotifyingFlightStream::new(rx, notify.clone());
        let sender = FlightSender::create_with_close_notify(tx, notify);

        let waker = ExecutorWaker::create();
        let woken = Arc::new(AtomicBool::new(false));
        waker.bind(Arc::new(FlagWakeCallback(woken.clone())));

        let upstream = OutputPort::create();
        let input = InputPort::create();
        unsafe { connect(&input, &upstream) };

        let mut sink = ExchangeWriterSink::create(0, waker, input, sender);
        // Idle waiting for upstream rows (0 rows produced so far).
        assert!(matches!(sink.event().unwrap(), Event::NeedData));
        assert!(!upstream.is_finished());

        // Remote coordinator finishes LIMIT and drops the Flight stream.
        drop(stream);
        assert!(woken.load(Ordering::SeqCst));

        // Sink immediately finishes and propagates cancellation upstream.
        assert!(matches!(sink.event().unwrap(), Event::Finished));
        assert!(upstream.is_finished());
    }
}
