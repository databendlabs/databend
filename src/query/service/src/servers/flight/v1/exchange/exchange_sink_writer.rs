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
use databend_common_pipeline::core::EventCause;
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
    send_handle: Option<SyncTaskHandle<'static, Result<(bool, usize)>>>,
    close_handle: Option<SyncTaskHandle<'static, ()>>,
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
            close_handle: None,
            finished: false,
        })
    }

    fn finish(&mut self) {
        self.finished = true;
        self.send_handle = None;
        self.close_handle = None;
        self.flight_sender.close();
        self.input.finish();
    }
}

impl Drop for ExchangeWriterSink {
    fn drop(&mut self) {
        self.flight_sender.close();
    }
}

#[async_trait::async_trait]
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

    fn event_with_cause(&mut self, cause: EventCause) -> Result<Event> {
        if self.finished {
            return Ok(Event::Finished);
        }

        // Proactively finish as soon as the remote Flight receiver disconnects
        // (e.g. coordinator satisfied `LIMIT`), even when this fragment has not
        // yet produced any matching rows to send.
        if self.flight_sender.is_receiver_closed() {
            self.finish();
            return Ok(Event::Finished);
        }

        if self.close_handle.is_none()
            && let Some(notify) = self.flight_sender.receiver_closed_notify()
        {
            let fut = Box::pin(async move {
                notify.notified().await;
            });
            self.close_handle = Some(self.tasks.spawn(self.id, fut));
        }

        if let Some(mut handle) = self.close_handle.take() {
            match handle.poll(matches!(cause, EventCause::Other)) {
                Poll::Ready(()) => {
                    self.finish();
                    return Ok(Event::Finished);
                }
                Poll::Pending => {
                    self.close_handle = Some(handle);
                }
            }
        }

        if let Some(mut handle) = self.send_handle.take() {
            match handle.poll(matches!(cause, EventCause::Other)) {
                Poll::Ready(Ok((true, _))) => {
                    self.finish();
                    return Ok(Event::Finished);
                }
                Poll::Ready(Ok((false, bytes))) => {
                    Profile::record_usize_profile(ProfileStatisticsName::ExchangeBytes, bytes);
                }
                Poll::Ready(Err(err)) => {
                    self.finish();
                    return Err(err);
                }
                Poll::Pending => {
                    self.send_handle = Some(handle);
                    if !self.input.has_data() {
                        self.input.set_need_data();
                    }
                    return Ok(Event::NeedConsume);
                }
            }
        }

        if self.input.has_data() {
            let mut data_block = self.input.pull_data().unwrap()?;
            let serialize_meta = match data_block.take_meta() {
                None => Err(ErrorCode::Internal(
                    "ExchangeWriterSink only recv ExchangeSerializeMeta, but got none.",
                )),
                Some(block_meta) => {
                    ExchangeSerializeMeta::downcast_from(block_meta).ok_or_else(|| {
                        ErrorCode::Internal("ExchangeWriterSink only recv ExchangeSerializeMeta")
                    })
                }
            }?;

            let sender = self.flight_sender.clone();
            let fut = Box::pin(async move {
                let mut bytes = 0;
                for packet in serialize_meta.packet {
                    bytes += packet.bytes_size();
                    if sender.send(packet).await? == SendOutcome::ReceiverClosed {
                        return Ok((true, bytes));
                    }
                }
                Ok((false, bytes))
            });
            let mut handle = self.tasks.spawn(self.id, fut);
            match handle.poll(false) {
                Poll::Ready(Ok((true, _))) => {
                    self.finish();
                    return Ok(Event::Finished);
                }
                Poll::Ready(Ok((false, bytes))) => {
                    Profile::record_usize_profile(ProfileStatisticsName::ExchangeBytes, bytes);
                    if self.input.is_finished() {
                        self.finish();
                        return Ok(Event::Finished);
                    }
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                Poll::Ready(Err(err)) => {
                    self.finish();
                    return Err(err);
                }
                Poll::Pending => {
                    self.send_handle = Some(handle);
                    if !self.input.has_data() {
                        self.input.set_need_data();
                    }
                    return Ok(Event::NeedConsume);
                }
            }
        }

        if self.input.is_finished() {
            self.finish();
            return Ok(Event::Finished);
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
        assert!(matches!(
            sink.event_with_cause(EventCause::Other).unwrap(),
            Event::NeedData
        ));
        assert!(!upstream.is_finished());

        // Remote coordinator finishes LIMIT and drops the Flight stream.
        drop(stream);
        assert!(woken.load(Ordering::SeqCst));

        // Sink immediately finishes and propagates cancellation upstream.
        assert!(matches!(
            sink.event_with_cause(EventCause::Other).unwrap(),
            Event::Finished
        ));
        assert!(upstream.is_finished());
    }
}
