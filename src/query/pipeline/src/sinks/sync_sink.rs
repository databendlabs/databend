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

use databend_common_base::runtime::drop_guard;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;

use crate::core::Event;
use crate::core::InputPort;
use crate::core::Processor;

pub trait Sink: Send {
    const NAME: &'static str;
    /// Whether `on_finish` still runs when the sink is dropped before its input finished,
    /// as when the pipeline aborts on an error. A sink that publishes or commits what it
    /// consumed in `on_finish` sets this to false, so a failed statement changes nothing.
    const CALL_ON_FINISH_ON_ERROR: bool = true;

    fn on_start(&mut self) -> Result<()> {
        Ok(())
    }

    fn on_finish(&mut self) -> Result<()> {
        Ok(())
    }

    fn consume(&mut self, data_block: DataBlock) -> Result<()>;
}

pub struct Sinker<T: Sink + 'static> {
    inner: T,
    input: Arc<InputPort>,
    input_data: Option<DataBlock>,
    called_on_start: bool,
    called_on_finish: bool,
}

impl<T: Sink + 'static> Drop for Sinker<T> {
    fn drop(&mut self) {
        drop_guard(move || {
            if !self.called_on_finish && T::CALL_ON_FINISH_ON_ERROR {
                self.called_on_finish = true;
                let _ = self.inner.on_finish();
            }
        })
    }
}

impl<T: Sink + 'static> Sinker<T> {
    pub fn create(input: Arc<InputPort>, inner: T) -> Box<dyn Processor> {
        Box::new(Sinker {
            inner,
            input,
            input_data: None,
            called_on_start: false,
            called_on_finish: false,
        })
    }
}

#[async_trait::async_trait]
impl<T: Sink + 'static> Processor for Sinker<T> {
    fn name(&self) -> String {
        T::NAME.to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if !self.called_on_start {
            return Ok(Event::Sync);
        }

        if self.input_data.is_some() {
            return Ok(Event::Sync);
        }

        if self.input.is_finished() {
            return match !self.called_on_finish {
                true => Ok(Event::Sync),
                false => Ok(Event::Finished),
            };
        }

        match self.input.has_data() {
            true => {
                let data = self.input.pull_data().ok_or_else(|| {
                    databend_common_exception::ErrorCode::Internal(
                        "Failed to pull data from input port in sync sink",
                    )
                })??;
                self.input_data = Some(data);
                Ok(Event::Sync)
            }
            false => {
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        if !self.called_on_start {
            self.called_on_start = true;
            self.inner.on_start()?;
        } else if let Some(data_block) = self.input_data.take() {
            self.inner.consume(data_block)?;
        } else if !self.called_on_finish {
            self.called_on_finish = true;
            self.inner.on_finish()?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;

    use super::Sink;
    use super::Sinker;
    use crate::core::InputPort;

    struct CountFinish<const ON_ERROR: bool>(Arc<AtomicUsize>);

    impl<const ON_ERROR: bool> Sink for CountFinish<ON_ERROR> {
        const NAME: &'static str = "CountFinish";
        const CALL_ON_FINISH_ON_ERROR: bool = ON_ERROR;

        fn on_finish(&mut self) -> Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn consume(&mut self, _: DataBlock) -> Result<()> {
            Ok(())
        }
    }

    /// The number of `on_finish` calls of a sink, dropped once its input `finished` or before.
    fn finish_calls<const ON_ERROR: bool>(finished: bool) -> Result<usize> {
        let calls = Arc::new(AtomicUsize::new(0));
        let input = InputPort::create();
        let mut sinker = Sinker::create(input.clone(), CountFinish::<ON_ERROR>(calls.clone()));
        // `on_start`, then `on_finish`: there is no block to consume.
        sinker.process()?;
        if finished {
            sinker.process()?;
        }
        drop(sinker);
        Ok(calls.load(Ordering::Relaxed))
    }

    #[test]
    fn test_drop_before_finish_follows_call_on_finish_on_error() -> Result<()> {
        // Dropped before the input finished, as when the pipeline aborts.
        assert_eq!(finish_calls::<true>(false)?, 1);
        assert_eq!(finish_calls::<false>(false)?, 0);
        // A finished sink runs `on_finish` once, whatever the constant.
        assert_eq!(finish_calls::<true>(true)?, 1);
        assert_eq!(finish_calls::<false>(true)?, 1);
        Ok(())
    }
}
