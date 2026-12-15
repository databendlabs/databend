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

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::error_info::NodeErrorType;
use databend_common_base::runtime::metrics::MetricSample;
use databend_common_base::runtime::metrics::ScopedRegistry;
use databend_common_base::runtime::metrics::merge_metric_samples;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileLabel;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::StackTrace;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

fn serialize_statistics<S: Serializer>(
    stats: &[usize; std::mem::variant_count::<ProfileStatisticsName>()],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    stats.as_slice().serialize(serializer)
}

fn deserialize_statistics<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<[usize; std::mem::variant_count::<ProfileStatisticsName>()], D::Error> {
    let vec = Vec::<usize>::deserialize(deserializer)?;
    let mut arr = [0usize; std::mem::variant_count::<ProfileStatisticsName>()];
    let len = vec.len().min(arr.len());
    arr[..len].copy_from_slice(&vec[..len]);
    Ok(arr)
}

pub struct PlanScopeGuard {
    save: Option<Arc<PlanScope>>,
}

impl PlanScopeGuard {
    pub fn new(save: Option<Arc<PlanScope>>) -> PlanScopeGuard {
        PlanScopeGuard { save }
    }
}

impl Drop for PlanScopeGuard {
    fn drop(&mut self) {
        PLAN_SCOPE.replace(self.save.take());
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct ErrorInfoDesc {
    message: String,
    detail: String,
    backtrace: StackTrace,
}

impl ErrorInfoDesc {
    pub fn create(error: &ErrorCode) -> ErrorInfoDesc {
        ErrorInfoDesc {
            message: error.message(),
            detail: error.detail(),
            backtrace: error.backtrace(),
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum ErrorInfo {
    Other(ErrorInfoDesc),
    IoError(ErrorInfoDesc),
    ScheduleError(ErrorInfoDesc),
    CalculationError(ErrorInfoDesc),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PlanProfile {
    pub id: Option<u32>,
    pub name: Option<String>,
    pub parent_id: Option<u32>,
    pub title: Arc<String>,
    pub labels: Arc<Vec<ProfileLabel>>,

    #[serde(
        serialize_with = "serialize_statistics",
        deserialize_with = "deserialize_statistics"
    )]
    pub statistics: [usize; std::mem::variant_count::<ProfileStatisticsName>()],
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    #[serde(default)]
    pub metrics: BTreeMap<String, Vec<MetricSample>>,

    pub errors: Vec<Arc<ErrorInfo>>,
}

impl PlanProfile {
    fn get_profile_error(profile: &Profile) -> Vec<Arc<ErrorInfo>> {
        let errors = profile.errors.lock();

        let mut errors_info = Vec::with_capacity(errors.len());

        for error in errors.iter() {
            errors_info.push(Arc::new(match error {
                NodeErrorType::ScheduleEventError(e) => {
                    ErrorInfo::ScheduleError(ErrorInfoDesc::create(e))
                }
                NodeErrorType::SyncProcessError(e) => {
                    ErrorInfo::CalculationError(ErrorInfoDesc::create(e))
                }
                NodeErrorType::AsyncProcessError(e) => ErrorInfo::IoError(ErrorInfoDesc::create(e)),
                NodeErrorType::LocalError(e) => ErrorInfo::Other(ErrorInfoDesc::create(e)),
            }));
        }

        errors_info
    }

    pub fn create(profile: &Profile) -> PlanProfile {
        PlanProfile {
            id: profile.plan_id,
            name: profile.plan_name.clone(),
            parent_id: profile.plan_parent_id,
            title: profile.title.clone(),
            labels: profile.labels.clone(),
            metrics: BTreeMap::new(),
            statistics: std::array::from_fn(|_| 0),
            errors: Self::get_profile_error(profile),
        }
    }

    pub fn accumulate(&mut self, profile: &Profile) {
        for index in 0..std::mem::variant_count::<ProfileStatisticsName>() {
            self.statistics[index] += profile.statistics[index].load(Ordering::SeqCst);
        }

        self.errors.extend(Self::get_profile_error(profile));
    }

    pub fn merge(&mut self, profile: &PlanProfile) {
        if self.parent_id.is_none() {
            self.parent_id = profile.parent_id;
        }

        for index in 0..std::mem::variant_count::<ProfileStatisticsName>() {
            self.statistics[index] += profile.statistics[index];
        }

        for errors in &profile.errors {
            self.errors.push(errors.clone());
        }

        // A node reports the metrics of a plan once per execution, and a query may execute a
        // plan many times, e.g. the rounds of RECLUSTER FINAL or the steps of a recursive CTE.
        for (id, metrics) in &profile.metrics {
            merge_metric_samples(self.metrics.entry(id.clone()).or_default(), metrics);
        }
    }

    pub fn add_metrics(&mut self, node_id: String, metrics: Vec<MetricSample>) {
        if metrics.is_empty() {
            return;
        }

        match self.metrics.entry(node_id) {
            Entry::Vacant(v) => {
                v.insert(metrics);
            }
            Entry::Occupied(mut v) => {
                v.insert(metrics);
            }
        };
    }
}

#[derive(Clone)]
pub struct PlanScope {
    pub id: u32,
    pub name: String,
    pub parent_id: Option<u32>,
    pub title: Arc<String>,
    pub labels: Arc<Vec<ProfileLabel>>,
    pub metrics_registry: Arc<ScopedRegistry>,
}

thread_local! {
    static PLAN_SCOPE: RefCell<Option<Arc<PlanScope>>> = const { RefCell::new(None) };
}

impl PlanScope {
    pub fn create(
        id: u32,
        name: String,
        title: Arc<String>,
        labels: Arc<Vec<ProfileLabel>>,
    ) -> Arc<PlanScope> {
        let parent_id = PlanScope::get_plan_scope().map(|x| x.id);
        Arc::new(PlanScope {
            id,
            labels,
            title,
            parent_id,
            name,
            metrics_registry: ScopedRegistry::create(None),
        })
    }

    pub fn enter_scope_guard(self: Arc<Self>) -> PlanScopeGuard {
        let old = PLAN_SCOPE.replace(Some(self));
        PlanScopeGuard::new(old)
    }

    pub fn get_plan_scope() -> Option<Arc<PlanScope>> {
        PLAN_SCOPE.with(|x| x.borrow().clone())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_base::runtime::metrics::HistogramCount;
    use databend_common_base::runtime::metrics::MetricValue;

    use super::*;

    fn sample(name: &str, label: &str, value: MetricValue) -> MetricSample {
        MetricSample {
            name: name.to_string(),
            labels: HashMap::from([("op".to_string(), label.to_string())]),
            value,
        }
    }

    fn execution(node_id: &str, metrics: Vec<MetricSample>) -> PlanProfile {
        PlanProfile {
            id: Some(0),
            name: None,
            parent_id: None,
            title: Arc::new(String::new()),
            labels: Arc::new(vec![]),
            statistics: std::array::from_fn(|_| 1),
            metrics: BTreeMap::from([(node_id.to_string(), metrics)]),
            errors: vec![],
        }
    }

    #[test]
    fn merged_executions_keep_one_sample_per_metric() {
        let histogram = |counts: [f64; 2]| {
            let buckets = [50.0, f64::MAX].into_iter().zip(counts);
            MetricValue::Histogram(
                buckets
                    .map(|(less_than, count)| HistogramCount { less_than, count })
                    .collect(),
            )
        };
        let round = |inflight: f64| {
            execution("node-1", vec![
                sample("requests", "read", MetricValue::Counter(3.0)),
                sample("requests", "write", MetricValue::Counter(5.0)),
                sample("cost_sum", "read", MetricValue::Untyped(0.5)),
                sample("cost", "read", histogram([1.0, 2.0])),
                sample("inflight", "read", MetricValue::Gauge(inflight)),
            ])
        };

        let mut profile = round(7.0);
        profile.merge(&round(8.0));
        profile.merge(&execution("node-2", vec![sample(
            "requests",
            "read",
            MetricValue::Counter(100.0),
        )]));
        profile.merge(&round(9.0));

        assert_eq!(profile.statistics[0], 4);
        let values = |node: &str| {
            let samples = profile.metrics[node].iter();
            samples.map(|s| s.value.clone()).collect::<Vec<_>>()
        };
        assert_eq!(values("node-1"), vec![
            MetricValue::Counter(9.0),
            MetricValue::Counter(15.0),
            MetricValue::Untyped(1.5),
            histogram([3.0, 6.0]),
            MetricValue::Gauge(9.0),
        ]);
        assert_eq!(values("node-2"), vec![MetricValue::Counter(100.0)]);
    }
}
