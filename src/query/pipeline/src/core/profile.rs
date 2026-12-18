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

use databend_common_base::base::convert_byte_size;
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

    pub fn total_scan_read_bytes(&self) -> usize {
        let sum = self.statistics[ProfileStatisticsName::ScanBytesFromRemote as usize]
            + self.statistics[ProfileStatisticsName::ScanBytesFromLocalDisk as usize]
            + self.statistics[ProfileStatisticsName::ScanBytesFromDataCache as usize]
            + self.statistics[ProfileStatisticsName::ScanBytesFromMemory as usize];
        sum.max(self.statistics[ProfileStatisticsName::VariantScanBytes as usize])
    }

    /// Returns `(variant_bytes, total_read_bytes, ratio_pct, needs_optimization)` when
    /// physical `VARIANT` chunks were read (`variant_bytes > 0`).
    pub fn variant_scan_ratio(&self) -> Option<(usize, usize, f64, bool)> {
        let variant_bytes = self.statistics[ProfileStatisticsName::VariantScanBytes as usize];
        if variant_bytes == 0 {
            return None;
        }
        let total_bytes = self.total_scan_read_bytes();
        let ratio_pct = (variant_bytes as f64 * 100.0) / (total_bytes as f64);
        let is_user_scan = matches!(self.name.as_deref(), Some("TableScan" | "FuseBlockRead"));
        let needs_opt = is_user_scan && variant_bytes.saturating_mul(2) >= total_bytes;
        Some((variant_bytes, total_bytes, ratio_pct, needs_opt))
    }

    /// Appends an `"Optimization hint"` label when raw `VARIANT` accounts for >= 50%
    /// of a user scan operator's read bytes. Idempotent across repeated calls.
    pub fn annotate_variant_optimization_hint(&mut self) {
        let Some((variant_bytes, total_bytes, ratio_pct, true)) = self.variant_scan_ratio() else {
            return;
        };
        if self.labels.iter().any(|l| l.name == "Optimization hint") {
            return;
        }
        let hint = format!(
            "Raw VARIANT is {ratio_pct:.1}% of scan read ({} / {}); consider VIRTUAL or STORED columns",
            convert_byte_size(variant_bytes as f64),
            convert_byte_size(total_bytes as f64),
        );
        let mut labels = (*self.labels).clone();
        labels.push(ProfileLabel::create(
            String::from("Optimization hint"),
            vec![hint],
        ));
        self.labels = Arc::new(labels);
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

    #[test]
    fn variant_scan_optimization_hint_annotates_majority_user_scans() {
        let make_scan = |name: &str, variant: usize, remote: usize| {
            let mut p = PlanProfile {
                id: Some(1),
                name: Some(name.to_string()),
                parent_id: None,
                title: Arc::new(String::new()),
                labels: Arc::new(Vec::new()),
                statistics: std::array::from_fn(|_| 0),
                metrics: BTreeMap::new(),
                errors: Vec::new(),
            };
            p.statistics[ProfileStatisticsName::VariantScanBytes as usize] = variant;
            p.statistics[ProfileStatisticsName::ScanBytesFromRemote as usize] = remote;
            p
        };

        // 0% VARIANT -> None, no hint.
        let mut zero = make_scan("TableScan", 0, 1024);
        assert!(zero.variant_scan_ratio().is_none());
        zero.annotate_variant_optimization_hint();
        assert!(zero.labels.is_empty());

        // < 50% VARIANT -> ratio present, needs_opt = false, no hint label.
        let mut minor = make_scan("TableScan", 256, 1024);
        let (_, _, pct, needs_opt) = minor.variant_scan_ratio().unwrap();
        assert!((pct - 25.0).abs() < 1e-6);
        assert!(!needs_opt);
        minor.annotate_variant_optimization_hint();
        assert!(minor.labels.is_empty());

        // >= 50% VARIANT on TableScan -> needs_opt = true, idempotent label.
        let mut heavy = make_scan("TableScan", 800, 1000);
        let (_, _, pct, needs_opt) = heavy.variant_scan_ratio().unwrap();
        assert!((pct - 80.0).abs() < 1e-6);
        assert!(needs_opt);
        heavy.annotate_variant_optimization_hint();
        heavy.annotate_variant_optimization_hint();
        assert_eq!(heavy.labels.len(), 1);
        assert_eq!(heavy.labels[0].name, "Optimization hint");
        assert!(heavy.labels[0].value[0].contains("80.0% of scan read"));

        // Internal/non-scan operator -> needs_opt = false, no hint label.
        let mut internal = make_scan("RefreshSource", 800, 1000);
        assert!(!internal.variant_scan_ratio().unwrap().3);
        internal.annotate_variant_optimization_hint();
        assert!(internal.labels.is_empty());
    }
}
