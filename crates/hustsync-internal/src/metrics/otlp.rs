//! OTLP/HTTP protobuf bodies for `/v1/metrics`.

use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::{
    collector::metrics::v1::ExportMetricsServiceRequest,
    common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value},
    metrics::v1::{
        AggregationTemporality, Gauge, Histogram, HistogramDataPoint, Metric as Point,
        NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary, SummaryDataPoint, metric,
        number_data_point, summary_data_point::ValueAtQuantile,
    },
    resource::v1::Resource,
};
use prometheus::proto::{LabelPair, Metric, MetricFamily, MetricType};

use super::{Families, push::Origin};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// An `ExportMetricsServiceRequest` holding every metric of the groups.
pub fn encode(groups: &[Families], origin: &Origin, at: SystemTime) -> ExportMetricsServiceRequest {
    let span = Span {
        start: nanos(origin.start),
        now: nanos(at),
    };
    let resource = Resource {
        attributes: attrs([
            ("service.name", origin.service),
            ("service.instance.id", &origin.instance),
            ("service.version", VERSION),
        ]),
        ..Resource::default()
    };
    let scope = ScopeMetrics {
        scope: Some(InstrumentationScope {
            name: "hustsync".into(),
            version: VERSION.into(),
            ..InstrumentationScope::default()
        }),
        metrics: groups
            .iter()
            .flat_map(|g| g.iter())
            .filter_map(|f| family(f, span))
            .collect(),
        ..ScopeMetrics::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(resource),
            scope_metrics: vec![scope],
            ..ResourceMetrics::default()
        }],
    }
}

#[derive(Clone, Copy)]
struct Span {
    start: u64,
    now: u64,
}

impl Span {
    fn at(self, m: &Metric) -> u64 {
        match u64::try_from(m.timestamp_ms()) {
            Ok(0) | Err(_) => self.now,
            Ok(ms) => ms.saturating_mul(1_000_000),
        }
    }
}

fn family(f: &MetricFamily, span: Span) -> Option<Point> {
    let ms = f.get_metric();
    let numbers = |value: fn(&Metric) -> f64| {
        ms.iter()
            .filter(|m| value(m).is_finite())
            .map(|m| NumberDataPoint {
                attributes: labels(m.get_label()),
                start_time_unix_nano: span.start,
                time_unix_nano: span.at(m),
                value: Some(number_data_point::Value::AsDouble(value(m))),
                ..NumberDataPoint::default()
            })
            .collect()
    };
    let cumulative = AggregationTemporality::Cumulative.into();
    let (name, data) = match f.get_field_type() {
        MetricType::UNTYPED => return None,
        MetricType::GAUGE => (
            f.name(),
            metric::Data::Gauge(Gauge {
                data_points: numbers(|m| m.get_gauge().get_value()),
            }),
        ),
        MetricType::COUNTER => (
            f.name().trim_end_matches("_total"),
            metric::Data::Sum(Sum {
                data_points: numbers(|m| m.get_counter().get_value()),
                aggregation_temporality: cumulative,
                is_monotonic: true,
            }),
        ),
        MetricType::HISTOGRAM => (
            f.name(),
            metric::Data::Histogram(Histogram {
                data_points: ms.iter().map(|m| histogram(m, span)).collect(),
                aggregation_temporality: cumulative,
            }),
        ),
        MetricType::SUMMARY => (
            f.name(),
            metric::Data::Summary(Summary {
                data_points: ms.iter().map(|m| summary(m, span)).collect(),
            }),
        ),
    };
    Some(Point {
        name: name.into(),
        description: f.help().into(),
        data: Some(data),
        ..Point::default()
    })
}

fn histogram(m: &Metric, span: Span) -> HistogramDataPoint {
    let h = m.get_histogram();
    let finite: Vec<_> = h
        .get_bucket()
        .iter()
        .filter(|b| b.upper_bound().is_finite())
        .collect();
    let mut seen = 0;
    let mut bucket_counts: Vec<u64> = finite
        .iter()
        .map(|b| {
            let n = b.cumulative_count() - seen;
            seen = b.cumulative_count();
            n
        })
        .collect();
    bucket_counts.push(h.get_sample_count() - seen);
    HistogramDataPoint {
        attributes: labels(m.get_label()),
        start_time_unix_nano: span.start,
        time_unix_nano: span.at(m),
        count: h.get_sample_count(),
        sum: Some(h.get_sample_sum()),
        bucket_counts,
        explicit_bounds: finite.iter().map(|b| b.upper_bound()).collect(),
        ..HistogramDataPoint::default()
    }
}

fn summary(m: &Metric, span: Span) -> SummaryDataPoint {
    let s = m.get_summary();
    SummaryDataPoint {
        attributes: labels(m.get_label()),
        start_time_unix_nano: span.start,
        time_unix_nano: span.at(m),
        count: s.sample_count(),
        sum: s.sample_sum(),
        quantile_values: s
            .get_quantile()
            .iter()
            .map(|q| ValueAtQuantile {
                quantile: q.quantile(),
                value: q.value(),
            })
            .collect(),
        ..SummaryDataPoint::default()
    }
}

fn labels(ls: &[LabelPair]) -> Vec<KeyValue> {
    attrs(ls.iter().map(|l| (l.name(), l.value())))
}

fn attrs<'a>(kv: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<KeyValue> {
    kv.into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| KeyValue {
            key: k.into(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(v.into())),
            }),
            ..KeyValue::default()
        })
        .collect()
}

fn nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, Opts, core::Collector};
    use prost::Message as _;

    use super::*;

    #[test]
    fn wire_contract_encodes_resource_counter_and_histogram() {
        let counter = IntCounterVec::new(
            Opts::new("hustsync_syncs_total", "Finished syncs"),
            &["mirror", "result"],
        )
        .unwrap_or_else(|_| unreachable!());
        counter.with_label_values(&["debian", "success"]).inc_by(2);

        let hist = HistogramVec::new(
            HistogramOpts::new("hustsync_sync_duration_seconds", "Durations")
                .buckets(vec![1.0, 5.0]),
            &["worker"],
        )
        .unwrap_or_else(|_| unreachable!());
        hist.with_label_values(&["w1"]).observe(2.5);

        let fams: Families = Arc::from([counter.collect(), hist.collect()].concat());
        let start = UNIX_EPOCH + Duration::from_secs(100);
        let at = UNIX_EPOCH + Duration::from_secs(110);
        let origin = Origin {
            service: "hustsync-manager",
            instance: "mgr-1:14242".into(),
            start,
        };

        let bytes = encode(&[fams], &origin, at).encode_to_vec();
        let decoded = ExportMetricsServiceRequest::decode(bytes.as_slice())
            .unwrap_or_else(|_| unreachable!());
        let rm = &decoded.resource_metrics[0];
        let attrs = &rm
            .resource
            .as_ref()
            .unwrap_or_else(|| unreachable!())
            .attributes;
        let attr = |k: &str| {
            attrs.iter().find_map(|kv| match (&kv.key, &kv.value) {
                (
                    key,
                    Some(AnyValue {
                        value: Some(any_value::Value::StringValue(v)),
                    }),
                ) if key == k => Some(v.as_str()),
                _ => None,
            })
        };
        assert_eq!(attr("service.name"), Some("hustsync-manager"));
        assert_eq!(attr("service.instance.id"), Some("mgr-1:14242"));

        let metrics = &rm.scope_metrics[0].metrics;
        let sum = metrics
            .iter()
            .find(|m| m.name == "hustsync_syncs")
            .unwrap_or_else(|| unreachable!());
        let Some(metric::Data::Sum(sum_data)) = &sum.data else {
            unreachable!();
        };
        assert_eq!(
            sum_data.aggregation_temporality,
            i32::from(AggregationTemporality::Cumulative)
        );
        assert_eq!(
            sum_data.data_points[0].start_time_unix_nano,
            100 * 1_000_000_000
        );
        assert_eq!(sum_data.data_points[0].time_unix_nano, 110 * 1_000_000_000);

        let h = metrics
            .iter()
            .find(|m| m.name == "hustsync_sync_duration_seconds")
            .unwrap_or_else(|| unreachable!());
        let Some(metric::Data::Histogram(h_data)) = &h.data else {
            unreachable!();
        };
        assert_eq!(h_data.data_points[0].bucket_counts, vec![0, 1, 0]);
        assert_eq!(h_data.data_points[0].explicit_bounds, vec![1.0, 5.0]);
    }
}
