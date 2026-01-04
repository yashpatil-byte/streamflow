package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	EventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "streamflow_events_processed_total",
			Help: "Total events processed",
		},
		[]string{"operator"},
	)

	ProcessingLatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "streamflow_processing_latency_seconds",
			Help:    "Event processing latency",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"operator"},
	)

	WindowSize = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "streamflow_window_size",
			Help: "Number of events in window",
		},
		[]string{"window_id"},
	)

	PipelineThroughput = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "streamflow_pipeline_throughput_total",
			Help: "Total events through pipeline",
		},
	)

	ActiveWindows = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "streamflow_active_windows",
			Help: "Number of active windows",
		},
	)
)

