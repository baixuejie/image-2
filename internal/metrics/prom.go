package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	TasksCreated      *prometheus.CounterVec
	TasksFinished     *prometheus.CounterVec
	TaskDuration      *prometheus.HistogramVec
	UpstreamDuration  *prometheus.HistogramVec
	WorkerPoolBusy    prometheus.Gauge
	WorkerPoolSize    prometheus.Gauge
	QueuePending      prometheus.Gauge
	QueuePEL          prometheus.Gauge
	RateLimitRejected *prometheus.CounterVec
	CallbackSent      *prometheus.CounterVec
}

func New(reg prometheus.Registerer) *Metrics {
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{
		TasksCreated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "image_tasks_created_total",
			Help: "Total number of image tasks created.",
		}, []string{"api_key", "task_type"}),
		TasksFinished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "image_tasks_finished_total",
			Help: "Total number of image tasks finished.",
		}, []string{"status"}),
		TaskDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "image_task_duration_seconds",
			Help:    "End-to-end task duration in seconds.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}, []string{"status"}),
		UpstreamDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "upstream_request_duration_seconds",
			Help:    "Upstream gpt-image-2 request duration in seconds.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 12),
		}, []string{"result"}),
		WorkerPoolBusy: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_pool_busy",
			Help: "Number of workers currently processing a task.",
		}),
		WorkerPoolSize: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_pool_size",
			Help: "Configured worker pool size.",
		}),
		QueuePending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_pending_length",
			Help: "Length of the image task stream.",
		}),
		QueuePEL: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_pel_length",
			Help: "Number of pending entries in the consumer group PEL.",
		}),
		RateLimitRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimit_rejected_total",
			Help: "Requests rejected by rate limiter.",
		}, []string{"api_key", "dim"}),
		CallbackSent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "callback_sent_total",
			Help: "Total callback delivery attempts.",
		}, []string{"result"}),
	}

	reg.MustRegister(
		m.TasksCreated, m.TasksFinished, m.TaskDuration, m.UpstreamDuration,
		m.WorkerPoolBusy, m.WorkerPoolSize, m.QueuePending, m.QueuePEL,
		m.RateLimitRejected, m.CallbackSent,
	)
	return m
}

func Handler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})
}
