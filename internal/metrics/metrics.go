// Package metrics defines every Prometheus metric Relay exports.
//
// Prometheus works by "scraping": every few seconds it requests each
// process's /metrics page, which lists the current value of every metric
// as plain text. Grafana then queries Prometheus to draw graphs.
//
// Three metric types are used:
//   - Counter: only goes up (jobs completed, dollars spent). Graphs use
//     rate() to turn it into "per second".
//   - Gauge: goes up and down (queue depth, rate-limit factor).
//   - Histogram: counts observations into buckets (e.g. "how many calls
//     took under 0.1s, under 0.2s, ..."), from which Prometheus estimates
//     percentiles like p99.
//
// Labels split a metric into series, e.g. status="succeeded" vs "dead".
// Label values must come from a small fixed set: a label holding a job ID
// would create millions of series and overwhelm Prometheus.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds every metric. Each process creates one with New and passes
// it to the components that record into it.
type Metrics struct {
	registry *prometheus.Registry

	JobsEnqueued    *prometheus.CounterVec   // priority
	JobsCompleted   *prometheus.CounterVec   // status: succeeded | dead
	JobRetries      *prometheus.CounterVec   // provider, reason
	JobDuration     *prometheus.HistogramVec // provider: one provider call
	JobEndToEnd     prometheus.Histogram     // submit -> final state
	RateLimitWait   *prometheus.HistogramVec // provider
	Provider429     *prometheus.CounterVec   // provider
	RateLimitFactor *prometheus.GaugeVec     // provider: AIMD factor, 0..1
	CostUSD         *prometheus.CounterVec   // provider, model
	JobsReclaimed   prometheus.Counter
	JobsCancelled   prometheus.Counter
	HTTPDuration    *prometheus.HistogramVec // method, route, code
}

// New creates the metrics and registers them in a fresh registry (rather
// than Prometheus's global default one, so tests can each have their own).
func New() *Metrics {
	reg := prometheus.NewRegistry()
	// Standard Go runtime and process metrics: goroutines, memory, GC, CPU.
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	// promauto-style helpers would register into the global registry, so
	// metrics are built here and registered explicitly below.
	m := &Metrics{
		registry: reg,
		JobsEnqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_jobs_enqueued_total",
			Help: "Jobs accepted by the API (idempotent replays are not counted).",
		}, []string{"priority"}),
		JobsCompleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_jobs_completed_total",
			Help: "Jobs that reached a final state.",
		}, []string{"status"}),
		JobRetries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_job_retries_total",
			Help: "Failed attempts that were scheduled for a retry.",
		}, []string{"provider", "reason"}),
		JobDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relay_job_duration_seconds",
			Help: "Duration of one provider call (one attempt), successful or not.",
			// Percentiles are estimated by interpolating INSIDE a bucket, so
			// buckets must be narrow where most calls land. Doubling buckets
			// (0.2s, 0.4s, ...) made a 200ms call look like ~380ms at p50.
			Buckets: []float64{.05, .1, .15, .2, .25, .3, .4, .5, .75, 1, 1.5, 2, 3, 5, 7.5, 10, 15, 20, 30, 45, 60, 90, 120},
		}, []string{"provider"}),
		JobEndToEnd: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "relay_job_end_to_end_seconds",
			Help:    "Time from submission to the job's final state, including queueing and retries.",
			Buckets: []float64{.1, .2, .3, .5, .75, 1, 1.5, 2, 3, 5, 7.5, 10, 15, 30, 60, 120, 300, 600, 1800, 3600},
		}),
		RateLimitWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "relay_ratelimit_wait_seconds",
			Help:    "Time a worker waited for rate-limit capacity before a call.",
			Buckets: []float64{0, .001, .01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"provider"}),
		Provider429: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_provider_429_total",
			Help: "HTTP 429 (rate limited) responses from providers.",
		}, []string{"provider"}),
		RateLimitFactor: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "relay_ratelimit_factor",
			Help: "Adaptive rate-limit factor (1 = full configured limit), as last seen by this process.",
		}, []string{"provider"}),
		CostUSD: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relay_cost_usd_total",
			Help: "Money spent on successful provider calls, in US dollars.",
		}, []string{"provider", "model"}),
		JobsReclaimed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_jobs_reclaimed_total",
			Help: "Jobs taken back from workers that stopped heartbeating.",
		}),
		JobsCancelled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relay_jobs_cancelled_total",
			Help: "Jobs cancelled by clients before they started.",
		}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relay_http_request_duration_seconds",
			Help: "API request latency by route pattern.",
			// Fine-grained below 100ms: the load test target is p99 < 50ms.
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
		}, []string{"method", "route", "code"}),
	}

	reg.MustRegister(
		m.JobsEnqueued, m.JobsCompleted, m.JobRetries, m.JobDuration, m.JobEndToEnd,
		m.RateLimitWait, m.Provider429, m.RateLimitFactor, m.CostUSD, m.JobsReclaimed,
		m.JobsCancelled, m.HTTPDuration,
	)
	return m
}

// Register adds extra collectors, such as the queue-depth collector.
func (m *Metrics) Register(c prometheus.Collector) {
	m.registry.MustRegister(c)
}

// Handler serves the /metrics page Prometheus scrapes.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
