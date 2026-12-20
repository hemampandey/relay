package metrics

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// QueueStats is a snapshot of the queue, measured from Redis.
type QueueStats struct {
	Waiting  map[string]int64 // per priority: not yet delivered to any worker
	InFlight map[string]int64 // per priority: delivered, not yet acknowledged
	Delayed  int64            // waiting for a retry delay or run_at
}

// QueueCollector reports queue depth by asking Redis at the moment
// Prometheus scrapes, instead of a background loop updating gauges.
//
// It implements the prometheus.Collector interface: Describe lists the
// metrics it can produce, and Collect produces their current values.
type QueueCollector struct {
	stats  func(ctx context.Context) (QueueStats, error)
	logger *slog.Logger

	depth    *prometheus.Desc
	inFlight *prometheus.Desc
	delayed  *prometheus.Desc
}

// NewQueueCollector returns a collector that calls stats on every scrape.
func NewQueueCollector(stats func(ctx context.Context) (QueueStats, error), logger *slog.Logger) *QueueCollector {
	return &QueueCollector{
		stats:  stats,
		logger: logger,
		depth: prometheus.NewDesc("relay_queue_depth",
			"Jobs waiting on a stream, not yet delivered to any worker.", []string{"priority"}, nil),
		inFlight: prometheus.NewDesc("relay_queue_in_flight",
			"Jobs delivered to a worker and not yet acknowledged.", []string{"priority"}, nil),
		delayed: prometheus.NewDesc("relay_delayed_jobs",
			"Jobs waiting for a retry delay or their run_at time.", nil, nil),
	}
}

// Describe sends the descriptions of every metric this collector produces.
func (c *QueueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.depth
	ch <- c.inFlight
	ch <- c.delayed
}

// Collect queries Redis and sends the current values. If Redis is down it
// sends nothing, so the graph shows a gap rather than a misleading zero.
func (c *QueueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	s, err := c.stats(ctx)
	if err != nil {
		c.logger.Warn("collect queue stats failed", "error", err)
		return
	}
	for priority, n := range s.Waiting {
		ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(n), priority)
	}
	for priority, n := range s.InFlight {
		ch <- prometheus.MustNewConstMetric(c.inFlight, prometheus.GaugeValue, float64(n), priority)
	}
	ch <- prometheus.MustNewConstMetric(c.delayed, prometheus.GaugeValue, float64(s.Delayed))
}
