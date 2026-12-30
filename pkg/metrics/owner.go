// Copyright (C) 2026 ScyllaDB

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// Owner identifies the cluster and the task that series belong to.
// Task is empty for series that are not labeled with the task.
type Owner struct {
	Cluster string
	Task    string
}

// Owners returns the distinct owners of the series of the metric.
// Series without the cluster label are skipped.
func Owners(g *prometheus.GaugeVec) map[Owner]struct{} {
	owners := make(map[Owner]struct{})
	for m := range collect(g) {
		var data dto.Metric
		if err := m.Write(&data); err != nil {
			continue
		}
		var o Owner
		for _, l := range data.GetLabel() {
			switch l.GetName() {
			case "cluster":
				o.Cluster = l.GetValue()
			case "task":
				o.Task = l.GetValue()
			}
		}
		if o.Cluster != "" {
			owners[o] = struct{}{}
		}
	}
	return owners
}

// DeleteOwned removes all series of the metric that belong to the owner,
// and returns their number.
func DeleteOwned(g *prometheus.GaugeVec, o Owner) int {
	l := prometheus.Labels{"cluster": o.Cluster}
	if o.Task != "" {
		l["task"] = o.Task
	}
	return g.DeletePartialMatch(l)
}

func gaugeVecs(cs []prometheus.Collector) []*prometheus.GaugeVec {
	out := make([]*prometheus.GaugeVec, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.(*prometheus.GaugeVec))
	}
	return out
}

// GaugeVecs returns all cluster metrics.
func (m ClusterMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }

// GaugeVecs returns all scheduler metrics.
func (m SchedulerMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }

// GaugeVecs returns all backup metrics.
func (m BackupMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }

// GaugeVecs returns all repair metrics.
func (m RepairMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }

// GaugeVecs returns all tablet repair metrics.
func (m TabletRepairMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }

// GaugeVecs returns all restore metrics.
func (m RestoreMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }

// GaugeVecs returns all 1-1-restore metrics.
func (m One2OneRestoreMetrics) GaugeVecs() []*prometheus.GaugeVec { return gaugeVecs(m.all()) }
