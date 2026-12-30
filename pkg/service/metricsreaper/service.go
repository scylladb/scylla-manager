// Copyright (C) 2026 ScyllaDB

// Package metricsreaper removes metrics that outlived what they describe.
package metricsreaper

import (
	"context"
	"slices"
	"time"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/scylladb/go-log"

	"github.com/scylladb/scylla-manager/v3/pkg/metrics"
	"github.com/scylladb/scylla-manager/v3/pkg/service/cluster"
	"github.com/scylladb/scylla-manager/v3/pkg/service/healthcheck"
	"github.com/scylladb/scylla-manager/v3/pkg/service/scheduler"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// DefaultInterval is the default time between consecutive cleanups.
const DefaultInterval = time.Minute

// Metrics consists of all metrics labeled with the cluster.
// Health check metrics are missing, because they are global.
type Metrics struct {
	Cluster        metrics.ClusterMetrics
	Scheduler      metrics.SchedulerMetrics
	Backup         metrics.BackupMetrics
	Repair         metrics.RepairMetrics
	TabletRepair   metrics.TabletRepairMetrics
	Restore        metrics.RestoreMetrics
	One2OneRestore metrics.One2OneRestoreMetrics
}

// ClusterLister lists clusters existing in SM DB.
type ClusterLister interface {
	ListClusters(ctx context.Context, f *cluster.Filter) ([]*cluster.Cluster, error)
}

// TaskLister lists cluster tasks existing in SM DB.
type TaskLister interface {
	ListTasks(ctx context.Context, clusterID uuid.UUID, filter scheduler.ListFilter) ([]*scheduler.TaskListItem, error)
}

// Service periodically removes metric series without an owner:
//   - all series of a deleted cluster,
//   - series labeled with a deleted task,
//   - series not labeled with the task, when the cluster has no task that could report them.
//
// Series of tasks that are not running are kept, as they describe the last run.
//
// Comparing metrics with SM DB from time to time, instead of removing them at the time
// of the deletion, also covers series reported by a run that outlived its task or cluster.
type Service struct {
	sources  []source
	clusters ClusterLister
	tasks    TaskLister
	interval time.Duration
	logger   log.Logger
}

// source describes metrics that share the same rules of ownership.
type source struct {
	metrics []*prometheus.GaugeVec
	// reportedBy returns true if the task can report the metrics.
	// When nil, series not labeled with the task live as long as the cluster.
	reportedBy func(t *scheduler.Task) bool
	// usesOwnTaskID returns true if the task can report the metrics with a task ID
	// unknown to the scheduler. Series with such ID can't be matched with
	// the task, so they are all kept as long as any such task exists.
	usesOwnTaskID func(t *scheduler.Task) bool
}

// NewService returns new Service.
func NewService(m Metrics, clusters ClusterLister, tasks TaskLister, interval time.Duration, logger log.Logger) *Service {
	return &Service{
		sources:  sources(m),
		clusters: clusters,
		tasks:    tasks,
		interval: interval,
		logger:   logger,
	}
}

func sources(m Metrics) []source {
	out := []source{
		{metrics: m.Cluster.GaugeVecs()},
		{metrics: m.Scheduler.GaugeVecs()},
		{metrics: m.Backup.GaugeVecs(), reportedBy: ofType(scheduler.BackupTask)},
		{
			metrics:    m.Repair.GaugeVecs(),
			reportedBy: ofType(scheduler.RepairTask, scheduler.RestoreTask, scheduler.One2OneRestoreTask),
			// Restore runs repair on its own, with a generated task ID
			usesOwnTaskID: ofType(scheduler.RestoreTask, scheduler.One2OneRestoreTask),
		},
		{metrics: m.TabletRepair.GaugeVecs(), reportedBy: ofType(scheduler.TabletRepairTask)},
		{metrics: m.Restore.GaugeVecs(), reportedBy: ofType(scheduler.RestoreTask)},
		{metrics: m.One2OneRestore.GaugeVecs(), reportedBy: ofType(scheduler.One2OneRestoreTask)},
	}
	for _, mode := range []healthcheck.Mode{healthcheck.CQLMode, healthcheck.RESTMode, healthcheck.AlternatorMode} {
		out = append(out, source{metrics: healthcheck.GaugeVecs(mode), reportedBy: enabledHealthcheck(mode)})
	}
	return out
}

func ofType(types ...scheduler.TaskType) func(t *scheduler.Task) bool {
	return func(t *scheduler.Task) bool {
		return slices.Contains(types, t.Type)
	}
}

// enabledHealthcheck differs from other tasks in requiring the task to be enabled.
// Health check describes the current state of the node, and not the last run,
// so its metrics are misleading as soon as nothing refreshes them.
func enabledHealthcheck(mode healthcheck.Mode) func(t *scheduler.Task) bool {
	return func(t *scheduler.Task) bool {
		if t.Type != scheduler.HealthCheckTask || !t.Enabled {
			return false
		}
		m, err := healthcheck.ModeFromProperties(t.Properties)
		// Keep metrics when in doubt
		return err != nil || m == mode
	}
}

// Run removes metrics without an owner every interval until ctx is canceled.
func (s *Service) Run(ctx context.Context) {
	t := time.NewTicker(s.interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.Reap(ctx); err != nil && ctx.Err() == nil {
				s.logger.Error(ctx, "Failed to remove metrics without an owner", "error", err)
			}
		}
	}
}

// Reap removes metrics without an owner.
// It doesn't remove anything if it can't list all clusters and tasks.
func (s *Service) Reap(ctx context.Context) error {
	// The order is important. Clusters and tasks are saved in SM DB before their
	// metrics are set, so all owners collected here, that are missing from
	// SM DB queried afterwards, must have been deleted.
	type candidate struct {
		src    source
		metric *prometheus.GaugeVec
		owners map[metrics.Owner]struct{}
	}
	var candidates []candidate
	for _, src := range s.sources {
		for _, m := range src.metrics {
			if owners := metrics.Owners(m); len(owners) > 0 {
				candidates = append(candidates, candidate{src: src, metric: m, owners: owners})
			}
		}
	}

	tasks, err := s.clusterTasks(ctx)
	if err != nil {
		return err
	}

	deleted := 0
	for _, c := range candidates {
		for o := range c.owners {
			if ts, ok := tasks[o.Cluster]; !ok || !c.src.owned(o, ts) {
				deleted += metrics.DeleteOwned(c.metric, o)
			}
		}
	}
	if deleted > 0 {
		s.logger.Info(ctx, "Removed metrics without an owner", "series", deleted)
	}
	return nil
}

// clusterTasks returns tasks of all clusters, including the deleted ones.
// SM DB keeps deleted tasks, which allows for telling them from unknown ones.
func (s *Service) clusterTasks(ctx context.Context) (map[string][]*scheduler.TaskListItem, error) {
	clusters, err := s.clusters.ListClusters(ctx, &cluster.Filter{})
	if err != nil {
		return nil, errors.Wrap(err, "list clusters")
	}
	out := make(map[string][]*scheduler.TaskListItem, len(clusters))
	for _, c := range clusters {
		// Filter.Short can't be used, as it skips task properties
		tasks, err := s.tasks.ListTasks(ctx, c.ID, scheduler.ListFilter{Disabled: true, Deleted: true})
		if err != nil {
			return nil, errors.Wrapf(err, "list cluster %s tasks", c.ID)
		}
		out[c.ID.String()] = tasks
	}
	return out, nil
}

// owned returns true if series of the owner should be kept given all tasks of its cluster.
func (src source) owned(o metrics.Owner, tasks []*scheduler.TaskListItem) bool {
	if o.Task == "" {
		return src.reportedBy == nil || anyExisting(tasks, src.reportedBy)
	}
	for _, t := range tasks {
		if t.ID.String() == o.Task {
			return !t.Deleted
		}
	}
	return src.usesOwnTaskID != nil && anyExisting(tasks, src.usesOwnTaskID)
}

func anyExisting(tasks []*scheduler.TaskListItem, f func(t *scheduler.Task) bool) bool {
	return slices.ContainsFunc(tasks, func(t *scheduler.TaskListItem) bool {
		return !t.Deleted && f(&t.Task)
	})
}
