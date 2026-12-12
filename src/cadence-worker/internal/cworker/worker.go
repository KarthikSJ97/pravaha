package cworker

import (
	"fmt"

	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/lifecycwf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/ping"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/reconcilwf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/replaywf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/snapshotwf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/sparkwf"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/worker"
)

// Options maps Pravaha config onto the Cadence worker.
func Options(maxConcurrentActivities int) worker.Options {
	if maxConcurrentActivities <= 0 {
		maxConcurrentActivities = 10
	}
	return worker.Options{
		MaxConcurrentActivityExecutionSize: maxConcurrentActivities,
	}
}

// New builds a Cadence worker for domain/task list and registers workflows.
func New(service workflowserviceclient.Interface, domain, taskList string, opts worker.Options, replayActs *replaywf.Activities, sparkActs *sparkwf.Activities, reconcileActs *reconcilwf.Activities, lifecycleActs *lifecycwf.Activities) (worker.Worker, error) {
	if service == nil {
		return nil, fmt.Errorf("cadence service client is nil")
	}
	if domain == "" || taskList == "" {
		return nil, fmt.Errorf("domain and task list are required")
	}
	w, err := worker.NewV2(service, domain, taskList, opts)
	if err != nil {
		return nil, err
	}
	ping.Register(w)
	snapshotwf.Register(w, nil)
	replaywf.Register(w, replayActs)
	sparkwf.Register(w, sparkActs)
	reconcilwf.Register(w, reconcileActs)
	lifecycwf.Register(w, lifecycleActs)
	return w, nil
}
