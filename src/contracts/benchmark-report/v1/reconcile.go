package v1

// BuildReconciliation derives slice-5 checks from dataset size and metric totals.
func BuildReconciliation(datasetUnits int, m MetricsSnapshot) Reconciliation {
	complete := m.RunnerMessagesPublished > 0 &&
		m.NormalizerEventsPublished > 0 &&
		m.HDFSRecordsCommitted > 0 &&
		m.RunnerPublishErrors == 0

	notes := "Replay topic may include units from earlier runs; compare dataset_units to runner delta, not normalizer raw_messages total."
	if datasetUnits > 0 && m.RunnerMessagesPublished < uint64(datasetUnits) {
		notes += " Runner published fewer messages than dataset units in this snapshot."
	}

	return Reconciliation{
		DatasetUnits:         datasetUnits,
		RunnerPublished:      m.RunnerMessagesPublished,
		HDFSRecordsCommitted: m.HDFSRecordsCommitted,
		PipelineComplete:     complete,
		Notes:                notes,
	}
}