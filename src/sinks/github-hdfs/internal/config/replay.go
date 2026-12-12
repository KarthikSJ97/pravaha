package config

import (
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

func applyIngestionProfile(cfg *Config) error {
	p, err := replay.LoadProfile()
	if err != nil {
		return err
	}
	cfg.IngestionMode = p.Mode
	cfg.ReplayRunID = p.RunID
	if p.Mode != replay.ModeReplay {
		return nil
	}
	normTopic, rawTopic, err := p.GitHubHDFSSinkTopics()
	if err != nil {
		return err
	}
	cfg.HDFSPathPrefix = p.HDFSPathPrefix()
	cfg.Normalized.Topic = normTopic
	cfg.Normalized.ConsumerGroup = p.ConsumerGroup(cfg.Normalized.ConsumerGroup)
	cfg.Normalized.CheckpointPath = p.GitHubHDFSSinkNormalizedCheckpointPath(cfg.HDFSDevRoot)
	cfg.Normalized.QuarantinePath = p.GitHubHDFSSinkNormalizedQuarantinePath(cfg.HDFSDevRoot)
	cfg.Raw.Topic = rawTopic
	cfg.Raw.ConsumerGroup = p.ConsumerGroup(cfg.Raw.ConsumerGroup)
	cfg.Raw.CheckpointPath = p.GitHubHDFSSinkRawCheckpointPath(cfg.HDFSDevRoot)
	cfg.Raw.QuarantinePath = p.GitHubHDFSSinkRawQuarantinePath(cfg.HDFSDevRoot)
	return nil
}