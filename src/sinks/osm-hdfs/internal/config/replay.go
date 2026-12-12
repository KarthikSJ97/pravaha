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
	topic, err := p.HDFSSinkNormalizedTopic()
	if err != nil {
		return err
	}
	cfg.NormalizedTopic = topic
	cfg.ConsumerGroup = p.ConsumerGroup(cfg.ConsumerGroup)
	cfg.HDFSPathPrefix = p.HDFSPathPrefix()
	cfg.CheckpointPath = p.HDFSSinkCheckpointPath(cfg.HDFSDevRoot)
	cfg.QuarantinePath = p.HDFSSinkQuarantinePath(cfg.HDFSDevRoot)
	return nil
}