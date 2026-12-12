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
	raw, norm, err := p.GitHubNormalizerTopics()
	if err != nil {
		return err
	}
	cfg.RawInputTopic = raw
	cfg.NormalizedOutTopic = norm
	cfg.ConsumerGroup = p.ConsumerGroup(cfg.ConsumerGroup)
	cfg.CheckpointPath = p.GitHubNormalizerCheckpointPath()
	cfg.QuarantinePath = p.GitHubNormalizerQuarantinePath()
	return nil
}