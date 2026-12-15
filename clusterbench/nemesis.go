package clusterbench

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

// Optional driver fault-injection extensions used by the Jepsen Nemesis runner.
// Drivers that do not support a specific extension fall back gracefully to
// ClusterDriver's core fault methods (PartitionNode / KillNode / HealNetwork).

// LinkMatrixDriver exposes asymmetric per-link network partition controls.
type LinkMatrixDriver interface {
	BlockLink(from, to int) error
	SetPartitionGroups(groups [][]int) error
	SetMajoritiesRing() error
}

// PauseableDriver simulates SIGSTOP / long GC pauses on a node.
type PauseableDriver interface {
	PauseNode(nodeID int) error
	ResumeNode(nodeID int) error
}

// S3FaultDriver exposes S3Sim fault injection on drivers backed by object storage.
type S3FaultDriver interface {
	SetS3Fault(cfg S3FaultConfig) error
	ClearS3Fault() error
}

// LeaderAwareDriver reports the current leader node ID for a partition so
// kill-leader and partition-one can deterministically target the active leader.
type LeaderAwareDriver interface {
	LeaderNode(partition uint64) (int, bool)
}

// NemesisAction identifies an item in the Jepsen nemesis catalog.
type NemesisAction string

const (
	NemesisPartitionOne            NemesisAction = "partition-one"
	NemesisPartitionHalves         NemesisAction = "partition-halves"
	NemesisPartitionMajoritiesRing NemesisAction = "partition-majorities-ring"
	NemesisPartitionNodeFallback   NemesisAction = "partition-node-fallback"
	NemesisKillLeader              NemesisAction = "kill-leader"
	NemesisKillNode                NemesisAction = "kill-node"
	NemesisKillNodeFallback        NemesisAction = "kill-node-fallback"
	NemesisKillMajority            NemesisAction = "kill-majority"
	NemesisPauseNode               NemesisAction = "pause-node"
	NemesisS3Fault                 NemesisAction = "s3-fault"
	NemesisHeal                    NemesisAction = "heal"
)

// DefaultNemesisCatalog returns the full Jepsen nemesis catalog executed during
// B6 (jepsen-nemesis) campaigns.
func DefaultNemesisCatalog() []NemesisAction {
	return []NemesisAction{
		NemesisPartitionOne,
		NemesisPartitionHalves,
		NemesisPartitionMajoritiesRing,
		NemesisKillLeader,
		NemesisKillNode,
		NemesisKillMajority,
		NemesisPauseNode,
		NemesisS3Fault,
	}
}

// NemesisConfig configures a deterministic-seeded Jepsen nemesis schedule.
type NemesisConfig struct {
	Seed           int64
	Nodes          int
	Partitions     int
	FaultDuration  time.Duration
	RecoveryWindow time.Duration
	Steps          int
	Actions        []NemesisAction
}

// NemesisSummary captures what faults were attempted and succeeded during a
// Jepsen nemesis campaign.
type NemesisSummary struct {
	Seed             int64           `json:"seed"`
	StepsAttempted   int             `json:"steps_attempted"`
	StepsSucceeded   int             `json:"steps_succeeded"`
	AttemptedActions []NemesisAction `json:"attempted_actions"`
	SucceededActions []NemesisAction `json:"succeeded_actions,omitempty"`
	EventsLogged     int             `json:"events_logged"`
	Errors           []string        `json:"errors,omitempty"`
}

// RunNemesisSchedule executes a deterministic-seeded Jepsen nemesis campaign
// against drv, logging every fault start/stop into history as :process :nemesis
// and always healing + restarting killed nodes before returning. Any fault
// injection or recovery error is recorded in NemesisSummary.Errors so callers
// can fail the campaign instead of passing a degraded run.
func RunNemesisSchedule(
	ctx context.Context,
	drv ClusterDriver,
	s3sim *S3Sim,
	history *HistoryRecorder,
	cfg NemesisConfig,
) (summary NemesisSummary) {
	if cfg.Nodes <= 0 {
		cfg.Nodes = 3
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 1
	}
	if cfg.FaultDuration <= 0 {
		cfg.FaultDuration = 350 * time.Millisecond
	}
	if cfg.RecoveryWindow <= 0 {
		cfg.RecoveryWindow = 350 * time.Millisecond
	}
	actions := cfg.Actions
	if len(actions) == 0 {
		actions = DefaultNemesisCatalog()
	}
	steps := cfg.Steps
	if steps <= 0 {
		steps = len(actions)
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	summary = NemesisSummary{
		Seed: cfg.Seed,
	}

	record := func(action NemesisAction, phase, detail string) {
		summary.EventsLogged++
		if history != nil {
			history.RecordNemesis(NemesisEvent{
				TimeNS: time.Now().UnixNano(),
				Action: string(action),
				Phase:  phase,
				Detail: detail,
			})
		}
	}

	killedNodes := make(map[int]bool)
	pausedNodes := make(map[int]bool)

	healEverything := func(reason string) {
		record(NemesisHeal, "start", reason)
		if err := drv.HealNetwork(); err != nil {
			summary.Errors = append(summary.Errors, fmt.Sprintf("heal(%s): %v", reason, err))
		}
		if s3sim != nil {
			s3sim.ClearFaults()
		}
		if s3d, ok := drv.(S3FaultDriver); ok {
			if err := s3d.ClearS3Fault(); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("clear-s3-fault(%s): %v", reason, err))
			}
		}
		if pd, ok := drv.(PauseableDriver); ok {
			for id := range pausedNodes {
				if err := pd.ResumeNode(id); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("resume node %d (%s): %v", id, reason, err))
				} else {
					delete(pausedNodes, id)
				}
			}
		} else {
			clear(pausedNodes)
		}
		for id := range killedNodes {
			rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := drv.RestartNode(rctx, id); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("restart node %d (%s): %v", id, reason, err))
			} else {
				delete(killedNodes, id)
			}
			cancel()
		}
		record(NemesisHeal, "stop", reason)
	}
	defer healEverything("final-cleanup")

	pickTargetLeaderWithFound := func(waitCtx context.Context, retry bool) (int, bool) {
		part := uint64(rng.Intn(cfg.Partitions) + 1)
		if ld, ok := drv.(LeaderAwareDriver); ok {
			attempts := 1
			if retry {
				attempts = 10 // up to ~200ms to ride out brief elections
			}
			for attempt := 0; attempt < attempts; attempt++ {
				if id, found := ld.LeaderNode(part); found && id >= 1 && id <= cfg.Nodes {
					return id, true
				}
				for p := uint64(1); p <= uint64(cfg.Partitions); p++ {
					if id, found := ld.LeaderNode(p); found && id >= 1 && id <= cfg.Nodes {
						return id, true
					}
				}
				if attempt+1 < attempts {
					if err := SleepContext(waitCtx, 20*time.Millisecond); err != nil {
						break
					}
				}
			}
		}
		return 1 + rng.Intn(cfg.Nodes), false
	}
	pickTargetLeader := func() int {
		id, _ := pickTargetLeaderWithFound(ctx, false)
		return id
	}

	for step := 0; step < steps; step++ {
		if ctx.Err() != nil {
			summary.Errors = append(summary.Errors, fmt.Sprintf("nemesis cancelled at step %d/%d: %v", step, steps, ctx.Err()))
			break
		}
		var act NemesisAction
		if step < len(actions) {
			act = actions[step]
		} else {
			act = actions[rng.Intn(len(actions))]
		}
		executedAct := act
		summary.StepsAttempted++
		summary.AttemptedActions = append(summary.AttemptedActions, act)
		errCountBefore := len(summary.Errors)

		switch act {
		case NemesisPartitionOne:
			target := pickTargetLeader()
			detail := fmt.Sprintf("node=%d", target)
			record(act, "start", detail)
			if err := drv.PartitionNode(target); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s: %v", act, err))
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			if err := drv.HealNetwork(); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s heal: %v", act, err))
			}
			record(act, "stop", detail)

		case NemesisPartitionHalves:
			mid := cfg.Nodes / 2
			if mid < 1 {
				mid = 1
			}
			left := make([]int, 0, mid)
			right := make([]int, 0, cfg.Nodes-mid)
			perm := rng.Perm(cfg.Nodes)
			for i, p := range perm {
				if i < mid {
					left = append(left, p+1)
				} else {
					right = append(right, p+1)
				}
			}
			detail := fmt.Sprintf("left=%v right=%v", left, right)
			record(act, "start", detail)
			if lm, ok := drv.(LinkMatrixDriver); ok {
				if err := lm.SetPartitionGroups([][]int{left, right}); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s: %v", act, err))
				}
			} else {
				for _, id := range left {
					if err := drv.PartitionNode(id); err != nil {
						summary.Errors = append(summary.Errors, fmt.Sprintf("%s(%d): %v", act, id, err))
					}
				}
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			if err := drv.HealNetwork(); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s heal: %v", act, err))
			}
			record(act, "stop", detail)

		case NemesisPartitionMajoritiesRing:
			if lm, ok := drv.(LinkMatrixDriver); ok {
				detail := fmt.Sprintf("nodes=%d", cfg.Nodes)
				record(act, "start", detail)
				if err := lm.SetMajoritiesRing(); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s: %v", act, err))
				}
				_ = SleepContext(ctx, cfg.FaultDuration)
				if err := drv.HealNetwork(); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s heal: %v", act, err))
				}
				record(act, "stop", detail)
			} else {
				executedAct = NemesisPartitionNodeFallback
				detail := "node=1 (no LinkMatrixDriver)"
				record(executedAct, "start", detail)
				if err := drv.PartitionNode(1); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s: %v", executedAct, err))
				}
				_ = SleepContext(ctx, cfg.FaultDuration)
				if err := drv.HealNetwork(); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s heal: %v", executedAct, err))
				}
				record(executedAct, "stop", detail)
			}

		case NemesisKillLeader:
			target, foundLeader := pickTargetLeaderWithFound(ctx, true)
			detail := fmt.Sprintf("node=%d", target)
			if !foundLeader {
				executedAct = NemesisKillNodeFallback
				detail = fmt.Sprintf("node=%d (no leader detected)", target)
			}
			record(executedAct, "start", detail)
			if err := drv.KillNode(ctx, target); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s(%d): %v", executedAct, target, err))
			} else {
				killedNodes[target] = true
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			if killedNodes[target] {
				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if err := drv.RestartNode(rctx, target); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("restart(%d): %v", target, err))
				} else {
					delete(killedNodes, target)
				}
				cancel()
			}
			record(executedAct, "stop", detail)

		case NemesisKillNode:
			target := 1 + rng.Intn(cfg.Nodes)
			detail := fmt.Sprintf("node=%d", target)
			record(act, "start", detail)
			if err := drv.KillNode(ctx, target); err != nil {
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s(%d): %v", act, target, err))
			} else {
				killedNodes[target] = true
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			if killedNodes[target] {
				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if err := drv.RestartNode(rctx, target); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("restart(%d): %v", target, err))
				} else {
					delete(killedNodes, target)
				}
				cancel()
			}
			record(act, "stop", detail)

		case NemesisKillMajority:
			maj := cfg.Nodes/2 + 1
			perm := rng.Perm(cfg.Nodes)
			targets := make([]int, 0, maj)
			for i := 0; i < maj; i++ {
				targets = append(targets, perm[i]+1)
			}
			detail := fmt.Sprintf("nodes=%v", targets)
			record(act, "start", detail)
			for _, id := range targets {
				if err := drv.KillNode(ctx, id); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s(%d): %v", act, id, err))
				} else {
					killedNodes[id] = true
				}
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			for _, id := range targets {
				if killedNodes[id] {
					rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					if err := drv.RestartNode(rctx, id); err != nil {
						summary.Errors = append(summary.Errors, fmt.Sprintf("restart(%d): %v", id, err))
					} else {
						delete(killedNodes, id)
					}
					cancel()
				}
			}
			record(act, "stop", detail)

		case NemesisPauseNode:
			target := pickTargetLeader()
			detail := fmt.Sprintf("node=%d", target)
			record(act, "start", detail)
			if pd, ok := drv.(PauseableDriver); ok {
				if err := pd.PauseNode(target); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s(%d): %v", act, target, err))
				} else {
					pausedNodes[target] = true
				}
			} else {
				if err := drv.PartitionNode(target); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s(fallback %d): %v", act, target, err))
				}
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			if pd, ok := drv.(PauseableDriver); ok && pausedNodes[target] {
				if err := pd.ResumeNode(target); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("resume(%d): %v", target, err))
				} else {
					delete(pausedNodes, target)
				}
			} else {
				if err := drv.HealNetwork(); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s heal: %v", act, err))
				}
			}
			record(act, "stop", detail)

		case NemesisS3Fault:
			s3d, hasS3Drv := drv.(S3FaultDriver)
			if s3sim == nil && !hasS3Drv {
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s: neither S3Sim nor S3FaultDriver is available", act))
				break
			}
			fcfg := S3FaultConfig{
				ExtraPutLatency: 15 * time.Millisecond,
				ExtraGetLatency: 10 * time.Millisecond,
				Error503Rate:    0.35,
				Seed:            cfg.Seed + int64(step+1)*31,
			}
			detail := "503_rate=0.35 extra_put=15ms"
			record(act, "start", detail)
			if s3sim != nil {
				s3sim.SetFaultInjection(fcfg)
			}
			if hasS3Drv {
				if err := s3d.SetS3Fault(fcfg); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s: %v", act, err))
				}
			}
			_ = SleepContext(ctx, cfg.FaultDuration)
			if s3sim != nil {
				s3sim.ClearFaults()
			}
			if hasS3Drv {
				if err := s3d.ClearS3Fault(); err != nil {
					summary.Errors = append(summary.Errors, fmt.Sprintf("%s clear: %v", act, err))
				}
			}
			record(act, "stop", detail)

		case NemesisHeal:
			healEverything("scheduled")

		default:
			summary.Errors = append(summary.Errors, fmt.Sprintf("unknown nemesis action %q", act))
		}

		if len(summary.Errors) == errCountBefore {
			summary.StepsSucceeded++
			summary.SucceededActions = append(summary.SucceededActions, executedAct)
		}

		if err := SleepContext(ctx, cfg.RecoveryWindow); err != nil {
			summary.Errors = append(summary.Errors, fmt.Sprintf("nemesis recovery wait cancelled after step %d/%d: %v", step+1, steps, err))
			break
		}
	}

	return summary
}
