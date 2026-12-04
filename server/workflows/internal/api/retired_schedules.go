package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/example/runloom/workflows/internal/model"
	"github.com/example/runloom/workflows/internal/protection"
	"github.com/example/runloom/workflows/internal/store"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// Read the pinned schedule action, including children. The current draft can
// have a different dependency graph from the action already stored in Temporal.
func scheduleRetired(action client.ScheduleAction, retired map[string]time.Time) (bool, error) {
	if len(retired) == 0 {
		return false, nil
	}
	start, ok := action.(*client.ScheduleWorkflowAction)
	if !ok || len(start.Args) != 1 {
		return false, fmt.Errorf("unexpected Runloom schedule action")
	}
	payload, ok := start.Args[0].(*commonpb.Payload)
	if !ok {
		return false, fmt.Errorf("schedule input payload unavailable")
	}
	dc, err := protection.DataConverter()
	if err != nil {
		return false, err
	}
	var input model.RunInput
	if err := dc.FromPayload(payload, &input); err != nil {
		return false, err
	}
	if _, ok := retired[input.Definition.ID]; ok {
		return true, nil
	}
	for _, child := range input.Definitions {
		if _, ok := retired[child.ID]; ok {
			return true, nil
		}
	}
	return false, nil
}

func (s *Server) pauseRetiredSchedules(ctx context.Context, team, id string) error {
	if s.temporal == nil {
		return fmt.Errorf("Temporal schedule service unavailable")
	}
	schedules := s.temporal.ScheduleClient()
	it, err := schedules.List(ctx, client.ScheduleListOptions{PageSize: 100})
	if err != nil {
		return err
	}
	retired := map[string]time.Time{id: {}}
	for it.HasNext() {
		item, err := it.Next()
		if err != nil {
			return err
		}
		if !strings.HasPrefix(item.ID, schedulePrefix(team)) {
			continue
		}
		handle := schedules.GetHandle(ctx, item.ID)
		desc, err := handle.Describe(ctx)
		var missing *serviceerror.NotFound
		if errors.As(err, &missing) {
			continue
		}
		if err != nil {
			return err
		}
		if desc.Schedule.State != nil && desc.Schedule.State.Paused {
			continue
		}
		blocked, err := scheduleRetired(desc.Schedule.Action, retired)
		if err != nil {
			return err
		}
		if blocked {
			if err := handle.Pause(ctx, client.SchedulePauseOptions{Note: "Workflow retired"}); err != nil && !errors.As(err, &missing) {
				return err
			}
		}
	}
	return nil
}

func (s *Server) allowScheduleStart(ctx context.Context, handle client.ScheduleHandle) error {
	retired, err := s.modules.Catalog.Retirements(ctx)
	if err != nil || len(retired) == 0 {
		return err
	}
	desc, err := handle.Describe(ctx)
	if err != nil {
		return err
	}
	blocked, err := scheduleRetired(desc.Schedule.Action, retired)
	if blocked {
		return store.ErrRetired
	}
	return err
}
