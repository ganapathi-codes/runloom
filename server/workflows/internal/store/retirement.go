package store

import (
	"context"
	"errors"
	"time"
)

var ErrRetired = errors.New("workflow is retired")
var ErrReleaseChanged = errors.New("refresh publish history before retiring the current releases")

// Retirement belongs to the workflow identity, independently of its snapshots.
func (s *projectStore) RetirePublished(ctx context.Context, id string, through int) error {
	if through < 0 || !projectDefinitionID.MatchString(id) {
		return ErrReleaseChanged
	}
	retired, err := s.Retirements(ctx)
	if err != nil {
		return err
	}
	if _, ok := retired[id]; ok {
		return nil
	}
	latest, err := s.getDefinition(id, nil)
	if through == 0 && errors.Is(err, ErrNotFound) {
		latest, err = s.getDefinition(id, &through)
	}
	if err != nil {
		return err
	}
	if latest.Version != through {
		return ErrReleaseChanged
	}
	return s.updateScope(ctx, "retirements", func(c *ProjectCatalog) error {
		if c.Retirements == nil {
			c.Retirements = make(map[string]time.Time)
		}
		if _, ok := c.Retirements[id]; !ok {
			c.Retirements[id] = time.Now().UTC()
			if c.PendingSchedulePauses == nil {
				c.PendingSchedulePauses = make(map[string]bool)
			}
			c.PendingSchedulePauses[id] = true
		}
		return nil
	})
}

func (s *projectStore) Retirements(ctx context.Context) (map[string]time.Time, error) {
	c, _, err := s.read(ctx, "retirements")
	return c.Retirements, err
}

func (s *projectStore) CompleteSchedulePauses(ctx context.Context, id string) error {
	return s.updateScope(ctx, "retirements", func(c *ProjectCatalog) error { delete(c.PendingSchedulePauses, id); return nil })
}

func (s *projectStore) markRetired(items []Summary) ([]Summary, error) {
	c, _, err := s.read(context.Background(), "retirements")
	if err != nil {
		return nil, err
	}
	for i := range items {
		_, items[i].Retired = c.Retirements[items[i].ID]
		items[i].SchedulePausePending = c.PendingSchedulePauses[items[i].ID]
	}
	return items, nil
}
