package httpapi

import (
	"os"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/schedule"
)

// schedulePlanServiceOptions builds production defaults for the plan scheduler
// from environment variables. Tests inject their own PlanService instead.
func schedulePlanServiceOptions() schedule.PlanServiceOptions {
	opts := schedule.PlanServiceOptions{}
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_SCHEDULE_PLAN_INSTANCE_ID")); raw != "" {
		opts.InstanceID = raw
	}
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_SCHEDULE_PLAN_TICK_INTERVAL")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			opts.TickInterval = parsed
		}
	}
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_SCHEDULE_PLAN_CATCH_UP_GRACE")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil {
			if parsed <= 0 {
				// Negative disables catch-up (zero grace); zero would otherwise
				// select the default grace inside NewPlanService.
				opts.CatchUpGrace = -time.Nanosecond
			} else {
				opts.CatchUpGrace = parsed
			}
		} else if seconds, err := strconv.Atoi(raw); err == nil {
			if seconds <= 0 {
				opts.CatchUpGrace = -time.Nanosecond
			} else {
				opts.CatchUpGrace = time.Duration(seconds) * time.Second
			}
		}
	}
	return opts
}
