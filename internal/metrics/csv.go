package metrics

import (
	"encoding/csv"
	"io"
	"strconv"
	"time"
)

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
func optionalTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return stamp(*t)
}
func number(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
func optionalNumber(v *float64) string {
	if v == nil {
		return ""
	}
	return number(*v)
}
func integer(v int64) string { return strconv.FormatInt(v, 10) }
func optionalInt(v *int) string {
	if v == nil {
		return ""
	}
	return strconv.Itoa(*v)
}
func RequestCSV(w io.Writer) (*csv.Writer, error) {
	c := csv.NewWriter(w)
	err := c.Write([]string{"experiment_id", "run_id", "request_id", "algorithm", "backend_id", "request_type", "scheduled_at", "started_at", "finished_at", "latency_ms", "queue_time_ms", "service_time_ms", "status_code", "success", "error_type", "phase", "error_detail"})
	return c, err
}
func WriteRequest(c *csv.Writer, r RequestRecord) error {
	return c.Write([]string{r.ExperimentID, r.RunID, r.RequestID, string(r.Algorithm), r.BackendID, string(r.RequestType), stamp(r.ScheduledAt), optionalTime(r.StartedAt), optionalTime(r.FinishedAt), optionalNumber(r.LatencyMS), optionalNumber(r.QueueTimeMS), optionalNumber(r.ServiceTimeMS), optionalInt(r.StatusCode), strconv.FormatBool(r.Success), string(r.ErrorType), string(r.Phase), r.ErrorDetail})
}
func ServerCSV(w io.Writer) (*csv.Writer, error) {
	c := csv.NewWriter(w)
	err := c.Write([]string{"timestamp", "backend_id", "active_requests", "busy_workers", "queue_length", "completed_total", "rejected_total", "canceled_total", "service_time_ms"})
	return c, err
}
func WriteServer(c *csv.Writer, s ServerSnapshot) error {
	return c.Write([]string{stamp(s.Timestamp), s.BackendID, integer(s.ActiveRequests), integer(s.BusyWorkers), integer(s.QueueLength), integer(s.CompletedTotal), integer(s.RejectedTotal), integer(s.CanceledTotal), number(s.ServiceTimeMS)})
}
func BalancerCSV(w io.Writer) (*csv.Writer, error) {
	c := csv.NewWriter(w)
	err := c.Write([]string{"timestamp", "algorithm", "backend_id", "in_flight", "assigned_total", "finished_total"})
	return c, err
}
func WriteBalancer(c *csv.Writer, s BalancerSnapshot) error {
	for _, b := range s.Backends {
		if err := c.Write([]string{stamp(s.Timestamp), s.Algorithm, b.BackendID, integer(b.InFlight), integer(b.AssignedTotal), integer(b.FinishedTotal)}); err != nil {
			return err
		}
	}
	return nil
}
