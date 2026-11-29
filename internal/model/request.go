// Package model defines shared data exchanged by the experiment components.
package model

type RequestType string

const (
	RequestShort RequestType = "short"
	RequestLong  RequestType = "long"
)

type ResponseStatus string

const (
	ResponseSuccess ResponseStatus = "success"
	ResponseError   ResponseStatus = "error"
)

// ProcessRequest is the payload of POST /process.
type ProcessRequest struct {
	RequestID   string      `json:"request_id"`
	RequestType RequestType `json:"request_type"`
}

// ProcessResponse is returned by a backend. Missing durations are distinct
// from measured zero durations, for example when a request is rejected.
type ProcessResponse struct {
	RequestID     string         `json:"request_id"`
	ServerID      string         `json:"server_id"`
	QueueTimeMS   *float64       `json:"queue_time_ms,omitempty"`
	ServiceTimeMS *float64       `json:"service_time_ms,omitempty"`
	Status        ResponseStatus `json:"status"`
	ErrorType     string         `json:"error_type,omitempty"`
}
