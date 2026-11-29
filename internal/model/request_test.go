package model_test

import (
	"encoding/json"
	"testing"

	"load-balancing-research/internal/model"
)

func TestProcessRequestJSON(t *testing.T) {
	req := model.ProcessRequest{
		RequestID:   "req-1",
		RequestType: model.RequestLong,
	}

	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}

	const want = `{"request_id":"req-1","request_type":"long"}`
	if string(data) != want {
		t.Fatalf("JSON = %s; want %s", data, want)
	}
}
