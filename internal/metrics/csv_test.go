package metrics

import (
	"bytes"
	"encoding/csv"
	"testing"
	"time"
)

func TestRequestCSV(t *testing.T) {
	var b bytes.Buffer
	w, e := RequestCSV(&b)
	if e != nil {
		t.Fatal(e)
	}
	e = WriteRequest(w, RequestRecord{ScheduledAt: time.Now(), ErrorDetail: "a,b\nошибка", ErrorType: ErrorTransport})
	if e != nil {
		t.Fatal(e)
	}
	w.Flush()
	if w.Error() != nil {
		t.Fatal(w.Error())
	}
	rows, e := csv.NewReader(&b).ReadAll()
	if e != nil || len(rows) != 2 || rows[1][9] != "" || rows[1][16] != "a,b\nошибка" {
		t.Fatalf("%v %v", rows, e)
	}
}
