package slo

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
)

type fakeQuerier struct {
	value model.Value
	err   error
}

func (f fakeQuerier) Query(context.Context, string, time.Time, ...promv1.Option) (model.Value, promv1.Warnings, promv1.Infos, error) {
	return f.value, nil, nil, f.err
}

func vector(values ...float64) model.Vector {
	out := make(model.Vector, 0, len(values))
	for _, v := range values {
		out = append(out, &model.Sample{Value: model.SampleValue(v)})
	}
	return out
}

func TestPrometheusCheck(t *testing.T) {
	tests := []struct {
		name    string
		q       fakeQuerier
		want    Result
		wantErr bool
	}{
		{"below threshold", fakeQuerier{value: vector(0.01)}, Result{Value: 0.01, Threshold: 0.05}, false},
		{"equal is not a breach", fakeQuerier{value: vector(0.05)}, Result{Value: 0.05, Threshold: 0.05}, false},
		{"largest sample wins", fakeQuerier{value: vector(0.01, 0.2, 0.03)}, Result{Value: 0.2, Threshold: 0.05, Breached: true}, false},
		{"NaN samples ignored", fakeQuerier{value: vector(math.NaN(), 0.06)}, Result{Value: 0.06, Threshold: 0.05, Breached: true}, false},
		{"empty vector is no data", fakeQuerier{value: vector()}, Result{Threshold: 0.05, NoData: true}, false},
		{"all NaN is no data", fakeQuerier{value: vector(math.NaN())}, Result{Threshold: 0.05, NoData: true}, false},
		{"scalar", fakeQuerier{value: &model.Scalar{Value: 1}}, Result{Value: 1, Threshold: 0.05, Breached: true}, false},
		{"nil value is no data", fakeQuerier{}, Result{Threshold: 0.05, NoData: true}, false},
		{"matrix is rejected", fakeQuerier{value: model.Matrix{}}, Result{}, true},
		{"query error", fakeQuerier{err: errors.New("boom")}, Result{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewPrometheusWithQuerier(tt.q, "up", 0.05)
			got, err := p.Check(context.Background())
			if (err != nil) != tt.wantErr {
				t.Fatalf("Check() err = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("Check() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestNewPrometheusAgainstHTTPServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000000,"0.5"]}]}}`))
	}))
	defer srv.Close()

	p, err := NewPrometheus(srv.URL, "sum(rate(errors[1m]))", 0.1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Check(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !got.Breached || got.Value != 0.5 {
		t.Fatalf("Check() = %+v, want breached at 0.5", got)
	}
}

func TestNewPrometheusRejectsEmptyQuery(t *testing.T) {
	if _, err := NewPrometheus("http://localhost:9090", "", 1); err == nil {
		t.Fatal("expected error for empty query")
	}
}

func TestNewPrometheusRejectsBadAddress(t *testing.T) {
	if _, err := NewPrometheus("://bad", "up", 1); err == nil {
		t.Fatal("expected error for bad address")
	}
}
