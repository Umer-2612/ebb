// Package slo checks a Prometheus query against a threshold so the
// controller can pause draining while a service is unhealthy.
package slo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	promapi "github.com/prometheus/client_golang/api"
	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
)

// Result is the outcome of one check.
type Result struct {
	Value     float64
	Threshold float64
	// NoData is true when the query returned no samples. That is treated as
	// healthy: error-rate queries often return nothing when there is no traffic.
	NoData   bool
	Breached bool
}

// Checker reports whether the guarded SLO is currently breached.
type Checker interface {
	Check(ctx context.Context) (Result, error)
}

// Querier is the subset of the Prometheus API that Prometheus needs.
type Querier interface {
	Query(ctx context.Context, query string, ts time.Time, opts ...promv1.Option) (model.Value, promv1.Warnings, promv1.Infos, error)
}

// Prometheus evaluates an instant query and compares the largest sample to
// a threshold. A value strictly greater than the threshold is a breach.
type Prometheus struct {
	api       Querier
	query     string
	threshold float64
	now       func() time.Time
}

// NewPrometheus builds a checker against the Prometheus server at address.
func NewPrometheus(address, query string, threshold float64) (*Prometheus, error) {
	if query == "" {
		return nil, errors.New("slo: query is empty")
	}
	client, err := promapi.NewClient(promapi.Config{Address: address})
	if err != nil {
		return nil, fmt.Errorf("slo: create prometheus client: %w", err)
	}
	return NewPrometheusWithQuerier(promv1.NewAPI(client), query, threshold), nil
}

// NewPrometheusWithQuerier is NewPrometheus with an injected API, for tests.
func NewPrometheusWithQuerier(q Querier, query string, threshold float64) *Prometheus {
	return &Prometheus{api: q, query: query, threshold: threshold, now: time.Now}
}

// Check runs the query once.
func (p *Prometheus) Check(ctx context.Context) (Result, error) {
	value, _, _, err := p.api.Query(ctx, p.query, p.now())
	if err != nil {
		return Result{}, fmt.Errorf("slo: query %q: %w", p.query, err)
	}

	v, ok, err := largest(value)
	if err != nil {
		return Result{}, err
	}
	if !ok {
		return Result{Threshold: p.threshold, NoData: true}, nil
	}
	return Result{Value: v, Threshold: p.threshold, Breached: v > p.threshold}, nil
}

// largest returns the biggest non-NaN sample in a vector or scalar result.
func largest(value model.Value) (float64, bool, error) {
	switch v := value.(type) {
	case *model.Scalar:
		f := float64(v.Value)
		return f, !math.IsNaN(f), nil
	case model.Vector:
		best, found := math.Inf(-1), false
		for _, s := range v {
			f := float64(s.Value)
			if math.IsNaN(f) {
				continue
			}
			if f > best {
				best = f
			}
			found = true
		}
		return best, found, nil
	case nil:
		return 0, false, nil
	default:
		return 0, false, fmt.Errorf("slo: unsupported result type %s, want scalar or vector", value.Type())
	}
}
