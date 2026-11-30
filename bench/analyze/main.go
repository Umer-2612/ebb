// Command analyze turns a k6 JSON output file and a pod sample CSV into the
// numbers the README reports: peak reconnects per second, abrupt closes and
// the most sessions any single pod held. With -deadline it also splits
// closes around a node's deadline for the spot benchmark.
//
//	go run ./bench/analyze -k6 results.json -pods pods.csv -label ebb
package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"
)

// Summary is what one benchmark run produces.
type Summary struct {
	Label              string         `json:"label"`
	Reconnects         int            `json:"reconnects"`
	PeakReconnectsPerS int            `json:"peakReconnectsPerSecond"`
	ClosesByCode       map[string]int `json:"closesByCode"`
	AbruptCloses       int            `json:"abruptCloses"`
	MaxPerPod          int            `json:"maxSessionsOnOnePod"`
	MaxPerPodName      string         `json:"maxSessionsPod,omitempty"`
	// Set only with -deadline: clean closes before the deadline (sessions
	// that moved in time) and abrupt closes at or after it (sessions still
	// open when the node went away).
	CleanBeforeDeadline *int `json:"cleanClosesBeforeDeadline,omitempty"`
	AbruptAtDeadline    *int `json:"abruptClosesAtOrAfterDeadline,omitempty"`
}

type point struct {
	Type   string `json:"type"`
	Metric string `json:"metric"`
	Data   struct {
		Time  time.Time         `json:"time"`
		Value float64           `json:"value"`
		Tags  map[string]string `json:"tags"`
	} `json:"data"`
}

// cleanCodes are close codes that mean the server or client closed on purpose.
var cleanCodes = map[string]bool{"1000": true, "1001": true}

func main() {
	k6Path := flag.String("k6", "", "k6 --out json file")
	podsPath := flag.String("pods", "", "CSV of unix_seconds,pod,connections samples (optional)")
	label := flag.String("label", "run", "name for this run")
	from := flag.Int64("from", 0, "ignore k6 points before this unix time (0 = no limit)")
	to := flag.Int64("to", 0, "ignore k6 points after this unix time (0 = no limit)")
	deadline := flag.Int64("deadline", 0, "unix time a node went away; splits closes before and after it (0 = off)")
	flag.Parse()

	w := window{from: *from, to: *to, deadline: *deadline}
	if err := run(*k6Path, *podsPath, *label, w, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "analyze:", err)
		os.Exit(1)
	}
}

// window limits which k6 points count. Zero bounds are open. A non-zero
// deadline also splits closes into before and at-or-after it.
type window struct{ from, to, deadline int64 }

func (w window) contains(t time.Time) bool {
	u := t.Unix()
	return (w.from == 0 || u >= w.from) && (w.to == 0 || u <= w.to)
}

func run(k6Path, podsPath, label string, w window, out io.Writer) error {
	if k6Path == "" {
		return errors.New("-k6 is required")
	}
	f, err := os.Open(k6Path) //nolint:gosec // CLI reads the path the user passed
	if err != nil {
		return fmt.Errorf("open k6 output: %w", err)
	}
	defer func() { _ = f.Close() }()

	s, err := summarizeK6(f, w)
	if err != nil {
		return err
	}
	s.Label = label

	if podsPath != "" {
		pf, err := os.Open(podsPath) //nolint:gosec // CLI reads the path the user passed
		if err != nil {
			return fmt.Errorf("open pod samples: %w", err)
		}
		defer func() { _ = pf.Close() }()
		if s.MaxPerPod, s.MaxPerPodName, err = maxPerPod(pf); err != nil {
			return err
		}
	}

	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(s)
}

func summarizeK6(r io.Reader, w window) (Summary, error) {
	s := Summary{ClosesByCode: map[string]int{}}
	perSecond := map[int64]int{}
	cleanBefore, abruptAfter := 0, 0

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var p point
		if err := json.Unmarshal(sc.Bytes(), &p); err != nil {
			return Summary{}, fmt.Errorf("decode k6 line: %w", err)
		}
		if p.Type != "Point" || !w.contains(p.Data.Time) {
			continue
		}
		n := int(p.Data.Value)
		switch p.Metric {
		case "ebb_reconnects":
			s.Reconnects += n
			perSecond[p.Data.Time.Unix()] += n
		case "ebb_closes":
			code := p.Data.Tags["code"]
			s.ClosesByCode[code] += n
			before := p.Data.Time.Unix() < w.deadline
			if !cleanCodes[code] {
				s.AbruptCloses += n
				if !before {
					abruptAfter += n
				}
			} else if before {
				cleanBefore += n
			}
		}
	}
	if err := sc.Err(); err != nil {
		return Summary{}, fmt.Errorf("read k6 output: %w", err)
	}
	for _, n := range perSecond {
		s.PeakReconnectsPerS = max(s.PeakReconnectsPerS, n)
	}
	if w.deadline != 0 {
		s.CleanBeforeDeadline, s.AbruptAtDeadline = &cleanBefore, &abruptAfter
	}
	return s, nil
}

func maxPerPod(r io.Reader) (int, string, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1 // skip malformed rows below instead of failing
	rows, err := cr.ReadAll()
	if err != nil {
		return 0, "", fmt.Errorf("read pod samples: %w", err)
	}
	best, bestPod := 0, ""
	for _, row := range rows {
		if len(row) != 3 {
			continue
		}
		n, err := strconv.Atoi(row[2])
		if err != nil {
			continue
		}
		if n > best {
			best, bestPod = n, row[1]
		}
	}
	return best, bestPod, nil
}
