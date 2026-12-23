// loadtest submits evaluation runs through the public API, waits for every run
// to finish, and reports throughput and latency measured by PostgreSQL.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pgstore "github.com/DaleCoopTP/orchestration-core/internal/postgres"
	"github.com/google/uuid"
)

type settings struct {
	api        string
	profile    string
	runs       int
	samples    int
	submitters int
	timeout    time.Duration
	metrics    []string
	json       bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Getenv, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
}

func parse(args []string) (settings, error) {
	var s settings
	var metrics string
	flags := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	flags.StringVar(&s.api, "api", "http://127.0.0.1:8080", "public API base URL")
	flags.StringVar(&s.profile, "profile", "synthetic-echo", "run profile key")
	flags.IntVar(&s.runs, "runs", 10, "number of runs to create")
	flags.IntVar(&s.samples, "samples", 100, "dialogues per run, 1-100")
	flags.IntVar(&s.submitters, "submitters", 8, "concurrent create requests")
	flags.DurationVar(&s.timeout, "timeout", 10*time.Minute, "give up after this long")
	flags.StringVar(&metrics, "metrics", "", "comma-separated worker /metrics URLs, scraped once at the end")
	flags.BoolVar(&s.json, "json", false, "print the report as JSON")
	if err := flags.Parse(args); err != nil {
		return settings{}, err
	}
	if s.runs < 1 || s.samples < 1 || s.samples > 100 || s.submitters < 1 || s.timeout <= 0 || flags.NArg() != 0 {
		return settings{}, errors.New("invalid flags")
	}
	for _, target := range strings.Split(metrics, ",") {
		if target = strings.TrimSpace(target); target != "" {
			s.metrics = append(s.metrics, target)
		}
	}
	return s, nil
}

func run(ctx context.Context, args []string, lookup func(string) string, out io.Writer) error {
	s, err := parse(args)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	pool, err := pgstore.Open(ctx, lookup("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()

	client := newSubmitter(s.api, lookup("API_KEY"), s.profile, s.samples)
	runIDs, err := client.submit(ctx, uuid.NewString(), s.runs, s.submitters)
	if err != nil {
		return err
	}
	if err := waitTerminal(ctx, pool, runIDs); err != nil {
		return err
	}
	result, err := measure(ctx, pool, runIDs)
	if err != nil {
		return err
	}
	if result.QueueWait, err = scrapeQueueWait(ctx, s.metrics); err != nil {
		return err
	}
	if s.json {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(result)
	}
	return result.print(out)
}
