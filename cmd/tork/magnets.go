package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"

	"github.com/melqtx/tork/internal/aggregator"
	"github.com/melqtx/tork/internal/config"
	"github.com/melqtx/tork/internal/provider"
	"github.com/melqtx/tork/internal/rank"
)

// magnetResolveWorkers bounds how many lazy magnet look-ups run at once.
const magnetResolveWorkers = 8

// runMagnets performs a headless search and prints magnet links to stdout so
// the results can be piped or handed to another tool (e.g. a remote
// qBittorrent). It never downloads anything locally. Results are ranked with
// tork's own scorer (resolution, source, seeders, trust) so the first line is
// the best pick.
//
//	tork magnets [-n N] [--json] "query"
func runMagnets(args []string) error {
	fs := flag.NewFlagSet("magnets", flag.ContinueOnError)
	limit := fs.Int("n", 10, "max results to print")
	asJSON := fs.Bool("json", false, "emit newline-delimited JSON instead of text")
	minSeeders := fs.Int("min-seeders", 1, "drop results below this many seeders")
	if err := fs.Parse(args); err != nil {
		return err
	}
	query := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if query == "" {
		return errors.New(`usage: tork magnets [-n N] [--json] [--min-seeders K] "query"`)
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	providers := enabledProviders(cfg)
	agg := aggregator.New(providers, cfg.SearchTimeout(), 2).
		WithFilter(provider.ContentFilter{HideNSFW: cfg.HideNSFW})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	results, status := agg.Search(ctx, query)
	seen := map[string]bool{}
	var all []provider.Result
	for results != nil || status != nil {
		select {
		case r, ok := <-results:
			if !ok {
				results = nil
				continue
			}
			if r.Seeders < *minSeeders {
				continue
			}
			if seen[r.Key()] {
				continue
			}
			seen[r.Key()] = true
			all = append(all, r)
		case _, ok := <-status:
			if !ok {
				status = nil
			}
		case <-ctx.Done():
			results, status = nil, nil
		}
	}

	// Rank with tork's scorer: quality (resolution/source/codec) + seeders +
	// health + trust, with CAM/dead releases sunk. Higher is better.
	sort.SliceStable(all, func(i, j int) bool {
		si := rank.Score(all[i], rank.Parse(all[i].Title), cfg.Ranking)
		sj := rank.Score(all[j], rank.Parse(all[j].Title), cfg.Ranking)
		return si > sj
	})
	if len(all) > *limit {
		all = all[:*limit]
	}
	if len(all) == 0 {
		return errors.New("no results")
	}

	magnets := resolveMagnets(ctx, providers, all)

	printed := 0
	for i, r := range all {
		magnet := magnets[i]
		if magnet == "" {
			continue
		}
		if *asJSON {
			fmt.Printf("{\"title\":%q,\"provider\":%q,\"seeders\":%d,\"size\":%q,\"magnet\":%q}\n",
				r.Title, r.Provider, r.Seeders, r.Size, magnet)
		} else {
			fmt.Printf("# %s  [%s · %d seeders · %s]\n%s\n\n", r.Title, r.Provider, r.Seeders, r.Size, magnet)
		}
		printed++
	}
	if printed == 0 {
		return errors.New("no results (magnets could not be resolved)")
	}
	return nil
}

// resolveMagnets resolves each result's magnet, concurrently for the lazy
// providers that need a follow-up fetch. The returned slice is index-aligned
// with results; unresolved entries are empty strings.
func resolveMagnets(ctx context.Context, providers []provider.Provider, results []provider.Result) []string {
	out := make([]string, len(results))
	sem := make(chan struct{}, magnetResolveWorkers)
	var wg sync.WaitGroup
	for i, r := range results {
		wg.Add(1)
		go func(i int, r provider.Result) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if m, err := resolveMagnet(ctx, providers, r); err == nil {
				out[i] = m
			}
		}(i, r)
	}
	wg.Wait()
	return out
}

// resolveMagnet returns a result's magnet, resolving lazily via the owning
// provider when only a detail page was scraped.
func resolveMagnet(ctx context.Context, providers []provider.Provider, r provider.Result) (string, error) {
	if r.Magnet != "" {
		return r.Magnet, nil
	}
	for _, p := range providers {
		if p.Name() != r.Provider {
			continue
		}
		if mr, ok := p.(provider.MagnetResolver); ok {
			return mr.ResolveMagnet(ctx, r)
		}
	}
	return "", fmt.Errorf("%s: no magnet and no resolver", r.Provider)
}
