// Command loadtest drives the gateway from several concurrent sessions and
// reports latency percentiles.
//
//	go run ./cmd/loadtest -base http://localhost:8080 -sessions 20 -turns 5
//
// Numbers it prints are the ones worth putting in a README: p50/p95 of
// time-to-first-token and of the whole turn, plus error counts.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

func main() {
	var (
		base     = flag.String("base", "http://localhost:8080", "gateway base URL")
		sessions = flag.Int("sessions", 10, "concurrent sessions")
		turns    = flag.Int("turns", 3, "chat requests per session")
		prompt   = flag.String("prompt", "用一个词形容今天的天气", "prompt sent to every turn")
		timeout  = flag.Duration("timeout", 60*time.Second, "per-request timeout")
	)
	flag.Parse()

	client := &http.Client{Timeout: *timeout}
	var (
		mu       sync.Mutex
		firsts   []time.Duration
		totals   []time.Duration
		failures int
	)

	var wg sync.WaitGroup
	start := time.Now()
	for s := 0; s < *sessions; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			id := fmt.Sprintf("load-%03d", s)
			for t := 0; t < *turns; t++ {
				first, total, err := chat(client, *base, id, *prompt)
				mu.Lock()
				if err != nil {
					failures++
					mu.Unlock()
					fmt.Fprintf(os.Stderr, "%s turn %d: %v\n", id, t, err)
					continue
				}
				firsts = append(firsts, first)
				totals = append(totals, total)
				mu.Unlock()
			}
		}(s)
	}
	wg.Wait()
	elapsed := time.Since(start)

	mu.Lock()
	defer mu.Unlock()
	n := len(firsts)
	if n == 0 {
		fmt.Printf("no successful turns (%d failures)\n", failures)
		os.Exit(1)
	}
	sort.Slice(firsts, func(i, j int) bool { return firsts[i] < firsts[j] })
	sort.Slice(totals, func(i, j int) bool { return totals[i] < totals[j] })

	fmt.Printf("turns=%d sessions=%d failures=%d wall=%s throughput=%.1f turns/s\n",
		n, *sessions, failures, elapsed.Round(time.Millisecond),
		float64(n)/elapsed.Seconds())
	fmt.Printf("first-token  p50=%s p95=%s max=%s\n",
		pct(firsts, 0.50).Round(time.Millisecond),
		pct(firsts, 0.95).Round(time.Millisecond),
		firsts[n-1].Round(time.Millisecond))
	fmt.Printf("turn total   p50=%s p95=%s max=%s\n",
		pct(totals, 0.50).Round(time.Millisecond),
		pct(totals, 0.95).Round(time.Millisecond),
		totals[n-1].Round(time.Millisecond))

	if body, err := getJSON(client, *base+"/metrics"); err == nil {
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "blades_runs_failed_total ") ||
				strings.HasPrefix(line, "blades_sessions_open ") {
				fmt.Println(line)
			}
		}
	}
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// chat sends one prompt and returns (time to first text delta, total time).
func chat(client *http.Client, base, session, prompt string) (time.Duration, time.Duration, error) {
	body := fmt.Sprintf(`{"prompt":%q}`, prompt)
	start := time.Now()

	req, err := http.NewRequest(http.MethodPost, base+"/v1/sessions/"+session+"/chat",
		strings.NewReader(body))
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return 0, 0, fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}

	var first time.Duration
	br := bufio.NewReader(resp.Body)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return first, time.Since(start), fmt.Errorf("read stream: %w", err)
		}
		line = strings.TrimSpace(line)
		switch {
		case line == "event: delta" && first == 0:
			first = time.Since(start)
		case line == "event: done":
			return first, time.Since(start), nil
		}
	}
}

func getJSON(client *http.Client, url string) (string, error) {
	resp, err := client.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	return string(data), nil
}
