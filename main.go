package main

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

type CheckResult struct {
	URL      string
	Code     int
	Duration time.Duration
	Err      error
}

func (r CheckResult) String() string {
	if r.Err != nil {
		return fmt.Sprintf("  [x] %-40s помилка: %v", r.URL, r.Err)
	}
	return fmt.Sprintf("  [v] %-40s %d %s, %v", r.URL, r.Code, http.StatusText(r.Code), r.Duration.Round(time.Millisecond))
}

type Prober interface {
	Probe(url string) CheckResult
}

type WebProber struct {
	client *http.Client
}

func NewWebProber(timeout time.Duration) *WebProber {
	return &WebProber{client: &http.Client{Timeout: timeout}}
}

func (p *WebProber) Probe(url string) CheckResult {
	res := CheckResult{URL: url}
	begin := time.Now()

	resp, err := p.client.Get(url)
	res.Duration = time.Since(begin)
	if err != nil {
		res.Err = err
		return res
	}
	defer resp.Body.Close()

	res.Code = resp.StatusCode
	return res
}

type Summary struct {
	mu      sync.Mutex
	total   int
	okCount int
	failed  int
}

func (s *Summary) Add(r CheckResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total++
	switch {
	case r.Err != nil:
		s.failed++
	case r.Code == http.StatusOK:
		s.okCount++
	}
}

func (s *Summary) Print() {
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Printf("  всього: %d, зі статусом 200: %d, помилок з'єднання: %d\n", s.total, s.okCount, s.failed)
}

func runSequential(p Prober, targets []string) time.Duration {
	begin := time.Now()
	for _, u := range targets {
		fmt.Println(p.Probe(u))
	}
	return time.Since(begin)
}

func runWithMutex(p Prober, targets []string) time.Duration {
	begin := time.Now()
	var wg sync.WaitGroup
	stats := &Summary{}

	for _, u := range targets {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			r := p.Probe(target)
			stats.Add(r)
			fmt.Println(r)
		}(u)
	}
	wg.Wait()
	stats.Print()
	return time.Since(begin)
}

func runWithChannel(p Prober, targets []string) (time.Duration, int, int) {
	begin := time.Now()
	out := make(chan CheckResult, len(targets))
	var wg sync.WaitGroup

	for _, u := range targets {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			out <- p.Probe(target)
		}(u)
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	reachable, broken := 0, 0
	for r := range out {
		fmt.Println(r)
		if r.Err != nil {
			broken++
		} else {
			reachable++
		}
	}
	return time.Since(begin), reachable, broken
}

func main() {
	targets := []string{
		"https://go.dev",
		"https://github.com",
		"https://www.wikipedia.org",
		"https://httpbin.org/status/404",
		"https://this-domain-should-not-exist-12345.dev",
	}
	prober := NewWebProber(7 * time.Second)
	line := strings.Repeat("-", 60)

	fmt.Println("Моніторинг доступності сайтів")
	fmt.Println(line)

	fmt.Println("1) Послідовно:")
	seqTime := runSequential(prober, targets)
	fmt.Printf("  час: %v\n\n", seqTime.Round(time.Millisecond))

	fmt.Println("2) Горутини + Mutex:")
	mxTime := runWithMutex(prober, targets)
	fmt.Printf("  час: %v\n\n", mxTime.Round(time.Millisecond))

	fmt.Println("3) Горутини + канал:")
	chTime, reachable, broken := runWithChannel(prober, targets)

	fmt.Println(line)
	fmt.Println("Звіт:")
	fmt.Printf("  перевірено адрес:   %d\n", len(targets))
	fmt.Printf("  відповіли:          %d\n", reachable)
	fmt.Printf("  недоступні:         %d\n", broken)
	fmt.Printf("  послідовно:         %v\n", seqTime.Round(time.Millisecond))
	fmt.Printf("  через канал:        %v\n", chTime.Round(time.Millisecond))
	if chTime > 0 {
		fmt.Printf("  прискорення:        x%.1f\n", float64(seqTime)/float64(chTime))
	}
	fmt.Println(line)
}
