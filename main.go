package main

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type waiter chan string

type broker struct {
	mu      sync.Mutex
	msgs    map[string][]string
	waiters map[string][]waiter
}

func (b *broker) put(q, v string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if ws := b.waiters[q]; len(ws) > 0 {
		w := ws[0]
		if len(ws) == 1 {
			delete(b.waiters, q)
		} else {
			b.waiters[q] = ws[1:]
		}
		w <- v
		return
	}
	b.msgs[q] = append(b.msgs[q], v)
}

func (b *broker) get(q string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if xs := b.msgs[q]; len(xs) > 0 {
		v := xs[0]
		if len(xs) == 1 {
			delete(b.msgs, q)
		} else {
			b.msgs[q] = xs[1:]
		}
		return v, true
	}
	return "", false
}

func (b *broker) wait(ctx context.Context, q string, d time.Duration) (string, bool) {
	w := make(waiter, 1)

	b.mu.Lock()
	if xs := b.msgs[q]; len(xs) > 0 {
		v := xs[0]
		if len(xs) == 1 {
			delete(b.msgs, q)
		} else {
			b.msgs[q] = xs[1:]
		}
		b.mu.Unlock()
		return v, true
	}
	b.waiters[q] = append(b.waiters[q], w)
	b.mu.Unlock()

	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case v := <-w:
		return v, true
	case <-timer.C:
		return b.cleanupAndCheck(q, w)
	case <-ctx.Done():
		b.cleanupAndCheck(q, w)
		return "", false
	}
}

func (b *broker) cleanupAndCheck(q string, w waiter) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	ws := b.waiters[q]
	for i, x := range ws {
		if x == w {
			if len(ws) == 1 {
				delete(b.waiters, q)
			} else {
				b.waiters[q] = append(ws[:i], ws[i+1:]...)
			}
			return "", false
		}
	}
	return <-w, true
}

func main() {
	if len(os.Args) != 2 {
		os.Stderr.WriteString("usage: " + os.Args[0] + " <port>\n")
		os.Exit(1)
	}

	b := &broker{msgs: make(map[string][]string), waiters: make(map[string][]waiter)}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		q := strings.Trim(r.URL.Path, "/")
		if q == "" || strings.Contains(q, "/") {
			http.NotFound(w, r)
			return
		}

		switch r.Method {
		case http.MethodPut:
			v := r.URL.Query().Get("v")
			if v == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			b.put(q, v)

		case http.MethodGet:
			t := r.URL.Query().Get("timeout")
			if t == "" {
				if v, ok := b.get(q); ok {
					w.Write([]byte(v))
					return
				}
				http.NotFound(w, r)
				return
			}

			n, err := strconv.Atoi(t)
			if err != nil || n < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			if v, ok := b.wait(r.Context(), q, time.Duration(n)*time.Second); ok {
				w.Write([]byte(v))
				return
			}
			http.NotFound(w, r)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	if err := http.ListenAndServe(":"+os.Args[1], nil); err != nil {
		os.Stderr.WriteString(err.Error() + "\n")
		os.Exit(1)
	}
}
