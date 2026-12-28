package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"
)

// result is what a load process prints. Requests counts failures as well.
type result struct {
	Requests, Errors   int
	RPS                float64
	P50, P90, P99, Max time.Duration
}

// runLoad speaks just enough HTTP/1.1 to drive the test servers. Using
// net/http here would cost about as much CPU as the proxy being measured.
func runLoad(args []string) {
	conns, err1 := strconv.Atoi(args[1])
	rate, err2 := strconv.Atoi(args[2])
	d, err3 := time.ParseDuration(args[3])
	if err := errors.Join(err1, err2, err3); err != nil {
		log.Fatal(err)
	}

	latencies := make([][]time.Duration, conns)
	failures := make([]int, conns)
	var wg sync.WaitGroup
	start := time.Now()
	for i := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			latencies[i], failures[i] = worker(args[0], i, conns, rate, start, d)
		}()
	}
	wg.Wait()
	took := time.Since(start)

	r := result{}
	for _, f := range failures {
		r.Errors += f
	}
	all := slices.Concat(latencies...)
	r.Requests = len(all) + r.Errors
	if len(all) > 0 {
		slices.Sort(all)
		at := func(q float64) time.Duration { return all[int(q*float64(len(all)-1))] }
		r.P50, r.P90, r.P99, r.Max = at(0.5), at(0.9), at(0.99), all[len(all)-1]
	}
	r.RPS = float64(len(all)) / took.Seconds()
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		log.Fatal(err)
	}
}

func worker(addr string, id, conns, rate int, start time.Time, d time.Duration) (ok []time.Duration, failed int) {
	request := []byte("GET / HTTP/1.1\r\nHost: bench\r\n\r\n")
	var conn net.Conn
	var br *bufio.Reader
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	for n := 0; ; n++ {
		begin := time.Now()
		if rate > 0 {
			// Each request has a time it is due. If the previous answer
			// was late, the wait counts against this one too. Otherwise a
			// stall would hide itself by slowing the generator down.
			due := start.Add(time.Duration(float64(id+n*conns) / float64(rate) * float64(time.Second)))
			if wait := time.Until(due); wait > 0 {
				time.Sleep(wait)
				begin = time.Now() // waking late is not the target's fault
			} else {
				begin = due
			}
		}
		if begin.Sub(start) >= d {
			return ok, failed
		}
		err := func() (err error) {
			if conn == nil {
				if conn, err = net.DialTimeout("tcp", addr, 5*time.Second); err != nil {
					conn = nil
					return err
				}
				br = bufio.NewReader(conn)
			}
			if _, err := conn.Write(request); err != nil {
				return err
			}
			return readResponse(br)
		}()
		switch {
		case err == nil:
			ok = append(ok, time.Since(begin))
		case errors.Is(err, errStatus): // the connection is still good
			failed++
		default:
			failed++
			if conn != nil {
				conn.Close()
				conn = nil
			}
		}
	}
}

var errStatus = errors.New("status is not 200")

func readResponse(br *bufio.Reader) error {
	line, err := br.ReadSlice('\n')
	if err != nil {
		return err
	}
	good := bytes.HasPrefix(line, []byte("HTTP/1.1 200 "))
	length := -1
	for {
		line, err = br.ReadSlice('\n')
		if err != nil {
			return err
		}
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			break
		}
		if name, value, _ := bytes.Cut(line, []byte(": ")); bytes.EqualFold(name, []byte("Content-Length")) {
			if length, err = strconv.Atoi(string(value)); err != nil {
				return err
			}
		}
	}
	if length < 0 {
		return errors.New("response has no Content-Length")
	}
	if _, err := io.CopyN(io.Discard, br, int64(length)); err != nil {
		return err
	}
	if !good {
		return errStatus
	}
	return nil
}
