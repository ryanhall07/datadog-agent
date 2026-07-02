// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016-present Datadog, Inc.

package api

import (
	"bytes"
	"io"
	stdlog "log"
	"net/http"
	"strings"
	"time"

	"go.uber.org/atomic"

	"github.com/DataDog/datadog-agent/pkg/trace/config"
	"github.com/DataDog/datadog-agent/pkg/trace/log"
)

// TraceForwardURLEnv, when set, tees a copy of every incoming trace request to
// that base URL (the statsd_forward_host analog for traces). Prototype config:
// a single URL read at startup, no datadog.yaml binding.
const TraceForwardURLEnv = "DD_APM_TRACE_FORWARD_URL"

// traceForwarder tees a copy of incoming trace request bodies to a secondary
// HTTP endpoint (e.g. an xcor collector). It is deliberately best-effort: a
// bounded queue drops payloads rather than block or backpressure the
// trace-agent's own receive path, so a slow or down secondary never affects
// delivery to Datadog.
type traceForwarder struct {
	url     string
	client  *http.Client
	queue   chan capturedReq
	workers int
	stopped chan struct{}
	dropped atomic.Uint64
	logger  *stdlog.Logger
}

// capturedReq is a snapshot of a received trace request, replayed verbatim to
// the secondary. body is a private copy (the source is a pooled buffer).
type capturedReq struct {
	path   string
	header http.Header
	body   []byte
}

// newTraceForwarder returns nil (tee disabled) when url is empty.
func newTraceForwarder(url string, conf *config.AgentConfig) *traceForwarder {
	if url == "" {
		return nil
	}
	return &traceForwarder{
		url:     strings.TrimRight(url, "/"),
		client:  &http.Client{Transport: conf.NewHTTPTransport(), Timeout: 10 * time.Second},
		queue:   make(chan capturedReq, 1024),
		workers: 4,
		stopped: make(chan struct{}),
		logger:  stdlog.New(log.NewThrottled(5, 10*time.Second), "trace-forward: ", 0),
	}
}

// enqueue snapshots the request and queues it without blocking; if the queue is
// full the payload is dropped and counted.
func (f *traceForwarder) enqueue(req *http.Request, body []byte) {
	cr := capturedReq{path: req.URL.Path, header: req.Header.Clone(), body: body}
	select {
	case f.queue <- cr:
	default:
		f.dropped.Add(1)
	}
}

func (f *traceForwarder) start() {
	log.Infof("Trace forwarder enabled: teeing trace payloads to %s", f.url)
	for i := 0; i < f.workers; i++ {
		go f.run()
	}
}

func (f *traceForwarder) run() {
	for {
		select {
		case cr := <-f.queue:
			f.send(cr)
		case <-f.stopped:
			return
		}
	}
}

func (f *traceForwarder) send(cr capturedReq) {
	out, err := http.NewRequest(http.MethodPost, f.url+cr.path, bytes.NewReader(cr.body))
	if err != nil {
		f.logger.Printf("building request: %v", err)
		return
	}
	out.Header = cr.header
	resp, err := f.client.Do(out)
	if err != nil {
		f.logger.Printf("forwarding to %s: %v", f.url, err)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

func (f *traceForwarder) stop() {
	close(f.stopped)
	if d := f.dropped.Load(); d > 0 {
		log.Warnf("Trace forwarder dropped %d payloads (secondary too slow or unreachable)", d)
	}
}
