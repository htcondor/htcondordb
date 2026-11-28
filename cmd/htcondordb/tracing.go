package main

import (
	"context"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/htcondor/htcondordb/tracing"
)

// tracingShutdownTimeout bounds the flush of batched spans on exit, so an unreachable
// collector cannot hold up a shutdown.
const tracingShutdownTimeout = 5 * time.Second

// startTracing reads HTCONDORDB_OTEL_ENDPOINT and, when it is set, starts an OTLP/HTTP
// exporter and returns the dbrpc TraceRequest hook, the identities whose trace context is
// honoured (HTCONDORDB_OTEL_TRUSTED_PEERS), and a function that flushes and stops the
// exporter. Unset, or a value it cannot use, returns a nil hook and a no-op stop: no
// TracerProvider is installed and requests are served exactly as without tracing.
//
// HTCONDORDB_OTEL_TOKEN_FILE names a file holding the collector's bearer token, read once
// here (a new token takes a restart). A file that fails ReadTokenFile's checks leaves
// tracing off rather than exporting without the credential the collector expects.
func startTracing(cfg *config.Config, log *logging.Logger) (hook func(context.Context, dbrpc.TracedRequest) func(dbrpc.TraceResult), trusted []string, stop func()) {
	stop = func() {}
	endpoint := getStr(cfg, "HTCONDORDB_OTEL_ENDPOINT")
	if endpoint == "" {
		return nil, nil, stop
	}
	var token string
	if path := getStr(cfg, "HTCONDORDB_OTEL_TOKEN_FILE"); path != "" {
		var err error
		if token, err = tracing.ReadTokenFile(path); err != nil {
			// err names the path and the problem; it never carries the file's contents.
			log.Error(logging.DestinationGeneral, "tracing disabled: HTCONDORDB_OTEL_TOKEN_FILE unusable",
				"file", path, "err", err.Error())
			return nil, nil, stop
		}
	}
	selfVer, _ := buildIdentity()
	p, err := tracing.Start(context.Background(), tracing.Config{
		Endpoint:       endpoint,
		ServiceVersion: selfVer,
		HostName:       getStr(cfg, "FULL_HOSTNAME"),
		Token:          token,
		OnError: func(err error) {
			log.Warn(logging.DestinationGeneral, "tracing export error", "err", err.Error())
		},
	})
	if err != nil {
		log.Error(logging.DestinationGeneral, "tracing disabled: HTCONDORDB_OTEL_ENDPOINT unusable",
			"endpoint", endpoint, "err", err.Error())
		return nil, nil, stop
	}
	trusted = splitAttrs(getStr(cfg, "HTCONDORDB_OTEL_TRUSTED_PEERS"))
	log.Info(logging.DestinationGeneral, "OpenTelemetry tracing enabled for requests a trusted peer sampled",
		"export", p.TracesURL, "bearer_token", token != "", "trusted_peers", strings.Join(trusted, ","))
	if len(trusted) == 0 {
		log.Warn(logging.DestinationGeneral,
			"tracing is enabled but HTCONDORDB_OTEL_TRUSTED_PEERS is empty: no peer's trace context is honoured, so nothing will be recorded")
	}
	if token != "" && strings.HasPrefix(p.TracesURL, "http://") {
		log.Warn(logging.DestinationGeneral, "HTCONDORDB_OTEL_TOKEN_FILE is set but the endpoint is http://: the bearer token is sent unencrypted",
			"export", p.TracesURL)
	}
	return p.TraceRequest(), trusted, func() {
		ctx, cancel := context.WithTimeout(context.Background(), tracingShutdownTimeout)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			log.Warn(logging.DestinationGeneral, "tracing shutdown", "err", err.Error())
		}
	}
}
