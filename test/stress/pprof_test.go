// Copyright 2026 The Kubernetes Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCaptureProfile(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() == "/profile?seconds=20" {
			_, _ = io.WriteString(w, "profile data")
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	dir := t.TempDir()
	trace := filepath.Join(dir, "agent.trace")
	cpu := filepath.Join(dir, "agent.pprof")
	captureProfile(t.Context(), server.URL+"/trace", 5*time.Second, trace)
	captureProfile(t.Context(), server.URL+"/profile", 20*time.Second, cpu)
	if _, err := os.Stat(trace); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed trace should not leave an artifact, got %v", err)
	}
	if data, err := os.ReadFile(cpu); err != nil || string(data) != "profile data" {
		t.Fatalf("CPU profile = %q, err = %v", data, err)
	}
}
