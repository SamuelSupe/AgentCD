// A local, simulated order service used for end-to-end routing checks.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

var version = "dev"

// An optional test-only image simulates failures on the public route while
// its direct Service probe remains healthy.
var failHost string
var sequence atomic.Uint64

func main() {
	log.Printf("simulated orders %s listening", version)
	acceptance := 0.999
	if n, err := strconv.ParseFloat(os.Getenv("SIMULATED_ORDER_ACCEPTANCE"), 64); err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
		acceptance = n
	}
	if failHost == "" {
		failHost = os.Getenv("SIMULATED_ERROR_HOST")
	}
	app := http.Server{Addr: ":8080", ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", fmt.Sprintf("%s-%d", os.Getenv("HOSTNAME"), sequence.Add(1)))
		if failHost != "" && r.Host == failHost {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"simulated": true, "orderAcceptance": acceptance, "version": version, "config": os.Getenv("APP_CONFIG"),
			"credentialPresent": os.Getenv("ORDERS_DEMO_KEY") != "", "pod": os.Getenv("HOSTNAME"), "path": r.URL.Path,
		})
	})}
	log.Fatal(app.ListenAndServe())
}
