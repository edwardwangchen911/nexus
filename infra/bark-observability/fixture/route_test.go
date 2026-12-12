package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/finb/bark-server/v2/apns"
	"github.com/finb/bark-server/v2/database"
	"github.com/gofiber/fiber/v2"
)

type nexusFixtureAPNs struct {
	mu     sync.Mutex
	counts map[string]int
}

func (f *nexusFixtureAPNs) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" && r.URL.Path == "/fixture-counts" {
		f.mu.Lock()
		defer f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(f.counts)
		return
	}
	name, ok := strings.CutPrefix(r.URL.Path, "/3/device/fixture-token-")
	if !ok || r.Method != "POST" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var payload struct {
		APS struct {
			Alert   struct{ Title, Body string }
			Mutable int `json:"mutable-content"`
		}
		Ciphertext, IV string
	}
	if json.NewDecoder(r.Body).Decode(&payload) != nil ||
		payload.APS.Mutable != 1 || payload.APS.Alert.Title != "加密通知" ||
		payload.APS.Alert.Body != "请检查 Bark 加密设置" ||
		payload.Ciphertext == "" || len(payload.IV) != 16 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.counts[name]++
	f.mu.Unlock()
	switch name {
	case "accepted":
		w.WriteHeader(http.StatusOK)
	case "rejected":
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprint(w, `{"reason":"fixture-raw-response-must-not-appear"}`)
	case "late":
		time.Sleep(3400 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	case "timeout":
		<-r.Context().Done()
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func TestNexusBarkFixture(t *testing.T) {
	apple := httptest.NewServer(&nexusFixtureAPNs{counts: make(map[string]int)})
	defer apple.Close()
	apns.NexusFixtureUseAPNs(apple.URL)
	db = database.NewBboltdb(t.TempDir())
	defer db.Close()
	keys := make(map[string]string)
	for _, name := range []string{"accepted", "rejected", "late", "timeout"} {
		key, err := db.SaveDeviceTokenByKey("", "fixture-token-"+name)
		if err != nil {
			t.Fatal("fixture registration failed")
		}
		keys[name] = key
	}
	app := fiber.New(fiber.Config{
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	})
	routerSetup(app)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal("fixture Bark listener failed")
	}
	defer listener.Close()
	ready, err := json.Marshal(map[string]any{
		"bark":              "http://" + listener.Addr().String(),
		"apple":             apple.URL,
		"fixture_only_keys": keys,
	})
	if err != nil {
		t.Fatal("fixture failed to announce its loopback listener")
	}
	fmt.Printf("NEXUS_BARK_FIXTURE_READY %s\n", ready)
	if err := app.Listener(listener); err != nil {
		t.Fatal("fixture Bark service stopped")
	}
}
