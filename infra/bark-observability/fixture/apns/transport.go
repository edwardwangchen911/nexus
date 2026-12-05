package apns

import (
	"net/http"
	"time"

	"github.com/sideshow/apns2"
)

// This file is copied into the temporary fixture build only.
func NexusFixtureUseAPNs(origin string) {
	clients = make(chan *apns2.Client, 1)
	clients <- &apns2.Client{
		Host:       origin,
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	}
}
