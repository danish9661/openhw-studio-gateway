package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestBLERoomDropCmdEventsFilter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(handleBLEGateway))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/ble-gateway?sessionId=ble-filter-room&dropCmdEvents=1"
	c1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()

	c2, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()

	// CMD_COMPLETE and CMD_STATUS must be dropped when dropCmdEvents=1
	if err := c1.WriteMessage(websocket.BinaryMessage, []byte{0x04, 0x0e, 0x04, 0x01, 0x03, 0x0c, 0x00}); err != nil {
		t.Fatalf("write cmd complete: %v", err)
	}
	if err := c1.WriteMessage(websocket.BinaryMessage, []byte{0x04, 0x0f, 0x04, 0x00, 0x01, 0x0d, 0x20}); err != nil {
		t.Fatalf("write cmd status: %v", err)
	}
	// LE Advertising Report must still pass through
	adv := []byte{0x04, 0x3e, 0x05, 0x02, 0x01, 0x00, 0x00, 0xc8}
	if err := c1.WriteMessage(websocket.BinaryMessage, adv); err != nil {
		t.Fatalf("write adv: %v", err)
	}

	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	mt, got, err := c2.ReadMessage()
	if err != nil {
		t.Fatalf("c2 read: %v", err)
	}
	if mt != websocket.BinaryMessage || string(got) != string(adv) {
		t.Fatalf("expected ADV frame %x, got type=%d data=%x", adv, mt, got)
	}
}

func testWirelessHubBroadcastAndIsolation(t *testing.T, handler http.HandlerFunc, path string, payload []byte) {
	t.Helper()
	srv := httptest.NewServer(handler)
	defer srv.Close()

	base := "ws" + strings.TrimPrefix(srv.URL, "http") + path
	a1, _, err := websocket.DefaultDialer.Dial(base+"?sessionId=room-a", nil)
	if err != nil {
		t.Fatalf("dial a1: %v", err)
	}
	defer a1.Close()

	a2, _, err := websocket.DefaultDialer.Dial(base+"?sessionId=room-a", nil)
	if err != nil {
		t.Fatalf("dial a2: %v", err)
	}
	defer a2.Close()

	b1, _, err := websocket.DefaultDialer.Dial(base+"?sessionId=room-b", nil)
	if err != nil {
		t.Fatalf("dial b1: %v", err)
	}
	defer b1.Close()

	if err := a1.WriteMessage(websocket.BinaryMessage, payload); err != nil {
		t.Fatalf("a1 write: %v", err)
	}

	_ = a2.SetReadDeadline(time.Now().Add(2 * time.Second))
	mt, got, err := a2.ReadMessage()
	if err != nil {
		t.Fatalf("a2 read: %v", err)
	}
	if mt != websocket.BinaryMessage || string(got) != string(payload) {
		t.Fatalf("mismatch: got type=%d data=%x want %x", mt, got, payload)
	}

	// No self-echo on a1
	_ = a1.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, _, err := a1.ReadMessage(); err == nil {
		t.Fatalf("unexpected self-echo on a1")
	}

	// Isolated room-b receives nothing
	_ = b1.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if _, _, err := b1.ReadMessage(); err == nil {
		t.Fatalf("room-b received frame from room-a")
	}
}

func TestLoRaGatewayBroadcastAndIsolation(t *testing.T) {
	testWirelessHubBroadcastAndIsolation(t, handleLoRaGateway, "/api/lora-gateway", []byte("Hello"))
}

func TestNRF24GatewayBroadcastAndIsolation(t *testing.T) {
	testWirelessHubBroadcastAndIsolation(t, handleNRF24Gateway, "/api/nrf24-gateway", []byte("PING!"))
}
