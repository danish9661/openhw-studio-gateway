package main

import (
	"fmt"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

const wirelessRoomMaxFrameBytes = 16384

type wirelessRoomClient struct {
	conn       *websocket.Conn
	writeMutex sync.Mutex
}

type wirelessRoom struct {
	sync.Mutex
	sessionID string
	clients   map[*wirelessRoomClient]bool
}

type wirelessRoomHub struct {
	label string
	mu    sync.Mutex
	rooms map[string]*wirelessRoom
}

func newWirelessRoomHub(label string) *wirelessRoomHub {
	return &wirelessRoomHub{
		label: label,
		rooms: make(map[string]*wirelessRoom),
	}
}

var (
	loraHub  = newWirelessRoomHub("LoRa Gateway")
	nrf24Hub = newWirelessRoomHub("nRF24 Gateway")
)

func (h *wirelessRoomHub) serveHTTP(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		sessionID = "default"
	}

	wsConn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Printf("[%s] WS upgrade error: %v\n", h.label, err)
		return
	}
	wsConn.SetReadLimit(wirelessRoomMaxFrameBytes)

	client := &wirelessRoomClient{conn: wsConn}

	h.mu.Lock()
	room, exists := h.rooms[sessionID]
	if !exists {
		room = &wirelessRoom{
			sessionID: sessionID,
			clients:   make(map[*wirelessRoomClient]bool),
		}
		h.rooms[sessionID] = room
		fmt.Printf("[%s] Created room: %s\n", h.label, sessionID)
	}
	room.Lock()
	room.clients[client] = true
	room.Unlock()
	h.mu.Unlock()

	defer func() {
		wsConn.Close()
		room.Lock()
		delete(room.clients, client)
		empty := len(room.clients) == 0
		room.Unlock()
		if empty {
			h.mu.Lock()
			delete(h.rooms, sessionID)
			h.mu.Unlock()
			fmt.Printf("[%s] Cleaned up room: %s\n", h.label, sessionID)
		}
	}()

	for {
		messageType, msg, err := wsConn.ReadMessage()
		if err != nil {
			return
		}
		if messageType != websocket.BinaryMessage {
			continue
		}
		room.Lock()
		targets := make([]*wirelessRoomClient, 0, len(room.clients))
		for other := range room.clients {
			if other != client {
				targets = append(targets, other)
			}
		}
		room.Unlock()

		for _, other := range targets {
			other.writeMutex.Lock()
			_ = other.conn.WriteMessage(websocket.BinaryMessage, msg)
			other.writeMutex.Unlock()
		}
	}
}

// handleLoRaGateway broadcasts SX126x / STM32WL55 LoRa air frames across peers in the same session.
func handleLoRaGateway(w http.ResponseWriter, r *http.Request) {
	loraHub.serveHTTP(w, r)
}

// handleNRF24Gateway broadcasts 2.4 GHz nRF24L01+ air frames across peers in the same session.
func handleNRF24Gateway(w http.ResponseWriter, r *http.Request) {
	nrf24Hub.serveHTTP(w, r)
}
