package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type Message struct {
	Type      string      `json:"type"`
	Offer     interface{} `json:"offer,omitempty"`
	Answer    interface{} `json:"answer,omitempty"`
	Candidate interface{} `json:"candidate,omitempty"`
	Message   string      `json:"message,omitempty"`
}

type Hub struct {
	clients     map[*Client]bool
	waitingRoom []*Client
	pairs       map[*Client]*Client
	register    chan *Client
	unregister  chan *Client
	mutex       sync.RWMutex
}

type Client struct {
	hub     *Hub
	conn    *websocket.Conn
	send    chan []byte
	partner *Client
}

func newHub() *Hub {
	return &Hub{
		clients:     make(map[*Client]bool),
		waitingRoom: make([]*Client, 0),
		pairs:       make(map[*Client]*Client),
		register:    make(chan *Client),
		unregister:  make(chan *Client),
	}
}

func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.mutex.Lock()
			h.clients[client] = true

			// Try to pair with someone in waiting room
			if len(h.waitingRoom) > 0 {
				partner := h.waitingRoom[0]
				h.waitingRoom = h.waitingRoom[1:]

				// Create pair
				h.pairs[client] = partner
				h.pairs[partner] = client
				client.partner = partner
				partner.partner = client

				log.Printf("Paired clients. Total clients: %d, Waiting: %d", len(h.clients), len(h.waitingRoom))
			} else {
				// Add to waiting room
				h.waitingRoom = append(h.waitingRoom, client)
				log.Printf("Client added to waiting room. Total clients: %d, Waiting: %d", len(h.clients), len(h.waitingRoom))
			}
			h.mutex.Unlock()

		case client := <-h.unregister:
			h.mutex.Lock()
			if _, ok := h.clients[client]; ok {
				// Remove from clients
				delete(h.clients, client)
				close(client.send)

				// Remove from waiting room if exists
				for i, waitingClient := range h.waitingRoom {
					if waitingClient == client {
						h.waitingRoom = append(h.waitingRoom[:i], h.waitingRoom[i+1:]...)
						break
					}
				}

				// Handle partner disconnection
				if partner, exists := h.pairs[client]; exists {
					delete(h.pairs, client)
					delete(h.pairs, partner)
					partner.partner = nil

					// Add partner back to waiting room
					h.waitingRoom = append(h.waitingRoom, partner)

					// Notify partner about disconnection
					disconnectMsg := Message{Type: "partner_disconnected"}
					if msgBytes, err := json.Marshal(disconnectMsg); err == nil {
						select {
						case partner.send <- msgBytes:
						default:
							close(partner.send)
							delete(h.clients, partner)
						}
					}
				}

				log.Printf("Client disconnected. Total clients: %d, Waiting: %d", len(h.clients), len(h.waitingRoom))
			}
			h.mutex.Unlock()
		}
	}
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	for {
		_, messageBytes, err := c.conn.ReadMessage()
		if err != nil {
			break
		}

		var msg Message
		if err := json.Unmarshal(messageBytes, &msg); err != nil {
			continue
		}

		// Forward message to partner if exists
		c.hub.mutex.RLock()
		partner := c.partner
		c.hub.mutex.RUnlock()

		if partner != nil {
			select {
			case partner.send <- messageBytes:
			default:
				close(partner.send)
				delete(c.hub.clients, partner)
			}
		}
	}
}

func (c *Client) writePump() {
	defer c.conn.Close()

	for {
		select {
		case message, ok := <-c.send:
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			c.conn.WriteMessage(websocket.TextMessage, message)
		}
	}
}

func serveWS(hub *Hub, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println(err)
		return
	}

	client := &Client{
		hub:  hub,
		conn: conn,
		send: make(chan []byte, 256),
	}

	client.hub.register <- client

	go client.writePump()
	go client.readPump()
}

func main() {
	hub := newHub()
	go hub.run()

	http.Handle("/", http.FileServer(http.Dir("./static/")))
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		serveWS(hub, w, r)
	})

	// Endpoint untuk jumlah user online
	http.HandleFunc("/online", func(w http.ResponseWriter, r *http.Request) {
		hub.mutex.RLock()
		count := len(hub.clients)
		hub.mutex.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]int{"online": count})
	})

	log.Println("Server starting on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
