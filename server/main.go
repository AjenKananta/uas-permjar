package main

import (
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

type Client struct {
	conn *websocket.Conn
	room string
}

type Message struct {
	Type string      `json:"type"`
	Room string      `json:"room"`
	Data interface{} `json:"data"`
}

var (
	rooms = make(map[string]map[*Client]bool)
	mutex sync.Mutex
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func main() {
	// Serve whiteboard UI
	fs := http.FileServer(http.Dir("./public"))
	http.Handle("/", fs)

	// WebSocket signaling
	http.HandleFunc("/ws", handleWebSocket)

	log.Println("Server running on http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println(err)
		return
	}

	client := &Client{conn: conn}

	defer func() {
		removeClient(client)
		conn.Close()
	}()

	for {
		var msg Message
		err := conn.ReadJSON(&msg)
		if err != nil {
			log.Println("Read error:", err)
			break
		}
		handleMessage(client, msg)
	}
}

func handleMessage(client *Client, msg Message) {
	mutex.Lock()
	defer mutex.Unlock()

	switch msg.Type {

	case "join":
		client.room = msg.Room
		if rooms[msg.Room] == nil {
			rooms[msg.Room] = make(map[*Client]bool)
		}
		rooms[msg.Room][client] = true
		log.Println("Client joined room:", msg.Room)

	case "offer", "answer", "candidate":
		for peer := range rooms[client.room] {
			if peer != client {
				peer.conn.WriteJSON(msg)
			}
		}
	}
}

func removeClient(client *Client) {
	mutex.Lock()
	defer mutex.Unlock()

	if client.room != "" {
		delete(rooms[client.room], client)
	}
}
