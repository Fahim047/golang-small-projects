package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
)

type Message struct {
	from    string
	payload []byte
}
type Server struct {
	listenAddr string
	ln         net.Listener
	quitch     chan struct{}
	msgch      chan Message
}

func NewServer(listenAddr string) *Server {
	return &Server{
		listenAddr: listenAddr,
		quitch:     make(chan struct{}),
		msgch:      make(chan Message, 10),
	}
}
func (s *Server) Start() error {
	listener, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		return err
	}
	defer listener.Close()
	s.ln = listener
	go s.acceptLoop()
	<-s.quitch
	close(s.msgch)
	return nil
}
func (s *Server) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			log.Println("accept error", err)
			continue
		}
		log.Println("New connection established!", conn.RemoteAddr())
		go s.readLoop(conn)
	}
}
func (s *Server) readLoop(conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 2048)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			if errors.Is(err, io.EOF) {
				log.Println("connection closed by client")
				return
			}
			log.Println("error reading buffer", err)
			continue
		}
		s.msgch <- Message{
			from:    conn.RemoteAddr().String(),
			payload: buf[:n],
		}
		_, err = conn.Write([]byte("Thank you for your message!\n"))
		if err != nil {
			fmt.Println("Error writing to connection")
			continue
		}
		fmt.Println(n, err)
	}
}

func main() {
	server := NewServer(":8080")
	go func() {
		for msg := range server.msgch {
			fmt.Printf("received message from %s:%s\n", msg.from, string(msg.payload))
		}
	}()
	log.Fatal(server.Start())
}
