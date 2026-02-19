package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

type Config struct {
	Port         string
	KafkaBrokers []string
}

func loadConfig() Config {
	port := getEnv("PORT", "8082")
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ",")
	return Config{Port: port, KafkaBrokers: brokers}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}

const (
	TopicMovieEvents   = "movie-events"
	TopicUserEvents    = "user-events"
	TopicPaymentEvents = "payment-events"
)

type MovieEvent struct {
	MovieID     int      `json:"movie_id"`
	Title       string   `json:"title"`
	Action      string   `json:"action"`
	UserID      int      `json:"user_id,omitempty"`
	Rating      float64  `json:"rating,omitempty"`
	Genres      []string `json:"genres,omitempty"`
	Description string   `json:"description,omitempty"`
}


type UserEvent struct {
	UserID    int    `json:"user_id"`
	Username  string `json:"username,omitempty"`
	Email     string `json:"email,omitempty"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
}


type PaymentEvent struct {
	PaymentID  int     `json:"payment_id"`
	UserID     int     `json:"user_id"`
	Amount     float64 `json:"amount"`
	Status     string  `json:"status"`
	Timestamp  string  `json:"timestamp"`
	MethodType string  `json:"method_type,omitempty"`
}


type Event struct {
	ID        string      `json:"id"`
	Type      string      `json:"type"`
	Timestamp string      `json:"timestamp"`
	Payload   interface{} `json:"payload"`
}


type EventResponse struct {
	Status    string `json:"status"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Event     Event  `json:"event"`
}


type ErrorResponse struct {
	Error string `json:"error"`
}

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(brokers []string) *Producer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond, // low latency for MVP
		RequiredAcks: kafka.RequireOne,
	}
	return &Producer{writer: w}
}

func (p *Producer) Publish(ctx context.Context, topic string, key string, value []byte) (partition int, offset int64, err error) {
	msg := kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
	}

	err = p.writer.WriteMessages(ctx, msg)
	if err != nil {
		return 0, 0, err
	}
	return 0, 0, nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

func startConsumer(ctx context.Context, brokers []string, topic, groupID string) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	})

	go func() {
		defer r.Close()
		log.Printf("[consumer] Listening on topic=%s group=%s", topic, groupID)
		for {
			select {
			case <-ctx.Done():
				log.Printf("[consumer] Stopping consumer for topic=%s", topic)
				return
			default:
			}

			m, err := r.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("[consumer] Error reading topic=%s: %v", topic, err)
				time.Sleep(time.Second)
				continue
			}

			log.Printf("[consumer] topic=%s partition=%d offset=%d key=%s value=%s",
				m.Topic, m.Partition, m.Offset, string(m.Key), string(m.Value))
		}
	}()
}

type Server struct {
	producer *Producer
}

func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]bool{"status": true})
}

func (s *Server) movieEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var ev MovieEvent
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid request body: "+err.Error())
		return
	}

	if ev.MovieID == 0 || ev.Title == "" || ev.Action == "" {
		writeError(w, http.StatusBadRequest, "movie_id, title and action are required")
		return
	}

	event := Event{
		ID:        fmt.Sprintf("movie-%d-%s", ev.MovieID, ev.Action),
		Type:      "movie",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   ev,
	}

	resp, err := s.publishEvent(r.Context(), TopicMovieEvents, event)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to publish event: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) userEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var ev UserEvent
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid request body: "+err.Error())
		return
	}

	if ev.UserID == 0 || ev.Action == "" || ev.Timestamp == "" {
		writeError(w, http.StatusBadRequest, "user_id, action and timestamp are required")
		return
	}

	event := Event{
		ID:        fmt.Sprintf("user-%d-%s", ev.UserID, ev.Action),
		Type:      "user",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   ev,
	}

	resp, err := s.publishEvent(r.Context(), TopicUserEvents, event)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to publish event: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) paymentEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var ev PaymentEvent
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid request body: "+err.Error())
		return
	}

	if ev.PaymentID == 0 || ev.UserID == 0 || ev.Status == "" || ev.Timestamp == "" {
		writeError(w, http.StatusBadRequest, "payment_id, user_id, amount, status and timestamp are required")
		return
	}

	event := Event{
		ID:        fmt.Sprintf("payment-%d-%s", ev.PaymentID, ev.Status),
		Type:      "payment",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Payload:   ev,
	}

	resp, err := s.publishEvent(r.Context(), TopicPaymentEvents, event)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to publish event: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(resp)
}

func (s *Server) publishEvent(ctx context.Context, topic string, event Event) (*EventResponse, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}

	partition, offset, err := s.producer.Publish(ctx, topic, event.ID, data)
	if err != nil {
		return nil, fmt.Errorf("kafka publish: %w", err)
	}

	log.Printf("[producer] Published to topic=%s key=%s", topic, event.ID)

	return &EventResponse{
		Status:    "success",
		Partition: partition,
		Offset:    offset,
		Event:     event,
	}, nil
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(ErrorResponse{Error: msg})
}


func main() {
	cfg := loadConfig()

	producer := NewProducer(cfg.KafkaBrokers)
	defer producer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	startConsumer(ctx, cfg.KafkaBrokers, TopicMovieEvents, "events-service-movie")
	startConsumer(ctx, cfg.KafkaBrokers, TopicUserEvents, "events-service-user")
	startConsumer(ctx, cfg.KafkaBrokers, TopicPaymentEvents, "events-service-payment")

	srv := &Server{producer: producer}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/events/health", srv.healthHandler)
	mux.HandleFunc("/api/events/movie", srv.movieEventHandler)
	mux.HandleFunc("/api/events/user", srv.userEventHandler)
	mux.HandleFunc("/api/events/payment", srv.paymentEventHandler)

	addr := ":" + cfg.Port
	log.Printf("[events-service] Starting on %s", addr)
	log.Printf("[events-service] Kafka brokers: %v", cfg.KafkaBrokers)
	log.Printf("[events-service] Topics: %s, %s, %s", TopicMovieEvents, TopicUserEvents, TopicPaymentEvents)

	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("[events-service] Server failed: %v", err)
	}
}