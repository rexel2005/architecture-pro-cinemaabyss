package main

import (
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Port                  string
	MonolithURL           string
	MoviesServiceURL      string
	EventsServiceURL      string
	GradualMigration      bool
	MoviesMigrationPercent int
}

func loadConfig() Config {
	port := getEnv("PORT", "8000")
	monolithURL := getEnv("MONOLITH_URL", "http://localhost:8080")
	moviesServiceURL := getEnv("MOVIES_SERVICE_URL", "http://localhost:8081")
	eventsServiceURL := getEnv("EVENTS_SERVICE_URL", "http://localhost:8082")
	gradualMigration := strings.ToLower(getEnv("GRADUAL_MIGRATION", "true")) == "true"
	migrationPercent, err := strconv.Atoi(getEnv("MOVIES_MIGRATION_PERCENT", "50"))
	if err != nil {
		migrationPercent = 50
	}

	return Config{
		Port:                  port,
		MonolithURL:           monolithURL,
		MoviesServiceURL:      moviesServiceURL,
		EventsServiceURL:      eventsServiceURL,
		GradualMigration:      gradualMigration,
		MoviesMigrationPercent: migrationPercent,
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}

func main() {
	rand.Seed(time.Now().UnixNano())

	cfg := loadConfig()

	monolithTarget, err := url.Parse(cfg.MonolithURL)
	if err != nil {
		log.Fatalf("Invalid MONOLITH_URL: %v", err)
	}

	moviesTarget, err := url.Parse(cfg.MoviesServiceURL)
	if err != nil {
		log.Fatalf("Invalid MOVIES_SERVICE_URL: %v", err)
	}

	eventsTarget, err := url.Parse(cfg.EventsServiceURL)
	if err != nil {
		log.Fatalf("Invalid EVENTS_SERVICE_URL: %v", err)
	}

	monolithProxy := httputil.NewSingleHostReverseProxy(monolithTarget)
	moviesProxy := httputil.NewSingleHostReverseProxy(moviesTarget)
	eventsProxy := httputil.NewSingleHostReverseProxy(eventsTarget)

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, `{"status":"ok","service":"proxy"}`)
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		if strings.HasPrefix(path, "/api/movies") {
			if shouldRouteToMicroservice(cfg) {
				log.Printf("[proxy] %s %s -> movies-service", r.Method, r.URL.String())
				moviesProxy.ServeHTTP(w, r)
			} else {
				log.Printf("[proxy] %s %s -> monolith (movies)", r.Method, r.URL.String())
				monolithProxy.ServeHTTP(w, r)
			}
			return
		}

		if strings.HasPrefix(path, "/api/events") {
			log.Printf("[proxy] %s %s -> events-service", r.Method, r.URL.String())
			eventsProxy.ServeHTTP(w, r)
			return
		}

		log.Printf("[proxy] %s %s -> monolith", r.Method, r.URL.String())
		monolithProxy.ServeHTTP(w, r)
	})

	addr := ":" + cfg.Port
	log.Printf("[proxy] Starting on %s", addr)
	log.Printf("[proxy] Monolith:       %s", cfg.MonolithURL)
	log.Printf("[proxy] Movies Service: %s", cfg.MoviesServiceURL)
	log.Printf("[proxy] Events Service: %s", cfg.EventsServiceURL)
	log.Printf("[proxy] Gradual migration: %v, movies percent: %d%%", cfg.GradualMigration, cfg.MoviesMigrationPercent)

	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("[proxy] Server failed: %v", err)
	}
}

func shouldRouteToMicroservice(cfg Config) bool {
	if !cfg.GradualMigration {
		return true
	}
	return rand.Intn(100) < cfg.MoviesMigrationPercent
}