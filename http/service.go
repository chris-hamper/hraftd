// Package httpd provides the HTTP server for accessing the distributed key-value store.
// It also provides the endpoint for other nodes to join an existing cluster.
package httpd

import (
	"encoding/json"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
	"sync"
	"time"

	store "github.com/otoolep/hraftd/store"
)

// Store is the interface Raft-backed key-value stores must implement.
type Store interface {
	// Get returns the value for the given key.
	Get(key string) (string, error)

	// Set sets the value for the given key, via distributed consensus.
	Set(key, value string) error

	// Delete removes the given key, via distributed consensus.
	Delete(key string) error

	// Join joins the node, identitifed by nodeID and reachable at addr, to the cluster.
	Join(nodeID string, addr string) error

	// Show who is me, the leader, and followers
	Status() (store.StoreStatus, error)
}

// Service provides HTTP service.
type Service struct {
	addr string
	ln   net.Listener

	leaderProxy *httputil.ReverseProxy

	store Store
}

// New returns an uninitialized HTTP service.
func New(addr string, store Store) *Service {
	return &Service{
		addr:  addr,
		store: store,
	}
}

// Start starts the service.
func (s *Service) Start() error {
	director := func(req *http.Request) {
		// Rewrite the request URL to the target host
		status, _ := s.store.Status()
		req.URL.Host = strings.Replace(status.Leader.Address, ":12", ":11", 1) // FIXME
		req.URL.Scheme = "http" // TODO

		// log.Println("proxying to: ", req.URL.String())

		// You can also add or modify headers
		// req.Header.Add("X-Proxy-Header", "golang-reverse-proxy")
	}
	s.leaderProxy = &httputil.ReverseProxy{Director: director}

	server := http.Server{
		Handler: s,
	}

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.ln = ln

	http.Handle("/", s)

	go func() {
		err := server.Serve(s.ln)
		if err != nil {
			log.Fatalf("HTTP serve: %s", err)
		}
	}()

	return nil
}

// Close closes the service.
func (s *Service) Close() {
	s.ln.Close()
}

// ServeHTTP allows Service to serve HTTP requests.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/key") {
		s.handleKeyRequest(w, r)
	} else if r.URL.Path == "/join" {
		s.handleJoin(w, r)
	} else if r.URL.Path == "/status" {
		s.handleStatus(w, r)
	} else {
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *Service) handleJoin(w http.ResponseWriter, r *http.Request) {
	m := map[string]string{}
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if len(m) != 2 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	remoteAddr, ok := m["addr"]
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	nodeID, ok := m["id"]
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	if err := s.store.Join(nodeID, remoteAddr); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
}

func (s *Service) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		w.WriteHeader(http.StatusMethodNotAllowed)
	}

	status, err := s.store.Status()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// Set the Content-Type header to application/json
	w.Header().Set("Content-Type", "application/json")

	// Encode the response struct to JSON
	statusJson, err := json.Marshal(status)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// write it to the response writer
	_, err = w.Write(statusJson)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}

func (s *Service) handleKeyRequest(w http.ResponseWriter, r *http.Request) {
	getKey := func() string {
		parts := strings.Split(r.URL.Path, "/")
		if len(parts) != 3 {
			return ""
		}
		return parts[2]
	}

	status, _ := s.store.Status()
	if status.Leader.ID != status.Me.ID && (r.Method == http.MethodDelete || r.Method == http.MethodPost) {
		// Proxy request to leader
		s.leaderProxy.ServeHTTP(w, r)
		return
	}

	switch r.Method {
	case http.MethodGet:
		// TODO: proxy to leader if "Weak" consistency mode: https://rqlite.io/docs/api/read-consistency/#weak
		k := getKey()
		if k == "" {
			w.WriteHeader(http.StatusBadRequest)
		}
		v, err := s.store.Get(k)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		b, err := json.Marshal(map[string]string{k: v})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, err = w.Write(b)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		// Perf test
		log.Println("Setting keys...")

		wg := &sync.WaitGroup{}
		mut := &sync.Mutex{}
		var elapsed time.Duration

		// Spawn 100 workers that each Put 1000 random keys
		start := time.Now()
		for range 100 {
			wg.Go(func() {
				for range 1000 {
					key := strconv.FormatInt(int64(rand.IntN(1000)), 10)
					value := strconv.FormatInt(int64(rand.IntN(1000000)), 10)

					start := time.Now()
					// s.store.Set(key, value)

					_, err := http.Post("http://127.0.0.1:11000/key/0", "application/json", strings.NewReader(`{"`+key+`":"`+value+`"}`))
					if err != nil {
						log.Println(err)
					}
					end := time.Now()

					mut.Lock()
					elapsed += end.Sub(start)
					mut.Unlock()
				}
			})
		}

		wg.Wait()
		log.Println("Done setting keys. Wall clock elapsed:", time.Since(start), "\nAvg Set:", elapsed / 100000)

	case http.MethodPost:
		// Read the value from the POST body.
		m := map[string]string{}
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for k, v := range m {
			if err := s.store.Set(k, v); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}

	case http.MethodDelete:
		k := getKey()
		if k == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := s.store.Delete(k); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// Addr returns the address on which the Service is listening
func (s *Service) Addr() net.Addr {
	return s.ln.Addr()
}
