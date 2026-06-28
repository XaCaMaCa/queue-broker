package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Очередь хранит готовые сообщения и ожидающих получателей (оба среза в порядке FIFO).
// Непустым может быть только один из них: ожидающему сообщение отдаётся сразу.
type queue struct {
	messages [][]byte
	waiters  []chan []byte
}

type Broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func NewBroker() *Broker {
	return &Broker{queues: make(map[string]*queue)}
}

// drop удаляет очередь из map, когда она опустела, чтобы map не рос бесконечно.
func (b *Broker) drop(name string, q *queue) {
	if len(q.messages) == 0 && len(q.waiters) == 0 {
		delete(b.queues, name)
	}
}

func (b *Broker) Put(name string, msg []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.queues[name]
	if q != nil && len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters[0] = nil
		q.waiters = q.waiters[1:]
		w <- msg // канал буферизован, запись не блокирует
		b.drop(name, q)
		return
	}
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	q.messages = append(q.messages, msg)
}

func (b *Broker) Get(ctx context.Context, name string, timeout time.Duration) ([]byte, bool) {
	b.mu.Lock()
	q := b.queues[name]
	if q != nil && len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages[0] = nil
		q.messages = q.messages[1:]
		b.drop(name, q)
		b.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		b.mu.Unlock()
		return nil, false
	}
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	w := make(chan []byte, 1)
	q.waiters = append(q.waiters, w)
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case msg := <-w:
		return msg, true
	case <-timer.C: // истёк таймаут
		return b.cancel(name, q, w)
	case <-ctx.Done(): // клиент отключился
		return b.cancel(name, q, w)
	}
}

// cancel снимает получателя из очереди ожидания. Если снять не удалось — значит
// Put уже доставил сообщение в буфер канала, и его нельзя терять.
func (b *Broker) cancel(name string, q *queue, w chan []byte) ([]byte, bool) {
	b.mu.Lock()
	removed := b.remove(name, q, w)
	b.mu.Unlock()
	if removed {
		return nil, false
	}
	return <-w, true
}

// remove исключает получателя из waiters. Пока w присутствует в waiters,
// очередь не может быть удалена из map, поэтому q гарантированно актуален.
func (b *Broker) remove(name string, q *queue, w chan []byte) bool {
	for i, x := range q.waiters {
		if x == w {
			copy(q.waiters[i:], q.waiters[i+1:])
			q.waiters[len(q.waiters)-1] = nil
			q.waiters = q.waiters[:len(q.waiters)-1]
			b.drop(name, q)
			return true
		}
	}
	return false
}

func handler(b *Broker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := strings.Trim(r.URL.Path, "/")
		if name == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch r.Method {
		case http.MethodPut:
			q := r.URL.Query()
			if !q.Has("v") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			b.Put(name, []byte(q.Get("v")))
		case http.MethodGet:
			var timeout time.Duration
			if n, err := strconv.Atoi(r.URL.Query().Get("timeout")); err == nil && n > 0 {
				timeout = time.Duration(n) * time.Second
			}
			if msg, ok := b.Get(r.Context(), name, timeout); ok {
				_, _ = w.Write(msg)
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("укажите порт первым аргументом, напр.: broker 8080")
	}
	if err := http.ListenAndServe(":"+os.Args[1], handler(NewBroker())); err != nil {
		log.Fatal(err)
	}
}
