package mgrabbit

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/knadh/koanf"
	"github.com/maczh/jazz"
)

type fakeRabbitClient struct {
	mu        sync.Mutex
	closed    bool
	consume   func(string, func([]byte)) error
	published bool
	declares  int
	consumes  int
}

func (f *fakeRabbitClient) Close() error   { f.mu.Lock(); f.closed = true; f.mu.Unlock(); return nil }
func (f *fakeRabbitClient) IsClosed() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.closed }
func (f *fakeRabbitClient) SendMessage(_, _, _ string) error {
	if f.IsClosed() {
		return errors.New("closed")
	}
	f.published = true
	return nil
}
func (f *fakeRabbitClient) CreateScheme(jazz.Settings) error {
	f.mu.Lock()
	f.declares++
	f.mu.Unlock()
	return nil
}
func (f *fakeRabbitClient) ProcessQueue(q string, h func([]byte)) error {
	f.mu.Lock()
	f.consumes++
	f.mu.Unlock()
	return f.consume(q, h)
}

func TestInitRejectsInvalidConfiguration(t *testing.T) {
	r := &rabbitmq{}
	if err := r.init([]byte("not: [valid")); err == nil {
		t.Fatal("expected malformed YAML to fail")
	}
}

func TestGetConnectionBeforeInitReturnsError(t *testing.T) {
	r := &rabbitmq{}
	if _, err := r.GetConnection(); err == nil {
		t.Fatal("expected an error before initialization")
	}
}

func TestMultiConnectionRejectsUnknownTag(t *testing.T) {
	r := &rabbitmq{conf: koanf.New("."), multi: true, tags: []string{"known"}, connections: map[string]*connection{}}
	if _, err := r.GetConnection("unknown"); err == nil || !strings.Contains(err.Error(), "未配置") {
		t.Fatalf("expected unknown tag error, got %v", err)
	}
}

func TestListConnNamesReturnsCopy(t *testing.T) {
	r := &rabbitmq{tags: []string{"one"}}
	names := r.ListConnNames()
	names[0] = "changed"
	if r.tags[0] != "one" {
		t.Fatal("ListConnNames exposed internal storage")
	}
}

func TestCloseIsSafeBeforeInit(t *testing.T) {
	r := &rabbitmq{}
	r.Close()
	if _, err := r.GetConnection(); err == nil {
		t.Fatal("expected a closed manager to reject connection access")
	}
}

func TestReconnectAfterInitialConnectionFailure(t *testing.T) {
	r := &rabbitmq{}
	calls := 0
	r.connect = func(string) (rabbitClient, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("offline")
		}
		return &fakeRabbitClient{}, nil
	}
	config := []byte("go:\n  rabbitmq:\n    uri: amqp://fixture\n    exchange: test\n")
	if err := r.init(config); err == nil {
		t.Fatal("expected initial connection failure")
	}
	c, err := r.GetConnection()
	if err != nil {
		t.Fatalf("reconnect failed: %v", err)
	}
	if c.exchange != "test" || calls != 2 {
		t.Fatalf("wrong connection state: exchange=%q calls=%d", c.exchange, calls)
	}
}

func TestPublishReturnsConnectionErrors(t *testing.T) {
	var c *connection
	if err := c.Publish("q", "message"); err == nil {
		t.Fatal("expected nil connection error")
	}
	f := &fakeRabbitClient{closed: true}
	if err := (&connection{conn: f}).Publish("q", "message"); err == nil {
		t.Fatal("expected closed connection error")
	}
}

func TestListenerRecoversFromHandlerPanic(t *testing.T) {
	f := &fakeRabbitClient{consume: func(_ string, handler func([]byte)) error {
		handler([]byte("message"))
		return nil
	}}
	called := false
	err := (&connection{conn: f, exchange: "test"}).listener("queue", func([]byte) { called = true; panic("handler fault") })
	if err != nil {
		t.Fatalf("listener returned error: %v", err)
	}
	if !called {
		t.Fatal("handler was not called")
	}
	f.mu.Lock()
	declares, consumes := f.declares, f.consumes
	f.mu.Unlock()
	if declares != 1 || consumes != 1 {
		t.Fatalf("expected queue declaration and consume, got %d and %d", declares, consumes)
	}
}
