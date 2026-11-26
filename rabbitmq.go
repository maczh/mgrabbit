package mgrabbit

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/maczh/jazz"
	"github.com/sadlil/gologger"
)

type rabbitmq struct {
	mu          sync.RWMutex
	conf        *koanf.Koanf
	confUrl     string
	configData  []byte
	multi       bool
	connections map[string]*connection
	tags        []string
	connect     func(string) (rabbitClient, error)
	stop        chan struct{}
	listeners   map[string]struct{}
	closed      bool
}

type rabbitClient interface {
	Close() error
	IsClosed() bool
	SendMessage(string, string, string) error
	CreateScheme(jazz.Settings) error
	ProcessQueue(string, func([]byte)) error
}

var connectRabbit = func(dsn string) (rabbitClient, error) { return jazz.Connect(dsn) }

type connection struct {
	conn     rabbitClient
	exchange string
	dsn      string
}

var Rabbit = &rabbitmq{}
var logger = gologger.GetLogger()

func (r *rabbitmq) Init(configData []byte) {
	if err := r.init(configData); err != nil {
		logger.Error("RabbitMQ初始化失败: " + err.Error())
	}
}

func (r *rabbitmq) init(configData []byte) error {
	conf := koanf.New(".")
	if len(configData) == 0 {
		return errors.New("RabbitMQ配置为空")
	}
	if err := conf.Load(rawbytes.Provider(configData), yaml.Parser()); err != nil {
		return fmt.Errorf("解析RabbitMQ配置: %w", err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeLocked()
	r.closed = false
	r.stop = make(chan struct{})
	r.listeners = make(map[string]struct{})
	r.configData = append(r.configData[:0], configData...)
	r.conf = conf
	r.multi = conf.Bool("go.rabbitmq.multi")
	r.connections = make(map[string]*connection)
	r.tags = nil
	if r.connect == nil {
		r.connect = connectRabbit
	}
	tags := []string{"0"}
	if r.multi {
		tags = strings.Split(conf.String("go.rabbitmq.conns"), ",")
	}
	var errs []error
	for _, tag := range tags {
		tag = strings.TrimSpace(tag)
		if tag == "" {
			continue
		}
		r.tags = append(r.tags, tag)
		uriKey, exchangeKey := "go.rabbitmq.uri", "go.rabbitmq.exchange"
		if r.multi {
			uriKey = "go.rabbitmq." + tag + ".uri"
			exchangeKey = "go.rabbitmq." + tag + ".exchange"
		}
		dsn := conf.String(uriKey)
		if dsn == "" {
			errs = append(errs, fmt.Errorf("%s未配置", uriKey))
			continue
		}
		c, err := r.connect(dsn)
		if err != nil {
			errs = append(errs, fmt.Errorf("连接%s: %w", tag, err))
			continue
		}
		r.connections[tag] = &connection{conn: c, exchange: conf.String(exchangeKey), dsn: dsn}
	}
	return errors.Join(errs...)
}

func (r *rabbitmq) GetConnection(tag ...string) (*connection, error) {
	r.mu.RLock()
	if r.closed || r.conf == nil {
		r.mu.RUnlock()
		return nil, errors.New("RabbitMQ未初始化或已关闭")
	}
	selected := "0"
	if r.multi {
		if len(tag) == 0 || strings.TrimSpace(tag[0]) == "" {
			r.mu.RUnlock()
			return nil, errors.New("RabbitMQ多连接模式必须指定连接标签")
		}
		selected = strings.TrimSpace(tag[0])
		valid := false
		for _, configured := range r.tags {
			if configured == selected {
				valid = true
				break
			}
		}
		if !valid {
			r.mu.RUnlock()
			return nil, fmt.Errorf("RabbitMQ连接标签%s未配置", selected)
		}
	}
	c := r.connections[selected]
	r.mu.RUnlock()
	if c == nil || c.conn == nil || c.conn.IsClosed() {
		if err := r.reconnect(selected); err != nil {
			return nil, err
		}
		r.mu.RLock()
		c = r.connections[selected]
		r.mu.RUnlock()
	}
	if c == nil || c.conn == nil || c.conn.IsClosed() {
		return nil, fmt.Errorf("RabbitMQ连接%s不可用", selected)
	}
	return c, nil
}

func (r *rabbitmq) Close() { r.mu.Lock(); defer r.mu.Unlock(); r.closed = true; r.closeLocked() }
func (r *rabbitmq) closeLocked() {
	if r.stop != nil {
		close(r.stop)
		r.stop = nil
	}
	r.listeners = nil
	for tag, c := range r.connections {
		if c != nil && c.conn != nil {
			_ = c.conn.Close()
		}
		delete(r.connections, tag)
	}
}

func (r *rabbitmq) reconnect(tag string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conf == nil {
		return errors.New("RabbitMQ尚未初始化")
	}
	if r.closed {
		return errors.New("RabbitMQ已关闭")
	}
	if tag == "" {
		tag = "0"
	}
	uriKey, exchangeKey := "go.rabbitmq.uri", "go.rabbitmq.exchange"
	if r.multi && tag != "0" {
		uriKey = "go.rabbitmq." + tag + ".uri"
		exchangeKey = "go.rabbitmq." + tag + ".exchange"
	}
	dsn := r.conf.String(uriKey)
	if dsn == "" {
		return fmt.Errorf("%s未配置", uriKey)
	}
	if r.connections == nil {
		r.connections = make(map[string]*connection)
	}
	if old := r.connections[tag]; old != nil && old.conn != nil && !old.conn.IsClosed() {
		return nil
	}
	connect := r.connect
	if connect == nil {
		connect = connectRabbit
	}
	c, err := connect(dsn)
	if err != nil {
		return fmt.Errorf("RabbitMQ连接%s失败: %w", tag, err)
	}
	r.connections[tag] = &connection{conn: c, exchange: r.conf.String(exchangeKey), dsn: dsn}
	return nil
}

func (r *rabbitmq) Check() error {
	r.mu.RLock()
	tags := append([]string(nil), r.tags...)
	multi := r.multi
	r.mu.RUnlock()
	if !multi {
		tags = []string{"0"}
	}
	var errs []error
	for _, tag := range tags {
		if _, err := r.GetConnection(tag); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *connection) RabbitSendMessage(queueName, msg string) {
	if err := c.Publish(queueName, msg); err != nil {
		logger.Error("RabbitMQ发送消息错误: " + err.Error())
	}
}

func (c *connection) Publish(queueName, msg string) error {
	if c == nil || c.conn == nil || c.conn.IsClosed() {
		return errors.New("RabbitMQ发送失败:连接不可用")
	}
	if queueName == "" {
		return errors.New("RabbitMQ队列名为空")
	}
	return c.conn.SendMessage(c.exchange, queueName, msg)
}

func (c *connection) listener(queue string, handler func([]byte)) error {
	if c == nil || c.conn == nil || c.conn.IsClosed() {
		return errors.New("RabbitMQ连接不可用")
	}
	if handler == nil {
		return errors.New("RabbitMQ消息处理函数为空")
	}
	if err := c.createQueue(queue); err != nil {
		return err
	}
	return c.conn.ProcessQueue(queue, func(msg []byte) {
		defer func() {
			if p := recover(); p != nil {
				logger.Error(fmt.Sprintf("RabbitMQ消息处理panic: %v", p))
			}
		}()
		handler(msg)
	})
}

func (r *rabbitmq) RabbitMessageListener(tag, queue string, handler func([]byte)) {
	if tag == "" {
		tag = "0"
	}
	if queue == "" || handler == nil {
		logger.Error("RabbitMQ监听参数无效")
		return
	}
	key := tag + "\x00" + queue
	r.mu.Lock()
	if r.listeners == nil {
		r.listeners = make(map[string]struct{})
	}
	if _, exists := r.listeners[key]; exists {
		r.mu.Unlock()
		return
	}
	r.listeners[key] = struct{}{}
	stop := r.stop
	if stop == nil {
		stop = make(chan struct{})
		r.stop = stop
	}
	r.mu.Unlock()
	go func() {
		defer func() {
			r.mu.Lock()
			if r.stop == stop && r.listeners != nil {
				delete(r.listeners, key)
			}
			r.mu.Unlock()
		}()
		defer func() {
			if p := recover(); p != nil {
				logger.Error(fmt.Sprintf("RabbitMQ监听协程panic: %v", p))
			}
		}()
		for {
			select {
			case <-stop:
				return
			default:
			}
			c, err := r.GetConnection(tag)
			if err == nil {
				err = c.listener(queue, handler)
			}
			if err != nil {
				logger.Error("RabbitMQ监听中断: " + err.Error())
			}
			timer := time.NewTimer(time.Second)
			select {
			case <-stop:
				if !timer.Stop() {
					<-timer.C
				}
				return
			case <-timer.C:
			}
		}
	}()
}

func (c *connection) createQueue(queueName string) error {
	if c == nil || c.conn == nil || c.conn.IsClosed() {
		return errors.New("RabbitMQ连接不可用")
	}
	if queueName == "" {
		return errors.New("RabbitMQ队列名为空")
	}
	queues := map[string]jazz.QueueSpec{queueName: {Durable: true, Bindings: []jazz.Binding{{Exchange: c.exchange, Key: queueName}}}}
	return c.conn.CreateScheme(jazz.Settings{Queues: queues})
}
func (c *connection) RabbitCreateNewQueue(queue string) {
	if err := c.createQueue(queue); err != nil {
		logger.Error("RabbitMQ创建队列失败: " + err.Error())
	}
}
func (c *connection) RabbitCreateDeadLetterQueue(queue, to string, ttl int) {
	if c == nil || c.conn == nil || c.conn.IsClosed() || queue == "" {
		logger.Error("RabbitMQ死信队列参数或连接无效")
		return
	}
	q := map[string]jazz.QueueSpec{queue: {Durable: true, Bindings: []jazz.Binding{{Exchange: c.exchange, Key: queue}}, Args: jazz.DeadLetterArgs(ttl, c.exchange, to)}}
	if err := c.conn.CreateScheme(jazz.Settings{Queues: q}); err != nil {
		logger.Error("RabbitMQ创建死信队列失败: " + err.Error())
	}
}
func (r *rabbitmq) IsMultiDB() bool { r.mu.RLock(); defer r.mu.RUnlock(); return r.multi }
func (r *rabbitmq) ListConnNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.tags...)
}
